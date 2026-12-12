"""Reporting: fold answers and counters into one summary mapping.

Contract
--------
``FIELDS``
    The names a summary carries, in order.
``build(answers, truth=None, metrics=None) -> dict``
    Build the full summary for ``answers``.

Every field of :data:`FIELDS` is present in every summary.  Counters that the
pipeline never touched read as ``0``; unknown counts are never left out.

Field meanings
--------------
``matches``    records offered to the pipeline (accepted + discarded)
``sealed``     records folded into the counters
``quashed``    records refused by intake
``quashed_by_reason``
               refusals split by reason class (``missing``, ``shape``,
               ``word``, ``code``, ``range``); the parts sum to ``quashed``
``audits``     probes offered to the pipeline
``answered``   probes that received an answer
``rejected``   probes refused (``audits - answered``)
``matched``    answers that agree with the supplied truth (last answer per probe)
``match_share``
               ``matched / answers that carry a truth``, else ``0.0``
``parse_cost`` records read at intake (``ingest_ops``)
``index_cost`` records folded into the counters (``index_ops``)
``scan_cost``  index reads made while answering (``query_ops``)
``reads``      index reads (``index_reads``)
``warm``       counter reads served from the store
``cold``       counter reads that had to reach the index
``cells``      live ``(family, value)`` counters
``digest``     short content digest of the snapshot
``bytes``      length of the snapshot
"""

from __future__ import annotations

import hashlib

FIELDS = ('matches', 'sealed', 'quashed', 'quashed_by_reason', 'audits', 'answered', 'rejected', 'matched', 'match_share', 'parse_cost', 'index_cost', 'scan_cost', 'reads', 'warm', 'cold', 'cells', 'digest', 'bytes')

SEEN = FIELDS[0]
KEPT = FIELDS[1]
DISCARDED = FIELDS[2]
REASONS = FIELDS[3]
PROBES = FIELDS[4]
ANSWERED = FIELDS[5]
REFUSED = FIELDS[6]
MATCHED = FIELDS[7]
SHARE = FIELDS[8]
INTAKE = FIELDS[9]
INDEX_COST = FIELDS[10]
PROBE_COST = FIELDS[11]
READS = FIELDS[12]
WARM = FIELDS[13]
COLD = FIELDS[14]
KEYS_FIELD = FIELDS[15]
DIGEST = FIELDS[16]
BYTES = FIELDS[17]

REASON_CLASSES = ('missing', 'shape', 'word', 'code', 'range')


def _reason_class(reason):
    """Map one refusal reason to its class."""
    head = reason.split(":", 1)[0]
    return head if head in REASON_CLASSES else "shape"


def build(answers, truth=None, metrics=None, reasons=None, cells=0, digest="",
          stored=0, audits=None):
    """Build the operational summary for ``answers``."""
    metrics = metrics or {}
    reasons = reasons or {}
    answers = list(answers)
    answered = len(answers)
    audits_offered = int(metrics.get("requests_seen", 0)) if audits is None else int(audits)
    by_reason = {name: 0 for name in REASON_CLASSES}
    for reason, count in reasons.items():
        by_reason[_reason_class(reason)] += int(count)
    matched = 0
    carried = 0
    if truth is not None:
        latest = {}
        for item in answers:
            latest[item.get("rid")] = item
        for item in latest.values():
            wanted = truth.get(item.get("rid"))
            if wanted is None:
                continue
            carried += 1
            if (int(item.get("total", 0)) == int(wanted[0])
                    and list(item.get("head", ())) == list(wanted[1])):
                matched += 1
    discarded = sum(by_reason.values())
    kept = int(metrics.get("accepted", 0))
    return {
        SEEN: kept + discarded,
        KEPT: kept,
        DISCARDED: discarded,
        REASONS: by_reason,
        PROBES: audits_offered,
        ANSWERED: answered,
        REFUSED: max(0, audits_offered - answered),
        MATCHED: matched,
        SHARE: (float(matched) / carried if carried else 0.0),
        INTAKE: int(metrics.get("ingest_ops", 0)),
        INDEX_COST: int(metrics.get("index_ops", 0)),
        PROBE_COST: int(metrics.get("query_ops", 0)),
        READS: int(metrics.get("index_reads", 0)),
        WARM: int(metrics.get("cache_hits", 0)),
        COLD: int(metrics.get("cache_misses", 0)),
        KEYS_FIELD: int(cells),
        DIGEST: digest,
        BYTES: int(stored),
    }


def digest_of(snapshot):
    """Short content digest of one snapshot."""
    return hashlib.blake2b(snapshot, digest_size=8).hexdigest()
