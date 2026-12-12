"""Intake for the sec30-match-audit-pipeline pipeline.

Contract
--------
``SCHEMA``
    Record fields, in order: (match, phase, outcome, events, inputs, sessions).
``FACETS``
    The queryable families: (phase, outcome, eventb, inputb, mixb).
``BANDS``
    Banded families: facet -> (source, edges, codes).
``KEY_POOLS``
    Values a probe may name for every family.
``normalize_record(raw, meter=None) -> dict``
    Validated copy of a record: textual fields stripped and lowered, numbers
    parsed, every field checked against its vocabulary or range.  Raises
    :class:`Rejected` with a stable reason code.
``normalize_request(raw, meter=None) -> dict``
    Validated copy of a probe, or :class:`Rejected` with a reason code.
``ingest_batch(rows, meter=None)`` / ``request_batch(requests, meter=None)``
    Split one batch into accepted items and refusals, keeping the position and
    reason of every refusal.

Cost model
----------
A field checked costs one ``ingest_ops`` unit; the meter is charged when the
field is read, so a record refused on its first bad field is not charged for
the fields after it.
"""

from __future__ import annotations

SCHEMA = ('match', 'phase', 'outcome', 'events', 'inputs', 'sessions')
FACETS = ('phase', 'outcome', 'eventb', 'inputb', 'mixb')
MAX_HEAD = 6
MAX_ID = 18
ID_FIELD = 'match'
WORD_FIELD = 'phase'
CODE_FIELD = 'outcome'
WORDS = ('lobby', 'draft', 'combat', 'overtime', 'settle', 'review')
CODES = ('win', 'loss', 'void')
NUMBERS = ('events', 'inputs', 'sessions')
RANGES = {'events': (0, 9), 'inputs': (0, 9), 'sessions': (1, 64)}
BANDS = {
    'eventb': ('events', (3, 6, 8), ('e0', 'e1', 'e2', 'e3')),
    'inputb': ('|events-inputs|', (2, 4, 7), ('f0', 'f1', 'f2', 'f3')),
    'mixb': ('inputs+sessions', (12, 30, 55), ('g0', 'g1', 'g2', 'g3')),
}
KEY_POOLS = {
    'phase': WORDS,
    'outcome': CODES,
    'eventb': BANDS['eventb'][2],
    'inputb': BANDS['inputb'][2],
    'mixb': BANDS['mixb'][2],
}
MAX_WANT = 6


class Rejected(ValueError):
    """Raised when a raw audit record or probe cannot be read."""


def bump(meter, key, n=1):
    """Add ``n`` to ``meter[key]`` when a meter is supplied."""
    if meter is not None:
        meter[key] = meter.get(key, 0) + n


def _text(raw, name, meter):
    """Read one textual field: stripped, lowered, non-empty."""
    bump(meter, "ingest_ops")
    if name not in raw:
        bump(meter, "reject_missing")
        raise Rejected("missing:%s" % name)
    value = raw[name]
    if not isinstance(value, str):
        bump(meter, "reject_shape")
        raise Rejected("shape:%s" % name)
    value = value.strip().lower()
    if not value:
        bump(meter, "reject_shape")
        raise Rejected("shape:%s" % name)
    return value


def _match_id(raw, meter):
    bump(meter, "ingest_ops")
    if ID_FIELD not in raw:
        bump(meter, "reject_missing")
        raise Rejected("missing:%s" % ID_FIELD)
    value = raw[ID_FIELD]
    if not isinstance(value, str):
        bump(meter, "reject_shape")
        raise Rejected("shape:%s" % ID_FIELD)
    value = value.strip()
    if not value or len(value) > MAX_ID or any(ch.isspace() for ch in value):
        bump(meter, "reject_shape")
        raise Rejected("shape:%s" % ID_FIELD)
    bump(meter, "id_ops")
    return value


def normalize_record(raw, meter=None):
    """Copy one raw record after validating every field."""
    if not isinstance(raw, dict):
        bump(meter, "ingest_ops", len(SCHEMA))
        bump(meter, "reject_shape")
        raise Rejected("shape:row")
    match = _match_id(raw, meter)
    phase = _text(raw, WORD_FIELD, meter)
    if phase not in WORDS:
        bump(meter, "reject_word")
        raise Rejected("word:%s" % WORD_FIELD)
    code = _text(raw, CODE_FIELD, meter)
    if code not in CODES:
        bump(meter, "reject_code")
        raise Rejected("code:%s" % CODE_FIELD)
    record = {ID_FIELD: match, WORD_FIELD: phase, CODE_FIELD: code}
    for name in NUMBERS:
        bump(meter, "ingest_ops")
        if name not in raw:
            bump(meter, "reject_missing")
            raise Rejected("missing:%s" % name)
        value = raw[name]
        if isinstance(value, bool) or not isinstance(value, int):
            bump(meter, "reject_shape")
            raise Rejected("shape:%s" % name)
        low, high = RANGES[name]
        if value < low or value > high:
            bump(meter, "reject_range")
            raise Rejected("range:%s" % name)
        record[name] = value
    return record


def normalize_request(raw, meter=None):
    """Copy one raw probe after validating every field."""
    if not isinstance(raw, dict):
        raise Rejected("shape:request")
    rid = raw.get("rid")
    if not isinstance(rid, str) or not rid.strip() or len(rid.strip()) > MAX_ID:
        raise Rejected("shape:rid")
    facet = raw.get("facet")
    if not isinstance(facet, str):
        raise Rejected("shape:facet")
    facet = facet.strip().lower()
    if facet not in FACETS:
        raise Rejected("facet:%s" % facet)
    key = raw.get("key")
    if not isinstance(key, str):
        raise Rejected("shape:key")
    key = key.strip().lower()
    if key not in KEY_POOLS[facet]:
        raise Rejected("key:%s" % key)
    want = raw.get("want")
    if isinstance(want, bool) or not isinstance(want, int):
        raise Rejected("shape:want")
    if want < 1 or want > MAX_WANT:
        raise Rejected("range:want")
    return {"rid": rid.strip(), "facet": facet, "key": key, "want": want}


def ingest_batch(rows, meter=None):
    """Read a batch of records, keeping the ones that carry every field."""
    accepted = []
    rejected = []
    for position, raw in enumerate(rows):
        try:
            accepted.append(normalize_record(raw, meter))
        except Rejected as exc:
            rejected.append({"index": position, "reason": str(exc)})
    return {"accepted": accepted, "rejected": rejected}


def request_batch(requests, meter=None):
    """Read a batch of probes, keeping the ones that carry every field."""
    accepted = []
    rejected = []
    for position, raw in enumerate(requests):
        try:
            accepted.append(normalize_request(raw, meter))
        except Rejected as exc:
            rejected.append({"index": position, "reason": str(exc)})
    return {"accepted": accepted, "rejected": rejected}
