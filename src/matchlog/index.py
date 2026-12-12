"""One counter per family and value, with the leading identifiers.

Contract
--------
``KINDS``
    The families this index counts: ``ingest.FACETS``.
``key_of(kind, record) -> str``
    The value one canonical record contributes to one family; banded families
    are folded through :data:`ingest.BANDS`.
``TOP``
    Number of leading identifiers a key keeps.
``Index.add(record, meter=None) -> None``
    Folds the record into the counters; the kept identifiers stay sorted, so
    the state does not depend on arrival order.
``Index.examine(kind, value, meter=None) -> {"n": int, "top": [str, ...]}``
    Hit count and leading identifiers for that key.
``Index.entries() -> int`` / ``Index.keys() -> list``
    Number of stored keys and the key list.
``Index.dump() -> bytes`` / ``Index.load(data) -> Index``
    Encoding of the whole stored state, in a fixed order.

Cost model
----------
Folding one record costs ``len(KINDS)`` ``index_ops`` units; reading one key
costs one ``index_reads`` unit.
"""

from __future__ import annotations

import zlib

from .ingest import BANDS, FACETS, ID_FIELD, MAX_HEAD, bump

KINDS = FACETS
TOP = MAX_HEAD
HEADER = b"MAI1"


def key_of(kind, record):
    """Value a canonical record contributes to ``kind``."""
    rule = BANDS.get(kind)
    if rule is None:
        return record[kind]
    source, edges, codes = rule
    if source.startswith("|"):
        left, right = source.strip("|").split("-")
        value = abs(int(record[left]) - int(record[right]))
    elif "+" in source:
        left, right = source.split("+")
        value = int(record[left]) + int(record[right])
    else:
        value = int(record[source])
    for edge, code in zip(edges, codes):
        if value < edge:
            return code
    return codes[-1]


def _offer(top, rid):
    """Keep the sorted leading identifiers."""
    top.append(rid)
    top.sort()
    del top[TOP:]


class Index:
    """Counters keyed by ``(family, value)``."""

    def __init__(self):
        self._stats = {}

    def add(self, record, meter=None):
        bump(meter, "index_ops", len(KINDS))
        for kind in KINDS:
            value = key_of(kind, record)
            rid = record[ID_FIELD]
            cell = self._stats.get((kind, value))
            if cell is None:
                self._stats[(kind, value)] = [1, [rid]]
                continue
            cell[0] += 1
            _offer(cell[1], rid)

    def examine(self, kind, value, meter=None):
        bump(meter, "index_reads")
        cell = self._stats.get((kind, value))
        if cell is None:
            return {"n": 0, "top": []}
        return {"n": cell[0], "top": list(cell[1])}

    def entries(self):
        return len(self._stats)

    def keys(self):
        return list(self._stats)

    def dump(self, meter=None):
        lines = []
        for (kind, value), cell in sorted(self._stats.items()):
            lines.append("%s\t%s\t%d\t%s" % (kind, value, cell[0], ",".join(cell[1])))
        body = ("\n".join(lines)).encode("utf-8")
        return HEADER + zlib.compress(body, 9)

    @classmethod
    def load(cls, data):
        if not data.startswith(HEADER):
            raise ValueError("bad index header")
        body = zlib.decompress(data[len(HEADER):]).decode("utf-8")
        instance = cls()
        if not body:
            return instance
        for line in body.split("\n"):
            kind, value, n, ids = line.split("\t")
            instance._stats[(kind, value)] = [int(n), ids.split(",") if ids else []]
        return instance
