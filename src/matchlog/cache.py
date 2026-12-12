"""Store in front of the counters.

The store is a bounded LRU: an entry is keyed by ``(kind, value)`` so two
families never overwrite each other, and a lookup leafs to at most
``DEFAULT_CAPACITY`` live entries.  A stored counter is always a copy of the
index counter it was built from; the index stays the only source of truth.

Contract
--------
``Cache(index, capacity=DEFAULT_CAPACITY)``
    Store of per-key counters bound to one index.
``lookup(kind, value, meter=None) -> {"n": int, "top": [str, ...]} | None``
    The stored counters, or ``None`` when the entry is absent.
``get(kind, value) -> {"n": int, "top": [str, ...]} | None``
    The stored counters without touching counters or metrics.
``store(kind, value, stat, meter=None) -> None``
    Stores ``stat``, evicting the least recently used entry when full.
``peek(kind, value) -> dict | None``
    Reads without touching counters or metrics.
``clear() -> None``
``entries() -> [(kind, value, n, [rid, ...]), ...]``
    Live entries, oldest first.
``dump() -> bytes``
    Encoding of :meth:`entries`, in a fixed order.
"""

from __future__ import annotations

import base64
import zlib
from collections import OrderedDict

DEFAULT_CAPACITY = 32
HEADER = b"MAC1"


class Cache:
    """Front store of per-key counters."""

    def __init__(self, index, capacity=DEFAULT_CAPACITY):
        self._index = index
        self._capacity = max(1, int(capacity))
        self._items = OrderedDict()

    def _key(self, kind, value):
        return (kind, value)

    def lookup(self, kind, value, meter=None):
        key = self._key(kind, value)
        slot = self._items.get(key)
        if slot is None:
            return None
        self._items.move_to_end(key)
        return slot

    def get(self, kind, value):
        return self._items.get(self._key(kind, value))

    def store(self, kind, value, stat, meter=None):
        key = self._key(kind, value)
        self._items[key] = {"kind": kind, "value": value,
                            "n": int(stat["n"]), "top": list(stat["top"])}
        self._items.move_to_end(key)
        while len(self._items) > self._capacity:
            self._items.popitem(last=False)

    def peek(self, kind, value):
        return self._items.get(self._key(kind, value))

    def clear(self):
        self._items.clear()

    def entries(self):
        return [(slot["kind"], slot["value"], slot["n"], list(slot["top"]))
                for slot in self._items.values()]

    def dump(self, meter=None):
        lines = []
        for kind, value, n, top in sorted(self.entries()):
            lines.append("%s\t%s\t%d\t%s" % (kind, value, n, ",".join(top)))
        body = ("\n".join(lines)).encode("utf-8")
        return HEADER + base64.b64encode(zlib.compress(body, 9))
