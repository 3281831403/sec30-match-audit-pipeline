"""Probe answering: turn probes into counted answers.

Contract
--------
``answer(index, cache, request, meter=None) -> {"rid": str, "total": int,
"head": [str, ...]}``
    One answer for one canonical probe.
``answer_all(index, cache, requests, meter=None) -> [answer, ...]``
    One answer per accepted probe, in input order.

A canonical probe is served from the store when the entry is present, otherwise
from the index counter; the store only ever holds copies of index counters, so
both paths agree.  ``want`` is bounded by the counter's head size, so a probe
can never ask for more than the counter keeps.

Cost model
----------
A store hit costs nothing.  A store miss costs one ``query_ops`` unit and one
``index_reads`` unit, and fills the store.
"""

from __future__ import annotations

from .ingest import MAX_HEAD, bump


def _want_of(request):
    want = request.get("want")
    if isinstance(want, bool) or not isinstance(want, int):
        return 0
    return min(max(want, 0), MAX_HEAD)


def answer(index, cache, request, meter=None):
    """Answer one canonical probe."""
    kind = request["facet"]
    value = request["key"]
    rid = request["rid"]
    want = _want_of(request)
    stat = cache.lookup(kind, value, meter) if cache is not None else None
    if stat is None:
        if cache is not None:
            bump(meter, "cache_misses")
        bump(meter, "query_ops")
        stat = index.examine(kind, value, meter)
        if cache is not None:
            cache.store(kind, value, stat, meter)
    else:
        bump(meter, "cache_hits")
    total = int(stat["n"])
    head = list(stat["top"])[:want]
    return {"rid": rid, "total": total, "head": head}


def answer_all(index, cache, requests, meter=None):
    """Answer every accepted probe in input order."""
    return [answer(index, cache, request, meter) for request in requests]
