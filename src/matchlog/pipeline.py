"""Pipeline: the entry point wiring intake, counters, store, answering, summary.

Contract
--------
``Pipeline()``
    Empty model.
``Pipeline.ingest(rows) -> {"accepted": int, "rejected": int}``
    Folds one batch into the model; refused records change nothing.
``Pipeline.query(requests) -> [answer, ...]``
    Returns one answer per accepted probe, in input order; refused probes
    cost nothing and are not counted as answered.
``Pipeline.snapshot() -> bytes``
    One byte string for the whole model state; it depends neither on row
    order nor on batching, and holds no per-record copies.
``Pipeline.metrics() -> dict``
    Counter mapping.
``Pipeline.report(truth=None) -> dict``
    Full summary over the last answers.
``run(rows, requests, truth=None)``
    One-shot helper used by the checks and by ``tools/bench.py``.
"""

from __future__ import annotations

from . import cache as cache_module
from . import index as index_module
from . import ingest, query as query_module, report as report_module

HEADER = b"MAP1"


class Pipeline:
    """Model state for one batch."""

    def __init__(self):
        self._index = index_module.Index()
        self._cache = cache_module.Cache(self._index)
        self._meter = {}
        self._reasons = {}
        self._answers = []
        self._audits = 0
        self._requests = []
        self._digest = ""
        self._stored = 0

    @property
    def index(self):
        return self._index

    @property
    def cache(self):
        return self._cache

    def ingest(self, rows):
        # Fold records one at a time: no per-record copy is kept, so peak
        # memory stays flat no matter how long the batch is.
        accepted = rejected = 0
        for raw in rows:
            try:
                record = ingest.normalize_record(raw, self._meter)
            except ingest.Rejected as exc:
                rejected += 1
                reason = str(exc)
                self._reasons[reason] = self._reasons.get(reason, 0) + 1
            else:
                accepted += 1
                self._index.add(record, self._meter)
        ingest.bump(self._meter, "rows_seen", accepted + rejected)
        ingest.bump(self._meter, "accepted", accepted)
        # Counters changed, so any store entry from before is stale.
        self._cache.clear()
        self._refresh()
        return {"accepted": accepted, "rejected": rejected}

    def _refresh(self):
        snapshot = self.snapshot()
        self._stored = len(snapshot)
        self._digest = report_module.digest_of(snapshot)

    def query(self, requests):
        requests = list(requests)
        batch = ingest.request_batch(requests, self._meter)
        answers = query_module.answer_all(
            self._index, self._cache, batch["accepted"], self._meter)
        self._answers.extend(answers)
        ingest.bump(self._meter, "requests_seen", len(requests))
        ingest.bump(self._meter, "answered", len(answers))
        ingest.bump(self._meter, "rejected_requests", len(batch["rejected"]))
        self._audits += len(requests)
        self._refresh()
        return answers

    def metrics(self):
        return dict(self._meter)

    def snapshot(self):
        return HEADER + self._index.dump()

    def report(self, truth=None):
        return report_module.build(
            self._answers, truth, self.metrics(), self._reasons,
            cells=self._index.entries(), digest=self._digest,
            stored=self._stored, audits=self._audits)


def run(rows, requests, truth=None):
    """Ingest, answer and summarise one batch."""
    pipe = Pipeline()
    pipe.ingest(rows)
    answers = pipe.query(requests)
    summary = pipe.report(truth)
    return {"answers": answers, "report": summary,
            "snapshot": pipe.snapshot(), "bytes": summary[report_module.BYTES]}
