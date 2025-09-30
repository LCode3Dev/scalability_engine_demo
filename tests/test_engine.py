import os
import tempfile
from scalability_engine.runner import run_demo
from scalability_engine.storage import AppendOnlyStorage
from scalability_engine.queue import PersistentQueue


def test_append_and_replay(tmp_path):
    path = tmp_path / "log.jsonl"
    storage = AppendOnlyStorage(str(path))
    storage.append({"op": "enqueue", "payload": {"id": 1}})
    storage.append({"op": "enqueue", "payload": {"id": 2}})
    items = list(storage.replay())
    assert len(items) == 2


def test_queue_and_worker(tmp_path):
    path = str(tmp_path / "qlog.jsonl")
    q = PersistentQueue(path)

    # simple handler counts processed ids
    processed = []

    def handler(p):
        processed.append(p.get("id"))

    q.enqueue({"id": 1})
    q.enqueue({"id": 2})

    from scalability_engine.worker import Worker

    w = Worker(q, handler)
    # process both
    while q.inmem._items:
        w.poll_once()

    assert set(processed) == {1, 2}
