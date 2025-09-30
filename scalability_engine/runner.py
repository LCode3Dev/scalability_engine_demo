import logging
import time
from .queue import PersistentQueue
from .producer import Producer
from .worker import Worker


logging.basicConfig(level=logging.INFO)


def example_handler(payload):
    # simulate occasional failure for reliability demo
    if payload.get("fail"):
        raise RuntimeError("simulated failure")
    print("handled:", payload)


def run_demo(storage_path: str = "data/log.jsonl"):
    q = PersistentQueue(storage_path)
    p = Producer(q)
    w = Worker(q, example_handler)

    # produce some items
    p.produce({"id": 1, "msg": "hello"})
    p.produce({"id": 2, "msg": "world", "fail": True})
    p.produce({"id": 3, "msg": "again"})

    # poll loop with a few iterations
    for _ in range(10):
        did = w.poll_once()
        if not did:
            time.sleep(0.1)

    # replay storage to show durability
    print("Replay records:")
    for r in q.storage.replay():
        print(r)


if __name__ == "__main__":
    run_demo()
