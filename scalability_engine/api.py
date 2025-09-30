from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from typing import Any, Dict
import threading

from .queue import PersistentQueue
from .producer import Producer
from .worker import Worker


app = FastAPI(title="Scalability Engine API")

# Global simple state for demo purposes
_STORAGE_PATH = "data/log.jsonl"
_queue = PersistentQueue(_STORAGE_PATH)
_producer = Producer(_queue)
_worker = None
_worker_thread = None


class Payload(BaseModel):
    data: Dict[str, Any]


@app.post("/produce")
def produce(payload: Payload):
    item_id = _producer.produce(payload.data)
    return {"item_id": item_id}


@app.get("/replay")
def replay():
    return list(_queue.storage.replay())


@app.get("/metrics")
def metrics():
    return {
        "queue_len": len(_queue.inmem._items),
        "inflight": len(_queue.inmem._inflight),
    }


def _worker_loop(worker: Worker):
    # simple loop
    while getattr(threading.current_thread(), "run", True):
        did = worker.poll_once()
        if not did:
            import time

            time.sleep(0.1)


@app.post("/worker/start")
def start_worker(max_retries: int = 3):
    global _worker, _worker_thread
    if _worker is not None:
        raise HTTPException(status_code=400, detail="Worker already running")
    _worker = Worker(_queue, lambda p: print("handled in API worker", p), max_retries=max_retries)
    _worker_thread = threading.Thread(target=_worker_loop, args=(_worker,), daemon=True)
    _worker_thread.run = True
    _worker_thread.start()
    return {"status": "started"}


@app.post("/worker/stop")
def stop_worker():
    global _worker, _worker_thread
    if _worker_thread is None:
        raise HTTPException(status_code=400, detail="Worker not running")
    _worker_thread.run = False
    _worker_thread = None
    _worker = None
    return {"status": "stopped"}
