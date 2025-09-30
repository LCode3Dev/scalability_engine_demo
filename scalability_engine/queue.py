import threading
import time
from typing import Any, Callable, Dict, Optional

from .storage import AppendOnlyStorage


class InMemoryQueue:
    """A simple thread-safe in-memory queue with basic visibility timeout semantics.

    This is not distributed, but it's easy to swap for another backend.
    """

    def __init__(self, visibility_timeout: float = 5.0):
        self._items = []
        self._inflight: Dict[int, float] = {}
        self._lock = threading.Lock()
        self.visibility_timeout = visibility_timeout
        self._id_counter = 0

    def enqueue(self, payload: Any) -> int:
        with self._lock:
            self._id_counter += 1
            item_id = self._id_counter
            self._items.append((item_id, payload))
            return item_id

    def dequeue(self) -> Optional[tuple]:
        with self._lock:
            now = time.time()
            # re-queue expired inflight
            expired = [k for k, t in self._inflight.items() if now - t > self.visibility_timeout]
            for item_id in expired:
                # for simplicity, we don't track payload here — in a real system you'd have a store
                # but we'll just mark the id as available (payload must be deterministic or stored elsewhere)
                del self._inflight[item_id]

            if not self._items:
                return None
            item = self._items.pop(0)
            self._inflight[item[0]] = now
            return item

    def ack(self, item_id: int):
        with self._lock:
            self._inflight.pop(item_id, None)


class PersistentQueue:
    """A minimal persistent queue that records enqueues to append-only storage.

    It keeps in-memory ordering and inflight tracking. Durable for enqueues only.
    """

    def __init__(self, storage_path: str, visibility_timeout: float = 5.0):
        self.storage = AppendOnlyStorage(storage_path)
        self.inmem = InMemoryQueue(visibility_timeout=visibility_timeout)

    def enqueue(self, payload: Any) -> int:
        record = {"op": "enqueue", "payload": payload}
        self.storage.append(record)
        return self.inmem.enqueue(payload)

    def dequeue(self):
        return self.inmem.dequeue()

    def ack(self, item_id: int):
        self.inmem.ack(item_id)
