import logging
import time
from typing import Callable, Any

logger = logging.getLogger("scalability.worker")


class Worker:
    def __init__(self, queue, handler: Callable[[Any], None], max_retries: int = 3, backoff: float = 0.5):
        self.queue = queue
        self.handler = handler
        self.max_retries = max_retries
        self.backoff = backoff
        self._processed = set()  # simple idempotence guard for demo

    def poll_once(self):
        item = self.queue.dequeue()
        if item is None:
            return False
        item_id, payload = item
        if item_id in self._processed:
            logger.info("Already processed %s, acking", item_id)
            self.queue.ack(item_id)
            return True

        attempt = 0
        while attempt <= self.max_retries:
            try:
                self.handler(payload)
                self._processed.add(item_id)
                self.queue.ack(item_id)
                logger.info("Processed and acked %s", item_id)
                return True
            except Exception as e:
                attempt += 1
                logger.warning("Handler failed for %s attempt %s: %s", item_id, attempt, e)
                time.sleep(self.backoff * attempt)

        logger.error("Failed to process %s after %s attempts", item_id, self.max_retries)
        # leave unacked so it can be retried after visibility timeout
        return False
