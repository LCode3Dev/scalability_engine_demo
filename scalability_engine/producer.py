import logging
from typing import Any


logger = logging.getLogger("scalability.producer")


class Producer:
    def __init__(self, queue):
        self.queue = queue

    def produce(self, payload: Any):
        item_id = self.queue.enqueue(payload)
        logger.info("Enqueued item %s", item_id)
        return item_id
