# app/tasks/broker.py
import os
import logging
from taskiq_redis import ListQueueBroker, RedisAsyncResultBackend

logger = logging.getLogger(__name__)

REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")

# Setup Taskiq ListQueueBroker with Redis and RedisAsyncResultBackend
result_backend = RedisAsyncResultBackend(redis_url=REDIS_URL)

broker = ListQueueBroker(
    url=REDIS_URL,
).with_result_backend(result_backend)

# Enable Prometheus metrics plugin if desired, or keep it basic for now.
