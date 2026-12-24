# app/tasks/broker.py
import os
import logging
from taskiq_redis import RedisStreamBroker, RedisAsyncResultBackend

logger = logging.getLogger(__name__)

REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")

# Results can contain full crawl payloads; expire them so Redis doesn't grow forever.
RESULT_TTL_SECONDS = int(os.getenv("TASKIQ_RESULT_TTL_SECONDS", str(24 * 3600)))

# A message not acked within this window is re-claimed by another worker.
# Must exceed the longest expected task runtime, otherwise a still-running task
# gets executed twice. Tasks are written to be resumable, so redelivery after a
# worker crash is safe.
IDLE_TIMEOUT_MS = int(os.getenv("TASKIQ_IDLE_TIMEOUT_MS", str(2 * 3600 * 1000)))

QUEUE_MAXLEN = int(os.getenv("TASKIQ_QUEUE_MAXLEN", "100000"))

result_backend = RedisAsyncResultBackend(
    redis_url=REDIS_URL,
    result_ex_time=RESULT_TTL_SECONDS,
)

# Stream broker acks only after the result is saved: a worker crash mid-task
# leaves the message pending so it is redelivered, unlike ListQueueBroker (BRPOP)
# which loses it.
broker = RedisStreamBroker(
    url=REDIS_URL,
    queue_name="pcrawler",
    consumer_group_name="pcrawler-workers",
    idle_timeout=IDLE_TIMEOUT_MS,
    unacknowledged_lock_timeout=60,
    maxlen=QUEUE_MAXLEN,
).with_result_backend(result_backend)
