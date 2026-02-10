import asyncio
import psutil
import time
import logging
import json
import os
from typing import Dict, Any, Optional
from dataclasses import dataclass, field, asdict
from app.engine.utils.circuit_breaker import circuit_manager
from threading import Lock

logger = logging.getLogger(__name__)


@dataclass
class HealthStatus:
    """Optimized health status data structure"""

    timestamp: float
    worker_id: str
    memory_usage_mb: float
    cpu_percent: float
    active_tasks: int
    browser_count: int
    context_count: int
    circuit_breakers: Dict[str, Any] = field(default_factory=dict)
    is_healthy: bool = True
    issues: list = field(default_factory=list)


class HealthMonitor:
    """
    Optimized health monitoring system for workers and resources.
    Supports cross-process monitoring via Redis.
    """

    def __init__(self, worker_id: str = None):
        # Use hostname or pid for unique worker identification
        self.worker_id = worker_id or os.getenv(
            "HOSTNAME", f"worker_{psutil.Process().pid}"
        )
        self._health_history = []
        self._max_history = 50
        self._lock = Lock()

        # Health thresholds
        self.memory_threshold_mb = 1500
        self.cpu_threshold_percent = 80
        self.max_active_tasks = 20  # Increased for worker
        self.max_browser_count = 5
        self.max_context_count = 10

        self._last_health_check = 0.0
        self._health_cache_ttl = 2.0  # Reduced for more responsive monitoring
        self._cached_health = None
        self._process = psutil.Process()

        # Redis connection for global health reporting
        self.redis_url = os.getenv("REDIS_URL", "redis://localhost:6379/0")
        self._redis = None

    def _get_redis(self):
        if self._redis is None:
            import redis

            try:
                self._redis = redis.from_url(self.redis_url, decode_responses=True)
            except Exception as e:
                logger.error(f"Failed to connect to Redis for health monitoring: {e}")
        return self._redis

    async def check_health(self) -> HealthStatus:
        """Optimized comprehensive health check with auto-discovery of browser metrics"""
        current_time = time.time()

        if (
            current_time - self._last_health_check < self._health_cache_ttl
            and self._cached_health
        ):
            return self._cached_health

        try:
            # 1. System Metrics
            memory_info = self._process.memory_info()
            memory_usage_mb = memory_info.rss / 1048576
            cpu_percent = self._process.cpu_percent()

            # 2. Browser Metrics (Auto-discovery)
            browser_count = 0
            context_count = 0
            try:
                from app.engine.browser_service import BrowserService

                # Access private members safely
                if BrowserService._browser and BrowserService._browser.is_connected():
                    browser_count = 1
                context_count = len(BrowserService._active_contexts)
            except Exception as e:
                # If BrowserService is not yet used or has errors, keep 0
                pass

            # 3. Circuit Breakers
            circuit_breakers = await circuit_manager.get_all_states()

            # 4. Active Tasks
            active_tasks = len([t for t in asyncio.all_tasks() if not t.done()])

            # 5. Validation
            issues = []
            is_healthy = True

            if memory_usage_mb > self.memory_threshold_mb:
                issues.append(f"High memory: {memory_usage_mb:.0f}MB")
                is_healthy = False
            if cpu_percent > self.cpu_threshold_percent:
                issues.append(f"High CPU: {cpu_percent:.0f}%")
                is_healthy = False

            # Simple status check
            health_status = HealthStatus(
                timestamp=current_time,
                worker_id=self.worker_id,
                memory_usage_mb=memory_usage_mb,
                cpu_percent=cpu_percent,
                active_tasks=active_tasks,
                browser_count=browser_count,
                context_count=context_count,
                circuit_breakers=circuit_breakers,
                is_healthy=is_healthy,
                issues=issues,
            )

            self._cached_health = health_status
            self._last_health_check = current_time

            with self._lock:
                self._health_history.append(health_status)
                if len(self._health_history) > self._max_history:
                    self._health_history.pop(0)

            # Report to Redis if we are a worker (detected by having active browser/tasks or explicit env)
            if (
                context_count > 0
                or active_tasks > 5
                or os.getenv("CELERY_WORKER_RUNNING")
            ):
                self.report_to_redis(health_status)

            return health_status

        except Exception as e:
            logger.error(f"Health check failed: {e}")
            return HealthStatus(
                current_time,
                self.worker_id,
                0,
                0,
                0,
                0,
                0,
                is_healthy=False,
                issues=[str(e)],
            )

    def report_to_redis(self, status: HealthStatus):
        """Publish health status to Redis for the API to find"""
        r = self._get_redis()
        if not r:
            return
        try:
            data = asdict(status)
            r.setex(f"health:worker:{self.worker_id}", 30, json.dumps(data))
            # Also update "latest worker" pointer
            r.setex("health:worker:latest", 30, self.worker_id)
        except Exception as e:
            logger.error(f"Redis Health Report error: {e}")

    async def get_global_health(self) -> Dict[str, Any]:
        """Get the latest health from Redis (if available) or local"""
        r = self._get_redis()
        worker_data = None

        if r:
            try:
                latest_id = r.get("health:worker:latest")
                if latest_id:
                    raw = r.get(f"health:worker:{latest_id}")
                    if raw:
                        worker_data = json.loads(raw)
            except Exception as e:
                logger.error(f"Redis Global Health fetch error: {e}")

        # If we have worker data from Redis, use it (it's the actual crawler health)
        if worker_data:
            return {
                "worker_id": worker_data["worker_id"],
                "current_status": "healthy"
                if worker_data["is_healthy"]
                else "unhealthy",
                "current_issues": worker_data["issues"],
                "memory_usage_mb": worker_data["memory_usage_mb"],
                "cpu_percent": worker_data["cpu_percent"],
                "active_tasks": worker_data["active_tasks"],
                "browser_count": worker_data["browser_count"],
                "context_count": worker_data["context_count"],
                "source": "redis_worker",
            }

        # Fallback to local (API) health
        local = await self.check_health()
        return {
            "worker_id": local.worker_id,
            "current_status": "healthy" if local.is_healthy else "unhealthy",
            "current_issues": local.issues,
            "memory_usage_mb": local.memory_usage_mb,
            "cpu_percent": local.cpu_percent,
            "active_tasks": local.active_tasks,
            "browser_count": local.browser_count,
            "context_count": local.context_count,
            "source": "local_api",
        }


# Global health monitor
health_monitor = HealthMonitor()
