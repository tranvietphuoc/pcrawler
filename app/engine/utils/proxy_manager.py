"""
Proxy Manager for PCrawler - Rotating Proxy Support

Features:
- Load proxies from file, env var, or direct list
- Automatic health checking & quarantine for dead proxies
- Auto-recovery: quarantined proxies are retried periodically
- Round-robin or random selection strategies
- Playwright & httpx compatible output formats
- Thread-safe singleton pattern

Usage:
    from app.engine.utils.proxy_manager import proxy_manager

    # Initialize (once at startup)
    proxy_manager.load_from_file("/app/config/proxies.txt")
    # or
    proxy_manager.load_from_env()  # reads PROXY_LIST env var

    # Get a proxy for each request
    proxy = proxy_manager.get_proxy()  # {"server": "http://...", "username": "...", "password": "..."}

    # Mark proxy as failed (auto-quarantine after threshold)
    proxy_manager.mark_failed("http://proxy:8080")

    # Mark proxy as successful (resets failure count)
    proxy_manager.mark_success("http://proxy:8080")

Proxy file format (one per line):
    http://host:port
    http://user:pass@host:port
    socks5://host:port
    # Lines starting with # are comments
"""

import os
import re
import random
import time
import asyncio
import logging
from typing import Dict, List, Optional, Any
from dataclasses import dataclass
from enum import Enum

logger = logging.getLogger(__name__)


class SelectionStrategy(Enum):
    RANDOM = "random"
    ROUND_ROBIN = "round_robin"


@dataclass
class ProxyEntry:
    """Represents a single proxy with health tracking"""

    server: str
    username: Optional[str] = None
    password: Optional[str] = None

    # Health tracking
    total_requests: int = 0
    success_count: int = 0
    fail_count: int = 0
    consecutive_failures: int = 0
    last_used: float = 0.0
    last_success: float = 0.0
    last_failure: float = 0.0

    # Quarantine
    is_quarantined: bool = False
    quarantined_at: float = 0.0

    def to_playwright_dict(self) -> Dict[str, str]:
        """Format for Playwright browser context"""
        result = {"server": self.server}
        if self.username:
            result["username"] = self.username
        if self.password:
            result["password"] = self.password
        return result

    def to_httpx_url(self) -> str:
        """Format for httpx client (single URL string)"""
        if self.username and self.password:
            # Insert credentials into URL: http://user:pass@host:port
            parts = self.server.split("://", 1)
            if len(parts) == 2:
                return f"{parts[0]}://{self.username}:{self.password}@{parts[1]}"
        return self.server

    @property
    def success_rate(self) -> float:
        """Success rate percentage"""
        if self.total_requests == 0:
            return 100.0  # Untested = assume good
        return (self.success_count / self.total_requests) * 100

    @property
    def score(self) -> float:
        """
        Quality score for proxy selection (higher = better).
        Factors: success rate, recency, total usage.
        """
        rate = self.success_rate
        # Slight bonus for less-used proxies (load balance)
        usage_penalty = min(self.total_requests * 0.5, 20)
        return rate - usage_penalty


class ProxyManager:
    """
    Manages a pool of proxies with health tracking and rotation.

    Thread-safe singleton that can be used across the application.
    """

    def __init__(
        self,
        strategy: SelectionStrategy = SelectionStrategy.RANDOM,
        max_consecutive_failures: int = 5,
        quarantine_duration: float = 300.0,  # 5 minutes
    ):
        self._proxies: List[ProxyEntry] = []
        self._strategy = strategy
        self._max_consecutive_failures = max_consecutive_failures
        self._quarantine_duration = quarantine_duration
        self._round_robin_index = 0
        self._enabled = False
        self._lock = asyncio.Lock()

    @property
    def enabled(self) -> bool:
        """Whether proxy rotation is enabled and has proxies loaded"""
        return self._enabled and len(self._proxies) > 0

    @property
    def total_proxies(self) -> int:
        return len(self._proxies)

    @property
    def active_proxies(self) -> int:
        self._unquarantine_expired()
        return sum(1 for p in self._proxies if not p.is_quarantined)

    @property
    def quarantined_proxies(self) -> int:
        return sum(1 for p in self._proxies if p.is_quarantined)

    def enable(self):
        """Enable proxy rotation"""
        self._enabled = True
        logger.info(f"[ProxyManager] Enabled with {len(self._proxies)} proxies")

    def disable(self):
        """Disable proxy rotation"""
        self._enabled = False
        logger.info("[ProxyManager] Disabled")

    # =========================================================================
    # Loading proxies
    # =========================================================================

    def _parse_proxy_url(self, url: str) -> ProxyEntry:
        """
        Parse a proxy URL into a ProxyEntry.

        Supports formats:
            http://host:port
            http://user:pass@host:port
            socks5://user:pass@host:port
        """
        url = url.strip()

        # Extract credentials if present (user:pass@)
        match = re.match(r"^(https?|socks[45])://(?:([^:]+):([^@]+)@)?(.+)$", url)
        if match:
            scheme = match.group(1)
            username = match.group(2)
            password = match.group(3)
            host_port = match.group(4)
            server = f"{scheme}://{host_port}"
            return ProxyEntry(server=server, username=username, password=password)

        # Fallback: treat as plain server URL
        return ProxyEntry(server=url)

    def load_from_list(self, proxy_urls: List[str]):
        """Load proxies from a list of URLs"""
        self._proxies.clear()
        for url in proxy_urls:
            url = url.strip()
            if not url or url.startswith("#"):
                continue
            try:
                entry = self._parse_proxy_url(url)
                self._proxies.append(entry)
            except Exception as e:
                logger.warning(f"[ProxyManager] Failed to parse proxy: {url} - {e}")

        if self._proxies:
            self._enabled = True
            logger.info(f"[ProxyManager] Loaded {len(self._proxies)} proxies from list")
        else:
            logger.warning("[ProxyManager] No valid proxies loaded from list")

    def load_from_file(self, file_path: str):
        """
        Load proxies from a text file (one proxy per line).

        Lines starting with # are comments.
        Empty lines are skipped.
        """
        if not os.path.exists(file_path):
            logger.warning(f"[ProxyManager] Proxy file not found: {file_path}")
            return

        with open(file_path, "r", encoding="utf-8") as f:
            lines = f.readlines()

        self.load_from_list(lines)
        logger.info(f"[ProxyManager] Loaded proxies from file: {file_path}")

    def load_from_env(self, env_var: str = "PROXY_LIST"):
        """
        Load proxies from environment variable.

        The env var should contain proxy URLs separated by commas or newlines.
        Example: PROXY_LIST="http://p1:8080,http://p2:8080,socks5://p3:1080"
        """
        value = os.getenv(env_var, "")
        if not value:
            logger.info(f"[ProxyManager] No proxies in env var '{env_var}'")
            return

        # Split by comma or newline
        proxy_urls = re.split(r"[,\n]", value)
        self.load_from_list(proxy_urls)
        logger.info(f"[ProxyManager] Loaded proxies from env var: {env_var}")

    def add_proxy(self, proxy_url: str):
        """Add a single proxy at runtime"""
        entry = self._parse_proxy_url(proxy_url)
        self._proxies.append(entry)
        logger.info(f"[ProxyManager] Added proxy: {entry.server}")

    # =========================================================================
    # Getting proxies
    # =========================================================================

    def _unquarantine_expired(self):
        """Release proxies that have been quarantined long enough"""
        now = time.time()
        for proxy in self._proxies:
            if proxy.is_quarantined:
                if now - proxy.quarantined_at >= self._quarantine_duration:
                    proxy.is_quarantined = False
                    proxy.consecutive_failures = 0
                    logger.info(
                        f"[ProxyManager] Proxy released from quarantine: {proxy.server}"
                    )

    def _get_available_proxies(self) -> List[ProxyEntry]:
        """Get list of non-quarantined proxies"""
        self._unquarantine_expired()
        return [p for p in self._proxies if not p.is_quarantined]

    def get_proxy(self) -> Optional[Dict[str, str]]:
        """
        Get next proxy using configured strategy.

        Returns Playwright-compatible dict: {"server": "...", "username": "...", "password": "..."}
        Returns None if no proxies available or rotation is disabled.
        """
        if not self._enabled:
            return None

        available = self._get_available_proxies()
        if not available:
            logger.warning(
                "[ProxyManager] All proxies quarantined! "
                "Releasing oldest quarantined proxy..."
            )
            # Emergency: release the oldest quarantined proxy
            quarantined = [p for p in self._proxies if p.is_quarantined]
            if quarantined:
                oldest = min(quarantined, key=lambda p: p.quarantined_at)
                oldest.is_quarantined = False
                oldest.consecutive_failures = 0
                available = [oldest]
                logger.info(f"[ProxyManager] Emergency release: {oldest.server}")
            else:
                return None

        if self._strategy == SelectionStrategy.ROUND_ROBIN:
            proxy = available[self._round_robin_index % len(available)]
            self._round_robin_index += 1
        else:
            # Random with weighted selection (prefer higher-scoring proxies)
            # Simple approach: sort by score and pick from top half randomly
            sorted_proxies = sorted(available, key=lambda p: p.score, reverse=True)
            top_half = sorted_proxies[: max(1, len(sorted_proxies) // 2)]
            proxy = random.choice(top_half)

        proxy.last_used = time.time()
        proxy.total_requests += 1

        logger.debug(
            f"[ProxyManager] Selected proxy: {proxy.server} "
            f"(score={proxy.score:.1f}, success_rate={proxy.success_rate:.0f}%)"
        )
        return proxy.to_playwright_dict()

    def get_proxy_url(self) -> Optional[str]:
        """
        Get next proxy as a single URL string (for httpx).

        Returns string like "http://user:pass@host:port" or None.
        """
        if not self._enabled:
            return None

        available = self._get_available_proxies()
        if not available:
            return None

        if self._strategy == SelectionStrategy.ROUND_ROBIN:
            proxy = available[self._round_robin_index % len(available)]
            self._round_robin_index += 1
        else:
            sorted_proxies = sorted(available, key=lambda p: p.score, reverse=True)
            top_half = sorted_proxies[: max(1, len(sorted_proxies) // 2)]
            proxy = random.choice(top_half)

        proxy.last_used = time.time()
        proxy.total_requests += 1

        return proxy.to_httpx_url()

    # =========================================================================
    # Health tracking
    # =========================================================================

    def _find_proxy(self, server_url: str) -> Optional[ProxyEntry]:
        """Find proxy by server URL"""
        for p in self._proxies:
            if p.server == server_url:
                return p
        return None

    def mark_success(self, server_url: str):
        """Mark a proxy as having completed a successful request"""
        proxy = self._find_proxy(server_url)
        if proxy:
            proxy.success_count += 1
            proxy.consecutive_failures = 0
            proxy.last_success = time.time()
            logger.debug(f"[ProxyManager] Proxy success: {server_url}")

    def mark_failed(self, server_url: str, error: str = ""):
        """
        Mark a proxy as having failed.
        Auto-quarantine after max_consecutive_failures.
        """
        proxy = self._find_proxy(server_url)
        if proxy:
            proxy.fail_count += 1
            proxy.consecutive_failures += 1
            proxy.last_failure = time.time()

            if proxy.consecutive_failures >= self._max_consecutive_failures:
                proxy.is_quarantined = True
                proxy.quarantined_at = time.time()
                logger.warning(
                    f"[ProxyManager] Proxy quarantined after "
                    f"{proxy.consecutive_failures} consecutive failures: "
                    f"{server_url} (error: {error})"
                )
            else:
                logger.debug(
                    f"[ProxyManager] Proxy failed ({proxy.consecutive_failures}/"
                    f"{self._max_consecutive_failures}): {server_url}"
                )

    # =========================================================================
    # Stats & Management
    # =========================================================================

    def get_stats(self) -> Dict[str, Any]:
        """Get proxy pool statistics"""
        self._unquarantine_expired()
        active = [p for p in self._proxies if not p.is_quarantined]
        quarantined = [p for p in self._proxies if p.is_quarantined]

        return {
            "enabled": self._enabled,
            "strategy": self._strategy.value,
            "total_proxies": len(self._proxies),
            "active_proxies": len(active),
            "quarantined_proxies": len(quarantined),
            "quarantine_duration_seconds": self._quarantine_duration,
            "max_consecutive_failures": self._max_consecutive_failures,
            "proxies": [
                {
                    "server": p.server,
                    "is_quarantined": p.is_quarantined,
                    "total_requests": p.total_requests,
                    "success_rate": round(p.success_rate, 1),
                    "consecutive_failures": p.consecutive_failures,
                    "score": round(p.score, 1),
                }
                for p in self._proxies
            ],
        }

    def reset_stats(self):
        """Reset all proxy health stats"""
        for p in self._proxies:
            p.total_requests = 0
            p.success_count = 0
            p.fail_count = 0
            p.consecutive_failures = 0
            p.is_quarantined = False
        logger.info("[ProxyManager] All proxy stats reset")


# ============================================================================
# Global singleton instance
# ============================================================================

proxy_manager = ProxyManager()


def init_proxy_manager():
    """
    Initialize proxy manager from environment variables.

    Reads:
        PROXY_LIST: Comma-separated list of proxy URLs
        PROXY_FILE: Path to proxy list file
        PROXY_ROTATION: "true" to enable (default: disabled)
        PROXY_STRATEGY: "random" or "round_robin" (default: random)
        PROXY_MAX_FAILURES: Max consecutive failures before quarantine (default: 5)
        PROXY_QUARANTINE_SECONDS: Quarantine duration in seconds (default: 300)
    """
    # Strategy
    strategy_str = os.getenv("PROXY_STRATEGY", "random").lower()
    if strategy_str == "round_robin":
        proxy_manager._strategy = SelectionStrategy.ROUND_ROBIN
    else:
        proxy_manager._strategy = SelectionStrategy.RANDOM

    # Failure threshold
    max_failures = int(os.getenv("PROXY_MAX_FAILURES", "5"))
    proxy_manager._max_consecutive_failures = max_failures

    # Quarantine duration
    quarantine = float(os.getenv("PROXY_QUARANTINE_SECONDS", "300"))
    proxy_manager._quarantine_duration = quarantine

    # Load proxies from env var
    proxy_list = os.getenv("PROXY_LIST", "")
    if proxy_list:
        proxy_manager.load_from_env("PROXY_LIST")

    # Load proxies from file
    proxy_file = os.getenv("PROXY_FILE", "")
    if proxy_file:
        proxy_manager.load_from_file(proxy_file)

    # Enable/disable
    rotation_enabled = os.getenv("PROXY_ROTATION", "false").lower() in (
        "true",
        "1",
        "yes",
    )
    if rotation_enabled and proxy_manager.total_proxies > 0:
        proxy_manager.enable()
        logger.info(
            f"[ProxyManager] Initialized: {proxy_manager.total_proxies} proxies, "
            f"strategy={proxy_manager._strategy.value}"
        )
    else:
        proxy_manager.disable()
        if rotation_enabled:
            logger.warning("[ProxyManager] PROXY_ROTATION=true but no proxies loaded!")
