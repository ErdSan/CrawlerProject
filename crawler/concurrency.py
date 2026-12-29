from __future__ import annotations

import asyncio
from collections import defaultdict
from urllib.parse import urlparse


class SemaphoreManager:
    """Управляет глобальной и per-domain конкурентностью."""

    def __init__(self, max_concurrent: int = 10, per_domain_limit: int = 2) -> None:
        self.max_concurrent = max_concurrent
        self.per_domain_limit = per_domain_limit
        self._global = asyncio.Semaphore(max_concurrent)
        self._domain_semaphores: dict[str, asyncio.Semaphore] = {}
        self._active_total = 0
        self._active_by_domain: dict[str, int] = defaultdict(int)
        self._lock = asyncio.Lock()

    @staticmethod
    def _domain_from_url(url: str) -> str:
        try:
            return (urlparse(url).netloc or "").lower() or "__unknown__"
        except Exception:
            return "__unknown__"

    async def _get_domain_semaphore(self, domain: str) -> asyncio.Semaphore:
        async with self._lock:
            sem = self._domain_semaphores.get(domain)
            if sem is None:
                sem = asyncio.Semaphore(self.per_domain_limit)
                self._domain_semaphores[domain] = sem
            return sem

    async def acquire(self, url: str) -> str:
        """Захватывает глобальный и доменный семафор. Возвращает домен."""
        domain = self._domain_from_url(url)
        domain_sem = await self._get_domain_semaphore(domain)
        await self._global.acquire()
        try:
            await domain_sem.acquire()
        except BaseException:
            # Важно освободить глобальный слот и при отмене (CancelledError),
            # иначе семафор "протечёт" и заблокирует последующие запросы.
            self._global.release()
            raise

        async with self._lock:
            self._active_total += 1
            self._active_by_domain[domain] += 1
        return domain

    async def release(self, domain: str) -> None:
        """Освобождает семафоры после завершения запроса."""
        async with self._lock:
            domain_sem = self._domain_semaphores.get(domain)
            if self._active_total > 0:
                self._active_total -= 1
            if self._active_by_domain.get(domain, 0) > 0:
                self._active_by_domain[domain] -= 1
                if self._active_by_domain[domain] == 0:
                    self._active_by_domain.pop(domain, None)

        if domain_sem is not None:
            domain_sem.release()
        self._global.release()

    def get_stats(self) -> dict:
        """Возвращает снимок текущей активности."""
        return {
            "active_total": self._active_total,
            "active_by_domain": dict(self._active_by_domain),
            "max_concurrent": self.max_concurrent,
            "per_domain_limit": self.per_domain_limit,
        }


class SemaphoreLease:
    """Async context manager для безопасного захвата/освобождения семафоров."""

    def __init__(self, manager: SemaphoreManager, url: str) -> None:
        self._manager = manager
        self._url = url
        self.domain: str | None = None

    async def __aenter__(self) -> "SemaphoreLease":
        self.domain = await self._manager.acquire(self._url)
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        if self.domain is not None:
            await self._manager.release(self.domain)
