from __future__ import annotations

import asyncio
import heapq
import itertools
from dataclasses import dataclass, field
from typing import Any


@dataclass(order=True)
class _PrioritizedItem:
    sort_key: tuple[int, int]
    url: str = field(compare=False)
    depth: int = field(compare=False, default=0)


class CrawlerQueue:
    """Очередь URL с приоритетами и отслеживанием состояния."""

    def __init__(self) -> None:
        self._heap: list[_PrioritizedItem] = []
        self._counter = itertools.count()
        self._queued: set[str] = set()
        self._depths: dict[str, int] = {}
        self._processed: set[str] = set()
        self._failed: dict[str, str] = {}
        self._condition = asyncio.Condition()

    def add_url(self, url: str, priority: int = 0, depth: int = 0) -> bool:
        """Добавляет URL в очередь.

        Args:
            url: URL для добавления.
            priority: Чем больше значение, тем выше приоритет.
            depth: Глубина обхода для URL.

        Returns:
            True, если URL добавлен; False, если он уже был в очереди/обработан.
        """
        if not url:
            return False
        if url in self._queued or url in self._processed or url in self._failed:
            return False

        count = next(self._counter)
        # heapq — min-heap, поэтому инвертируем priority.
        item = _PrioritizedItem(sort_key=(-priority, count), url=url, depth=depth)
        heapq.heappush(self._heap, item)
        self._queued.add(url)
        self._depths[url] = depth
        return True

    async def get_next(self) -> str | None:
        """Возвращает следующий URL из очереди или None, если очередь пуста."""
        async with self._condition:
            if not self._heap:
                return None
            item = heapq.heappop(self._heap)
            self._queued.discard(item.url)
            self._condition.notify_all()
            return item.url

    async def get_next_item(self, timeout: float | None = None) -> tuple[str, int] | None:
        """Возвращает (url, depth) или None.

        Если timeout задан, ждёт появления элемента указанное время.
        """
        async with self._condition:
            if not self._heap and timeout is not None:
                try:
                    await asyncio.wait_for(self._condition.wait_for(lambda: bool(self._heap)), timeout=timeout)
                except asyncio.TimeoutError:
                    return None
            if not self._heap:
                return None
            item = heapq.heappop(self._heap)
            self._queued.discard(item.url)
            self._condition.notify_all()
            return item.url, item.depth

    def mark_processed(self, url: str) -> None:
        """Помечает URL как обработанный."""
        self._queued.discard(url)
        self._processed.add(url)
        self._failed.pop(url, None)

    def mark_failed(self, url: str, error: str) -> None:
        """Помечает URL как неудачный."""
        self._queued.discard(url)
        self._failed[url] = str(error)
        self._processed.discard(url)

    def get_depth(self, url: str) -> int:
        """Возвращает глубину URL (0, если неизвестно)."""
        return self._depths.get(url, 0)

    def pending_count(self) -> int:
        return len(self._heap)

    def is_empty(self) -> bool:
        return not self._heap

    def get_stats(self) -> dict[str, Any]:
        """Возвращает статистику очереди."""
        return {
            "queued": len(self._heap),
            "processed": len(self._processed),
            "failed": len(self._failed),
            "seen": len(self._depths),
        }

    async def notify(self) -> None:
        """Пробуждает ожидателей (используется при остановке)."""
        async with self._condition:
            self._condition.notify_all()
