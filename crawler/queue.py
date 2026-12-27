from __future__ import annotations

import asyncio
import heapq
import itertools
from dataclasses import dataclass, field
from typing import Any


@dataclass(order=True)
class _PrioritizedItem:
    sort_key: tuple[int, int, int]
    url: str = field(compare=False)
    depth: int = field(compare=False, default=0)


class CrawlerQueue:
    """Очередь URL с приоритетами, глубиной и отслеживанием состояния."""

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

        Если URL уже известен, но найден с меньшей глубиной, очередь обновляется
        (поддержка обхода по уровням/минимальной глубины).

        Returns:
            True, если URL добавлен или обновлён; False, если добавлять не нужно.
        """
        if not url:
            return False
        if url in self._processed or url in self._failed:
            return False

        known_depth = self._depths.get(url)
        if url in self._queued and known_depth is not None and depth >= known_depth:
            return False

        count = next(self._counter)
        # heapq — min-heap: сначала больший priority, затем меньшая depth.
        item = _PrioritizedItem(sort_key=(-priority, depth, count), url=url, depth=depth)
        heapq.heappush(self._heap, item)
        self._queued.add(url)
        self._depths[url] = depth
        return True

    async def get_next(self) -> str | None:
        """Возвращает следующий URL из очереди или None, если очередь пуста."""
        item = await self.get_next_item(timeout=None)
        return None if item is None else item[0]

    async def get_next_item(self, timeout: float | None = None) -> tuple[str, int] | None:
        """Возвращает (url, depth) или None.

        Пропускает устаревшие записи (stale), если URL был пере-добавлен с меньшей глубиной.
        """
        deadline = None if timeout is None else asyncio.get_running_loop().time() + timeout
        async with self._condition:
            while True:
                while self._heap:
                    item = heapq.heappop(self._heap)
                    current_depth = self._depths.get(item.url)

                    # Устаревшая запись после обновления глубины
                    if current_depth is None or item.depth != current_depth:
                        continue
                    if item.url in self._processed or item.url in self._failed:
                        self._queued.discard(item.url)
                        continue

                    self._queued.discard(item.url)
                    self._condition.notify_all()
                    return item.url, item.depth

                if timeout is None:
                    return None

                remaining = deadline - asyncio.get_running_loop().time()
                if remaining <= 0:
                    return None
                try:
                    await asyncio.wait_for(self._condition.wait(), timeout=remaining)
                except asyncio.TimeoutError:
                    return None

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
            "queued": len(self._queued),
            "processed": len(self._processed),
            "failed": len(self._failed),
            "seen": len(self._depths),
        }

    async def notify(self) -> None:
        """Пробуждает ожидателей (используется при остановке)."""
        async with self._condition:
            self._condition.notify_all()
