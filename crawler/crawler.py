from __future__ import annotations

import asyncio
import logging
import re
import time
from typing import Any, Iterable
from urllib.parse import urlparse

import aiohttp

from .concurrency import SemaphoreLease, SemaphoreManager
from .parser import HTMLParser
from .queue import CrawlerQueue


class AsyncCrawler:
    """Асинхронный краулер с очередью, контролем конкурентности и парсингом."""

    def __init__(
        self,
        max_concurrent: int = 10,
        *,
        per_domain_limit: int = 2,
        max_depth: int = 2,
        connect_timeout: float = 5.0,
        read_timeout: float = 15.0,
        total_timeout: float | None = 30.0,
        user_agent: str = "AsyncCrawler/1.0 (+https://example.com/bot)",
        parser: HTMLParser | None = None,
    ) -> None:
        self.max_concurrent = max_concurrent
        self.per_domain_limit = per_domain_limit
        self.max_depth = max_depth
        self._semaphore = asyncio.Semaphore(max_concurrent)  # совместимость с Днём 1
        self._semaphore_manager = SemaphoreManager(
            max_concurrent=max_concurrent,
            per_domain_limit=per_domain_limit,
        )
        self._logger = logging.getLogger(self.__class__.__name__)

        self._timeout = aiohttp.ClientTimeout(
            total=total_timeout,
            connect=connect_timeout,
            sock_read=read_timeout,
        )
        self._headers = {"User-Agent": user_agent}
        self._session: aiohttp.ClientSession | None = None
        self._parser = parser or HTMLParser()

        # Состояние обхода
        self.visited_urls: set[str] = set()
        self.failed_urls: dict[str, str] = {}
        self.processed_urls: dict[str, dict[str, Any]] = {}

    def _ensure_session(self) -> aiohttp.ClientSession:
        """Создаёт HTTP-сессию при первом использовании (ленивая инициализация)."""
        if self._session is None or self._session.closed:
            connector = aiohttp.TCPConnector(
                limit=self.max_concurrent,
                limit_per_host=self.per_domain_limit,
                enable_cleanup_closed=True,
            )
            self._session = aiohttp.ClientSession(
                timeout=self._timeout,
                connector=connector,
                headers=self._headers,
                raise_for_status=True,
            )
        return self._session

    async def _fetch_html(self, url: str) -> str:
        """Выполняет HTTP-запрос и возвращает HTML (без захвата семафоров)."""
        session = self._ensure_session()
        self._logger.info("Начало загрузки: %s", url)
        start = time.perf_counter()
        try:
            async with session.get(url) as response:
                content = await response.text()
                elapsed = time.perf_counter() - start
                self._logger.info(
                    "Успешно загружено: %s (status=%s, bytes=%s, %.2fs)",
                    url,
                    response.status,
                    len(content),
                    elapsed,
                )
                return content
        except asyncio.TimeoutError as exc:
            self._logger.error("Таймаут при загрузке %s: %s", url, exc)
            raise
        except aiohttp.ClientResponseError as exc:
            self._logger.error(
                "HTTP-ошибка при загрузке %s: %s (status=%s, message=%s)",
                url,
                type(exc).__name__,
                exc.status,
                exc.message,
            )
            raise
        except aiohttp.ClientError as exc:
            self._logger.error(
                "Сетевая ошибка при загрузке %s: %s (%s)",
                url,
                type(exc).__name__,
                exc,
            )
            raise

    async def fetch_url(self, url: str) -> str:
        """Загружает одну страницу и возвращает её текст."""
        async with SemaphoreLease(self._semaphore_manager, url):
            return await self._fetch_html(url)

    async def fetch_urls(self, urls: Iterable[str]) -> dict[str, str]:
        """Параллельно загружает список URL.

        Возвращает словарь {url: html} только для успешно загруженных страниц.
        Ошибки логируются и не прерывают загрузку остальных URL.
        """
        url_list = list(urls)

        async def _safe_fetch(url: str) -> tuple[str, str | None]:
            try:
                return url, await self.fetch_url(url)
            except (aiohttp.ClientError, asyncio.TimeoutError):
                return url, None

        tasks = [asyncio.create_task(_safe_fetch(url)) for url in url_list]
        results: dict[str, str] = {}
        for task in asyncio.as_completed(tasks):
            url, content = await task
            if content is not None:
                results[url] = content
        return results

    async def _parse_html_content(self, html: str, url: str) -> dict[str, Any]:
        parsed = await self._parser.parse_html(html, url)
        parsed.setdefault("url", url)
        parsed.setdefault("title", "")
        parsed.setdefault("text", "")
        parsed.setdefault("links", [])
        parsed.setdefault("metadata", {})
        return parsed

    async def fetch_and_parse(self, url: str) -> dict[str, Any]:
        """Загружает страницу и возвращает структурированные данные парсинга."""
        html = await self.fetch_url(url)
        return await self._parse_html_content(html, url)

    # -------------------------
    # День 3: crawl / очередь
    # -------------------------

    @staticmethod
    def _normalize_start_url(url: str) -> str:
        return url.strip()

    @staticmethod
    def _same_domain(url: str, base_netlocs: set[str]) -> bool:
        try:
            return urlparse(url).netloc.lower() in base_netlocs
        except Exception:
            return False

    @staticmethod
    def _matches_patterns(url: str, patterns: list[str] | None) -> bool:
        if not patterns:
            return False
        for pattern in patterns:
            try:
                if re.search(pattern, url):
                    return True
            except re.error:
                # Некорректный regex трактуем как простое подстрочное совпадение.
                if pattern in url:
                    return True
        return False

    def _is_allowed_url(
        self,
        url: str,
        *,
        base_netlocs: set[str],
        same_domain_only: bool,
        include_patterns: list[str] | None,
        exclude_patterns: list[str] | None,
    ) -> bool:
        if not url:
            return False
        parsed = urlparse(url)
        if parsed.scheme not in ("http", "https") or not parsed.netloc:
            return False
        if same_domain_only and not self._same_domain(url, base_netlocs):
            return False
        if include_patterns and not self._matches_patterns(url, include_patterns):
            return False
        if exclude_patterns and self._matches_patterns(url, exclude_patterns):
            return False
        return True

    async def crawl(
        self,
        start_urls: list[str],
        max_pages: int = 100,
        *,
        max_depth: int | None = None,
        same_domain_only: bool = True,
        include_patterns: list[str] | None = None,
        exclude_patterns: list[str] | None = None,
        concurrency: int | None = None,
        progress_interval: float = 2.0,
    ) -> dict[str, dict[str, Any]]:
        """Обходит сайт(ы), начиная со стартовых URL.

        Returns:
            Словарь processed_urls ({url: parsed_result}).
        """
        if max_pages <= 0:
            return {}

        max_depth = self.max_depth if max_depth is None else max_depth
        worker_count = max(1, min(concurrency or self.max_concurrent, max_pages))

        queue = CrawlerQueue()
        self.visited_urls.clear()
        self.failed_urls.clear()
        self.processed_urls.clear()

        normalized_starts = [self._normalize_start_url(u) for u in start_urls if self._normalize_start_url(u)]
        base_netlocs = {urlparse(u).netloc.lower() for u in normalized_starts if urlparse(u).netloc}
        queued_count = 0
        for url in normalized_starts:
            if not self._is_allowed_url(
                url,
                base_netlocs=base_netlocs,
                same_domain_only=same_domain_only,
                include_patterns=include_patterns,
                exclude_patterns=exclude_patterns,
            ):
                continue
            if queue.add_url(url, priority=0, depth=0):
                queued_count += 1

        if queued_count == 0:
            self._logger.warning("Нет валидных стартовых URL для обхода")
            return {}

        stop_event = asyncio.Event()
        state_lock = asyncio.Lock()
        in_flight = 0
        started_at = time.perf_counter()

        async def report_progress_loop() -> None:
            while not stop_event.is_set():
                await asyncio.sleep(progress_interval)
                async with state_lock:
                    processed = len(self.processed_urls)
                    failed = len(self.failed_urls)
                    pending = queue.pending_count()
                    active = in_flight
                elapsed = max(time.perf_counter() - started_at, 1e-9)
                speed = processed / elapsed
                sem_stats = self._semaphore_manager.get_stats()
                self._logger.info(
                    "Прогресс: processed=%s queued=%s failed=%s active=%s speed=%.2f pages/s domains_active=%s",
                    processed,
                    pending,
                    failed,
                    active,
                    speed,
                    len(sem_stats.get("active_by_domain", {})),
                )

        async def worker(worker_id: int) -> None:
            nonlocal in_flight
            while not stop_event.is_set():
                async with state_lock:
                    if len(self.processed_urls) >= max_pages:
                        stop_event.set()
                        await queue.notify()
                        return

                item = await queue.get_next_item(timeout=0.5)
                if item is None:
                    async with state_lock:
                        if stop_event.is_set() or (queue.is_empty() and in_flight == 0):
                            stop_event.set()
                            await queue.notify()
                            return
                    continue

                url, depth = item

                async with state_lock:
                    if url in self.visited_urls or url in self.failed_urls:
                        continue
                    if len(self.processed_urls) >= max_pages:
                        stop_event.set()
                        await queue.notify()
                        return
                    self.visited_urls.add(url)
                    in_flight += 1

                try:
                    # Используем fetch_and_parse (совместимо с monkeypatch/переопределением),
                    # при этом сам метод управляет лимитами конкурентности.
                    result = await self.fetch_and_parse(url)

                    async with state_lock:
                        # Повторная проверка лимита (на случай гонки)
                        if len(self.processed_urls) >= max_pages:
                            pass
                        else:
                            self.processed_urls[url] = result
                            queue.mark_processed(url)

                            if depth < max_depth:
                                for link in result.get("links", []):
                                    if not self._is_allowed_url(
                                        link,
                                        base_netlocs=base_netlocs,
                                        same_domain_only=same_domain_only,
                                        include_patterns=include_patterns,
                                        exclude_patterns=exclude_patterns,
                                    ):
                                        continue
                                    if link in self.visited_urls or link in self.failed_urls:
                                        continue
                                    queue.add_url(link, priority=max(0, max_depth - depth - 1), depth=depth + 1)

                        if len(self.processed_urls) >= max_pages:
                            stop_event.set()
                            await queue.notify()

                except (aiohttp.ClientError, asyncio.TimeoutError, Exception) as exc:
                    err_text = f"{type(exc).__name__}: {exc}"
                    async with state_lock:
                        self.failed_urls[url] = err_text
                        queue.mark_failed(url, err_text)
                    self._logger.warning("Не удалось обработать %s: %s", url, err_text)
                finally:
                    async with state_lock:
                        in_flight -= 1
                        if len(self.processed_urls) >= max_pages:
                            stop_event.set()
                            await queue.notify()
                        elif queue.is_empty() and in_flight == 0:
                            stop_event.set()
                            await queue.notify()

        reporter = asyncio.create_task(report_progress_loop(), name="crawler-progress")
        workers = [asyncio.create_task(worker(i), name=f"crawler-worker-{i}") for i in range(worker_count)]
        try:
            await asyncio.gather(*workers)
        finally:
            stop_event.set()
            await queue.notify()
            reporter.cancel()
            try:
                await reporter
            except asyncio.CancelledError:
                pass

        elapsed = max(time.perf_counter() - started_at, 1e-9)
        self._logger.info(
            "Crawl завершён: processed=%s failed=%s visited=%s elapsed=%.2fs speed=%.2f pages/s",
            len(self.processed_urls),
            len(self.failed_urls),
            len(self.visited_urls),
            elapsed,
            len(self.processed_urls) / elapsed,
        )
        return dict(self.processed_urls)

    async def close(self) -> None:
        """Закрывает HTTP-сессию."""
        if self._session is not None and not self._session.closed:
            await self._session.close()
            self._logger.info("HTTP-сессия закрыта")

    async def __aenter__(self) -> "AsyncCrawler":
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        await self.close()
