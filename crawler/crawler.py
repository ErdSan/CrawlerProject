from __future__ import annotations

import asyncio
import logging
import re
import time
from typing import Any, Iterable
from urllib.parse import urldefrag, urljoin, urlparse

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

    @staticmethod
    def _normalize_url(url: str) -> str:
        """Нормализует URL для обхода (без фрагмента)."""
        clean, _frag = urldefrag((url or "").strip())
        return clean

    def _validate_redirect_target(
        self,
        redirect_url: str,
        *,
        base_netlocs: set[str],
        same_domain_only: bool,
        include_patterns: list[str] | None,
        exclude_patterns: list[str] | None,
    ) -> str:
        """Проверяет каждый промежуточный redirect-URL до перехода."""
        normalized = self._normalize_url(redirect_url)
        if not self._is_allowed_url(
            normalized,
            base_netlocs=base_netlocs,
            same_domain_only=same_domain_only,
            include_patterns=include_patterns,
            exclude_patterns=exclude_patterns,
        ):
            raise aiohttp.ClientError(f"Redirect blocked by crawl rules: {redirect_url}")
        return normalized

    async def _fetch_html(
        self,
        url: str,
        *,
        base_netlocs: set[str] | None = None,
        same_domain_only: bool = True,
        include_patterns: list[str] | None = None,
        exclude_patterns: list[str] | None = None,
        enforce_rules: bool = False,
    ) -> tuple[str, str]:
        """Выполняет HTTP-запрос и возвращает (html, final_url).

        Если enforce_rules=True, каждый redirect проверяется до перехода.
        """
        session = self._ensure_session()
        self._logger.info("Начало загрузки: %s", url)
        start = time.perf_counter()

        rules_netlocs = base_netlocs or {urlparse(self._normalize_url(url)).netloc.lower()}

        try:
            current_url = self._normalize_url(url)
            if enforce_rules:
                self._validate_redirect_target(
                    current_url,
                    base_netlocs=rules_netlocs,
                    same_domain_only=same_domain_only,
                    include_patterns=include_patterns,
                    exclude_patterns=exclude_patterns,
                )

            max_redirects = 10
            redirects_left = max_redirects
            while True:
                async with session.get(current_url, allow_redirects=False) as response:
                    # Ручная обработка редиректов, чтобы проверять каждый Location до перехода.
                    if response.status in {301, 302, 303, 307, 308}:
                        location = response.headers.get("Location")
                        if not location:
                            raise aiohttp.ClientResponseError(
                                request_info=response.request_info,
                                history=response.history,
                                status=response.status,
                                message="Redirect without Location header",
                                headers=response.headers,
                            )
                        if redirects_left <= 0:
                            raise aiohttp.TooManyRedirects(
                                request_info=response.request_info,
                                history=response.history,
                                status=response.status,
                                message="Too many redirects",
                                headers=response.headers,
                            )

                        next_url = self._normalize_url(urljoin(str(response.url), response.headers["Location"]))
                        if enforce_rules:
                            self._validate_redirect_target(
                                next_url,
                                base_netlocs=rules_netlocs,
                                same_domain_only=same_domain_only,
                                include_patterns=include_patterns,
                                exclude_patterns=exclude_patterns,
                            )

                        # Для 301/302/303 после POST меняется метод, но мы используем GET.
                        # Освобождаем тело ответа и идём дальше.
                        await response.release()
                        current_url = next_url
                        redirects_left -= 1
                        continue

                    response.raise_for_status()
                    content = await response.text()
                    final_url = self._normalize_url(str(response.url))
                    elapsed = time.perf_counter() - start
                    self._logger.info(
                        "Успешно загружено: %s (final_url=%s, status=%s, bytes=%s, %.2fs)",
                        url,
                        final_url,
                        response.status,
                        len(content),
                        elapsed,
                    )
                    return content, final_url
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
        except UnicodeDecodeError as exc:
            # Тело ответа не декодируется заявленной кодировкой: это ошибка
            # конкретного URL, а не всей пакетной загрузки.
            self._logger.error(
                "Ошибка декодирования при загрузке %s: %s (%s)",
                url,
                type(exc).__name__,
                exc,
            )
            raise

    async def fetch_url(self, url: str) -> str:
        """Загружает одну страницу и возвращает её текст."""
        async with SemaphoreLease(self._semaphore_manager, url):
            html, _final_url = await self._fetch_html(url)
            return html

    async def fetch_urls(self, urls: Iterable[str]) -> dict[str, str]:
        """Параллельно загружает список URL.

        Возвращает словарь {url: html} только для успешно загруженных страниц.
        Ошибки (в том числе ошибка декодирования отдельной страницы) логируются
        и не прерывают загрузку остальных URL.
        """
        url_list = list(urls)

        async def _safe_fetch(url: str) -> tuple[str, str | None]:
            try:
                return url, await self.fetch_url(url)
            except (aiohttp.ClientError, asyncio.TimeoutError, UnicodeDecodeError):
                # Ошибка уже залогирована в _fetch_html; остальные URL продолжаем.
                return url, None

        tasks = [asyncio.create_task(_safe_fetch(url)) for url in url_list]
        results: dict[str, str] = {}
        for task in asyncio.as_completed(tasks):
            url, content = await task
            if content is not None:
                results[url] = content
        return results

    async def _parse_html_content(self, html: str, source_url: str, *, base_url: str | None = None) -> dict[str, Any]:
        """Парсит HTML.

        base_url — конечный URL после редиректов (для резолва относительных ссылок).
        source_url — исходный URL запроса (сохраняется в результате как url).
        """
        parse_base = base_url or source_url
        parsed = await self._parser.parse_html(html, parse_base)
        parsed["url"] = source_url
        parsed["final_url"] = parse_base
        parsed.setdefault("title", "")
        parsed.setdefault("text", "")
        parsed.setdefault("links", [])
        parsed.setdefault("metadata", {})
        return parsed

    async def fetch_and_parse(self, url: str, *, crawl_rules: dict[str, Any] | None = None) -> dict[str, Any]:
        """Загружает страницу и возвращает структурированные данные парсинга.

        crawl_rules — опциональные правила обхода (при передаче из crawl):
        каждый redirect проверяется до перехода; база для относительных ссылок —
        конечный response.url, а поле url сохраняет исходный адрес.
        """
        source_url = self._normalize_url(url)
        rules = crawl_rules or {}
        async with SemaphoreLease(self._semaphore_manager, source_url):
            html, final_url = await self._fetch_html(source_url, **rules)
        return await self._parse_html_content(html, source_url, base_url=final_url)

    # -------------------------
    # День 3: crawl / очередь
    # -------------------------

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

        normalized_starts = [self._normalize_url(u) for u in start_urls if self._normalize_url(u)]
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
        # Condition, а не Lock: при исчерпанном резерве max_pages воркер должен
        # ждать сигнала об освобождении слота/достижении лимита, а не крутить цикл
        # без единого await, отдающего управление event loop.
        state_cond = asyncio.Condition()
        in_flight = 0
        # Резервируем слоты под max_pages, чтобы не запускать лишние загрузки
        # и не отбрасывать уже скачанные страницы при параллельном обходе.
        reserved_slots = 0
        started_at = time.perf_counter()

        # discovered_depths[url] = минимальная найденная глубина URL
        discovered_depths: dict[str, int] = {u: 0 for u in normalized_starts}
        # page_links[url] = ссылки, извлечённые с уже загруженной страницы (для пере-раскрытия без refetch)
        page_links: dict[str, list[str]] = {}

        async def report_progress_loop() -> None:
            while not stop_event.is_set():
                await asyncio.sleep(progress_interval)
                async with state_cond:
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

        def _enqueue_discovered_links(
            links: list[str],
            parent_depth: int,
            *,
            allow_visited_reexpand: bool = True,
            expansion_stack: frozenset[str] = frozenset(),
        ) -> None:
            """Добавляет ссылки в очередь с учётом минимальной глубины.

            Если ссылка ведёт на уже загруженную страницу, но с меньшей глубиной,
            её сохранённые ссылки раскрываются повторно без повторной загрузки.
            """
            if parent_depth >= max_depth:
                return
            child_depth = parent_depth + 1
            priority = max(0, max_depth - child_depth)
            for link in links:
                normalized = self._normalize_url(link)
                if not self._is_allowed_url(
                    normalized,
                    base_netlocs=base_netlocs,
                    same_domain_only=same_domain_only,
                    include_patterns=include_patterns,
                    exclude_patterns=exclude_patterns,
                ):
                    continue
                if normalized in self.failed_urls:
                    continue

                prev_depth = discovered_depths.get(normalized)
                if prev_depth is not None and child_depth >= prev_depth:
                    continue

                discovered_depths[normalized] = child_depth

                if normalized in self.visited_urls:
                    # Страница уже загружена: пере-раскрываем сохранённые ссылки без повторной загрузки.
                    if allow_visited_reexpand and normalized not in expansion_stack:
                        saved_links = page_links.get(normalized, [])
                        if saved_links and child_depth < max_depth:
                            _enqueue_discovered_links(
                                saved_links,
                                child_depth,
                                allow_visited_reexpand=True,
                                expansion_stack=expansion_stack | {normalized},
                            )
                    continue

                queue.add_url(normalized, priority=priority, depth=child_depth)

        async def worker(worker_id: int) -> None:
            nonlocal in_flight, reserved_slots
            while not stop_event.is_set():
                async with state_cond:
                    if reserved_slots >= max_pages and in_flight == 0:
                        stop_event.set()
                        state_cond.notify_all()
                        await queue.notify()
                        return

                item = await queue.get_next_item(timeout=0.5)
                if item is None:
                    async with state_cond:
                        if stop_event.is_set() or (queue.is_empty() and in_flight == 0):
                            stop_event.set()
                            state_cond.notify_all()
                            await queue.notify()
                            return
                    continue

                url, depth = item
                reserved = False

                async with state_cond:
                    if url in self.visited_urls or url in self.failed_urls:
                        continue
                    if reserved_slots >= max_pages:
                        # Лимит уже зарезервирован под страницы в работе/готовые.
                        # Возвращаем URL в очередь и ждём сигнала об освобождении
                        # слота (при ошибке) или о достижении лимита. Без ожидания
                        # здесь был плотный цикл без единого await, отдающего
                        # управление event loop, и начатые загрузки не завершались.
                        queue.add_url(url, priority=max(0, max_depth - depth), depth=depth)
                        if in_flight == 0:
                            stop_event.set()
                            state_cond.notify_all()
                            await queue.notify()
                            return
                        await state_cond.wait()
                        continue

                    # Резервируем место в лимите до запуска загрузки.
                    reserved_slots += 1
                    reserved = True
                    self.visited_urls.add(url)
                    in_flight += 1

                try:
                    crawl_rules = {
                        "base_netlocs": base_netlocs,
                        "same_domain_only": same_domain_only,
                        "include_patterns": include_patterns,
                        "exclude_patterns": exclude_patterns,
                        "enforce_rules": True,
                    }
                    result = await self.fetch_and_parse(url, crawl_rules=crawl_rules)

                    async with state_cond:
                        # Слот был зарезервирован до загрузки, поэтому сохраняем результат.
                        self.processed_urls[url] = result
                        queue.mark_processed(url)
                        links = list(result.get("links", []))
                        page_links[url] = links
                        # Даже если страница была in-flight,
                        # но к нам пришли по более короткому пути - раскрываем с минимальной глубиной.
                        effective_depth = min(depth, discovered_depths.get(url, depth))
                        _enqueue_discovered_links(links, effective_depth, allow_visited_reexpand=True)

                        if len(self.processed_urls) >= max_pages:
                            stop_event.set()
                            await queue.notify()
                        # Будим воркеров, ожидающих освобождения слота/остановки.
                        state_cond.notify_all()

                except (aiohttp.ClientError, asyncio.TimeoutError, Exception) as exc:
                    err_text = f"{type(exc).__name__}: {exc}"
                    async with state_cond:
                        self.failed_urls[url] = err_text
                        queue.mark_failed(url, err_text)
                        # Освобождаем зарезервированный слот, чтобы можно было попробовать другой URL.
                        if reserved and reserved_slots > 0:
                            reserved_slots -= 1
                            reserved = False
                        # Слот освобождён — сообщаем ожидающим воркерам.
                        state_cond.notify_all()
                    self._logger.warning("Не удалось обработать %s: %s", url, err_text)
                finally:
                    async with state_cond:
                        in_flight -= 1
                        # На всякий случай освобождаем слот, если он был зарезервирован,
                        # но результат не был сохранён и ошибка не была зафиксирована штатно.
                        if reserved and url not in self.processed_urls:
                            if reserved_slots > 0:
                                reserved_slots -= 1
                            reserved = False
                        if len(self.processed_urls) >= max_pages or (reserved_slots >= max_pages and in_flight == 0):
                            stop_event.set()
                            await queue.notify()
                        elif queue.is_empty() and in_flight == 0:
                            stop_event.set()
                            await queue.notify()
                        state_cond.notify_all()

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

