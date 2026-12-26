from __future__ import annotations

import asyncio
import logging
import time
from typing import Any, Iterable

import aiohttp

from .parser import HTMLParser


class AsyncCrawler:
    """Базовый асинхронный HTTP-клиент для загрузки веб-страниц."""

    def __init__(
        self,
        max_concurrent: int = 10,
        *,
        connect_timeout: float = 5.0,
        read_timeout: float = 15.0,
        total_timeout: float | None = 30.0,
        user_agent: str = "AsyncCrawler/1.0 (+https://example.com/bot)",
        parser: HTMLParser | None = None,
    ) -> None:
        self.max_concurrent = max_concurrent
        self._semaphore = asyncio.Semaphore(max_concurrent)
        self._logger = logging.getLogger(self.__class__.__name__)

        self._timeout = aiohttp.ClientTimeout(
            total=total_timeout,
            connect=connect_timeout,
            sock_read=read_timeout,
        )
        self._headers = {"User-Agent": user_agent}
        self._session: aiohttp.ClientSession | None = None
        self._parser = parser or HTMLParser()

    def _ensure_session(self) -> aiohttp.ClientSession:
        """Создаёт HTTP-сессию при первом использовании (ленивая инициализация)."""
        if self._session is None or self._session.closed:
            # Connector нельзя переиспользовать после закрытия — создаём новый.
            connector = aiohttp.TCPConnector(
                limit=self.max_concurrent,
                limit_per_host=self.max_concurrent,
            )
            self._session = aiohttp.ClientSession(
                timeout=self._timeout,
                connector=connector,
                headers=self._headers,
                raise_for_status=True,
            )
        return self._session

    async def fetch_url(self, url: str) -> str:
        """Загружает одну страницу и возвращает её текст."""
        session = self._ensure_session()
        self._logger.info("Начало загрузки: %s", url)
        start = time.perf_counter()
        async with self._semaphore:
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

    async def fetch_and_parse(self, url: str) -> dict[str, Any]:
        """Загружает страницу и возвращает структурированные данные парсинга."""
        html = await self.fetch_url(url)
        parsed = await self._parser.parse_html(html, url)
        # Гарантируем наличие ключевых полей контракта Дня 2
        parsed.setdefault("url", url)
        parsed.setdefault("title", "")
        parsed.setdefault("text", "")
        parsed.setdefault("links", [])
        parsed.setdefault("metadata", {})
        return parsed

    async def close(self) -> None:
        """Закрывает HTTP-сессию."""
        if self._session is not None and not self._session.closed:
            await self._session.close()
            self._logger.info("HTTP-сессия закрыта")

    async def __aenter__(self) -> "AsyncCrawler":
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        await self.close()
