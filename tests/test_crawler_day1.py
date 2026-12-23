"""Тесты для базового AsyncCrawler (День 1).

Запуск: pytest -v
"""

from __future__ import annotations

import asyncio
import time

import aiohttp
import pytest

from crawler import AsyncCrawler


@pytest.mark.asyncio
async def test_fetch_valid_url():
    async with AsyncCrawler(max_concurrent=2) as crawler:
        content = await crawler.fetch_url("https://example.com")
    assert isinstance(content, str)
    assert "Example Domain" in content


@pytest.mark.asyncio
async def test_fetch_urls_parallel_returns_successful_only():
    urls = [
        "https://example.com",
        "https://httpbin.org/get",
        "https://this-domain-does-not-exist-12345.example",
    ]
    async with AsyncCrawler(max_concurrent=3) as crawler:
        results = await crawler.fetch_urls(urls)
    assert "https://example.com" in results
    assert "https://httpbin.org/get" in results
    assert "https://this-domain-does-not-exist-12345.example" not in results


@pytest.mark.asyncio
async def test_fetch_nonexistent_domain_raises():
    async with AsyncCrawler(max_concurrent=1) as crawler:
        with pytest.raises(aiohttp.ClientError):
            await crawler.fetch_url("https://this-domain-does-not-exist-12345.example")


@pytest.mark.asyncio
async def test_fetch_http_error_raises():
    async with AsyncCrawler(max_concurrent=1) as crawler:
        with pytest.raises(aiohttp.ClientResponseError) as exc_info:
            await crawler.fetch_url("https://httpbin.org/status/404")
    assert exc_info.value.status == 404


@pytest.mark.asyncio
async def test_timeout_raises():
    # Очень маленький таймаут чтения, а URL задерживает ответ
    async with AsyncCrawler(max_concurrent=1, read_timeout=0.1, total_timeout=1) as crawler:
        with pytest.raises((asyncio.TimeoutError, aiohttp.ClientError)):
            await crawler.fetch_url("https://httpbin.org/delay/2")


@pytest.mark.asyncio
async def test_parallel_faster_than_sequential():
    urls = [
        "https://httpbin.org/delay/1",
        "https://httpbin.org/delay/1",
        "https://httpbin.org/delay/1",
    ]

    async def sequential():
        async with AsyncCrawler(max_concurrent=1) as crawler:
            for url in urls:
                await crawler.fetch_url(url)

    async def parallel():
        async with AsyncCrawler(max_concurrent=3) as crawler:
            await crawler.fetch_urls(urls)

    start = time.perf_counter()
    await sequential()
    seq_time = time.perf_counter() - start

    start = time.perf_counter()
    await parallel()
    par_time = time.perf_counter() - start

    # Параллельная загрузка должна быть заметно быстрее
    assert par_time < seq_time
