"""Тесты для очереди, фильтрации и crawl (День 3)."""

from __future__ import annotations

import asyncio

import pytest

from crawler import AsyncCrawler, CrawlerQueue, SemaphoreManager


def test_queue_priority_and_dedup():
    q = CrawlerQueue()
    assert q.add_url("https://example.com/a", priority=1, depth=0) is True
    assert q.add_url("https://example.com/b", priority=10, depth=0) is True
    assert q.add_url("https://example.com/c", priority=5, depth=0) is True
    # duplicate
    assert q.add_url("https://example.com/b", priority=100, depth=0) is False

    stats = q.get_stats()
    assert stats["queued"] == 3


@pytest.mark.asyncio
async def test_queue_get_next_returns_highest_priority_first():
    q = CrawlerQueue()
    q.add_url("https://example.com/low", priority=1, depth=0)
    q.add_url("https://example.com/high", priority=10, depth=0)
    q.add_url("https://example.com/mid", priority=5, depth=0)

    first = await q.get_next()
    second = await q.get_next()
    third = await q.get_next()
    assert first == "https://example.com/high"
    assert second == "https://example.com/mid"
    assert third == "https://example.com/low"


def test_queue_marks_processed_and_failed():
    q = CrawlerQueue()
    q.add_url("https://example.com/ok", priority=1)
    q.add_url("https://example.com/bad", priority=1)
    q.mark_processed("https://example.com/ok")
    q.mark_failed("https://example.com/bad", "boom")

    # already seen URLs should not be added again
    assert q.add_url("https://example.com/ok", priority=10) is False
    assert q.add_url("https://example.com/bad", priority=10) is False

    stats = q.get_stats()
    assert stats["processed"] == 1
    assert stats["failed"] == 1


@pytest.mark.asyncio
async def test_semaphore_manager_limits_per_domain():
    manager = SemaphoreManager(max_concurrent=5, per_domain_limit=1)
    entered = 0
    max_entered = 0
    lock = asyncio.Lock()

    async def worker():
        nonlocal entered, max_entered
        domain = await manager.acquire("https://same.example/path")
        try:
            async with lock:
                entered += 1
                max_entered = max(max_entered, entered)
            await asyncio.sleep(0.05)
        finally:
            async with lock:
                entered -= 1
            await manager.release(domain)

    await asyncio.gather(*(worker() for _ in range(3)))
    assert max_entered == 1


@pytest.mark.asyncio
async def test_crawl_respects_depth_same_domain_and_no_duplicates(monkeypatch):
    pages = {
        "https://example.com/": {
            "url": "https://example.com/",
            "title": "Home",
            "text": "home",
            "links": [
                "https://example.com/a",
                "https://example.com/b",
                "https://external.com/x",
                "https://example.com/a",  # duplicate
            ],
            "metadata": {},
            "text_length": 4,
            "links_count": 4,
            "images_count": 0,
        },
        "https://example.com/a": {
            "url": "https://example.com/a",
            "title": "A",
            "text": "a",
            "links": ["https://example.com/deep"],
            "metadata": {},
            "text_length": 1,
            "links_count": 1,
            "images_count": 0,
        },
        "https://example.com/b": {
            "url": "https://example.com/b",
            "title": "B",
            "text": "b",
            "links": ["https://example.com/"],
            "metadata": {},
            "text_length": 1,
            "links_count": 1,
            "images_count": 0,
        },
        "https://example.com/deep": {
            "url": "https://example.com/deep",
            "title": "Deep",
            "text": "deep",
            "links": [],
            "metadata": {},
            "text_length": 4,
            "links_count": 0,
            "images_count": 0,
        },
    }
    calls: list[str] = []

    async def fake_fetch_and_parse(self, url: str, **kwargs):
        calls.append(url)
        await asyncio.sleep(0)  # allow scheduling
        return pages[url]

    monkeypatch.setattr(AsyncCrawler, "fetch_and_parse", fake_fetch_and_parse)

    async with AsyncCrawler(max_concurrent=3, per_domain_limit=2, max_depth=1) as crawler:
        results = await crawler.crawl(
            start_urls=["https://example.com/"],
            max_pages=10,
            max_depth=1,
            same_domain_only=True,
            progress_interval=3600,
        )

    assert set(results.keys()) == {
        "https://example.com/",
        "https://example.com/a",
        "https://example.com/b",
    }
    assert "https://example.com/deep" not in results  # depth limit
    assert "https://external.com/x" not in results  # same-domain filter
    assert calls.count("https://example.com/a") == 1  # no duplicates
    assert len(crawler.visited_urls) == len(results)


@pytest.mark.asyncio
async def test_crawl_include_exclude_patterns(monkeypatch):
    pages = {
        "https://example.com/": {
            "url": "https://example.com/",
            "title": "Home",
            "text": "",
            "links": [
                "https://example.com/blog/1",
                "https://example.com/blog/2",
                "https://example.com/search?q=1",
                "https://example.com/about",
            ],
            "metadata": {},
            "text_length": 0,
            "links_count": 4,
            "images_count": 0,
        },
        "https://example.com/blog/1": {
            "url": "https://example.com/blog/1",
            "title": "Blog 1",
            "text": "",
            "links": [],
            "metadata": {},
            "text_length": 0,
            "links_count": 0,
            "images_count": 0,
        },
        "https://example.com/blog/2": {
            "url": "https://example.com/blog/2",
            "title": "Blog 2",
            "text": "",
            "links": [],
            "metadata": {},
            "text_length": 0,
            "links_count": 0,
            "images_count": 0,
        },
    }

    async def fake_fetch_and_parse(self, url: str, **kwargs):
        return pages[url]

    monkeypatch.setattr(AsyncCrawler, "fetch_and_parse", fake_fetch_and_parse)

    async with AsyncCrawler(max_concurrent=2, per_domain_limit=2) as crawler:
        results = await crawler.crawl(
            start_urls=["https://example.com/"],
            max_pages=10,
            max_depth=1,
            same_domain_only=True,
            include_patterns=[r"/$", r"/blog/"],
            exclude_patterns=[r"/search"],
            progress_interval=3600,
        )

    assert "https://example.com/" in results
    assert "https://example.com/blog/1" in results
    assert "https://example.com/blog/2" in results
    assert "https://example.com/about" not in results
    assert "https://example.com/search?q=1" not in results

