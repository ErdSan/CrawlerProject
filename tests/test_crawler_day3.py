"""Тесты для очереди, фильтрации и crawl (День 3)."""

from __future__ import annotations

import asyncio

import aiohttp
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


def test_queue_requeues_when_smaller_depth_found():
    q = CrawlerQueue()
    assert q.add_url("https://example.com/x", priority=0, depth=2) is True
    # Нашли тот же URL на меньшей глубине — должен быть пере-добавлен
    assert q.add_url("https://example.com/x", priority=1, depth=1) is True

    stats = q.get_stats()
    assert stats["queued"] == 1
    assert q.get_depth("https://example.com/x") == 1


@pytest.mark.asyncio
async def test_queue_get_next_skips_stale_depth_entries():
    q = CrawlerQueue()
    q.add_url("https://example.com/x", priority=0, depth=2)
    q.add_url("https://example.com/x", priority=1, depth=1)  # обновление глубины

    item = await q.get_next_item()
    assert item == ("https://example.com/x", 1)
    assert await q.get_next_item() is None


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
async def test_crawl_reexpands_links_when_shorter_depth_discovered(monkeypatch):
    """Если URL найден позже по более короткому пути, его сохранённые ссылки должны быть раскрыты."""
    pages = {
        "https://site.test/fast": {
            "url": "https://site.test/fast",
            "title": "Fast",
            "text": "",
            "links": ["https://site.test/a"],
            "metadata": {},
        },
        "https://site.test/a": {
            "url": "https://site.test/a",
            "title": "A",
            "text": "",
            "links": ["https://site.test/x"],
            "metadata": {},
        },
        "https://site.test/slow": {
            "url": "https://site.test/slow",
            "title": "Slow",
            "text": "",
            "links": ["https://site.test/x"],
            "metadata": {},
        },
        "https://site.test/x": {
            "url": "https://site.test/x",
            "title": "X",
            "text": "",
            "links": ["https://site.test/y"],
            "metadata": {},
        },
        "https://site.test/y": {
            "url": "https://site.test/y",
            "title": "Y",
            "text": "",
            "links": [],
            "metadata": {},
        },
    }

    async def fake_fetch_and_parse(self, url: str, **kwargs):
        # Делаем быстрый путь реально быстрым, чтобы x сначала закрылся на глубине 2.
        if url == "https://site.test/slow":
            await asyncio.sleep(0.05)
        else:
            await asyncio.sleep(0)
        return pages[url]

    monkeypatch.setattr(AsyncCrawler, "fetch_and_parse", fake_fetch_and_parse)

    async with AsyncCrawler(max_concurrent=4, per_domain_limit=4, max_depth=2) as crawler:
        results = await crawler.crawl(
            start_urls=["https://site.test/fast", "https://site.test/slow"],
            max_pages=10,
            max_depth=2,
            same_domain_only=True,
            progress_interval=3600,
        )

    assert "https://site.test/y" in results
    assert set(results.keys()) == set(pages.keys())


@pytest.mark.asyncio
async def test_crawl_reexpands_in_flight_page_when_shorter_depth_found(monkeypatch):
    """Если страница ещё in-flight, когда её нашли по более короткому пути,
    её ссылки должны быть раскрыты с минимальной глубиной после завершения загрузки.
    """
    slow_done = asyncio.Event()

    pages = {
        "https://site.test/fast": {"url": "https://site.test/fast", "links": ["https://site.test/a"], "metadata": {}},
        "https://site.test/a": {"url": "https://site.test/a", "links": ["https://site.test/x"], "metadata": {}},
        "https://site.test/slow": {"url": "https://site.test/slow", "links": ["https://site.test/x"], "metadata": {}},
        "https://site.test/x": {"url": "https://site.test/x", "links": ["https://site.test/y"], "metadata": {}},
        "https://site.test/y": {"url": "https://site.test/y", "links": [], "metadata": {}},
    }

    async def fake_fetch_and_parse(self, url: str, **kwargs):
        if url == "https://site.test/slow":
            await asyncio.sleep(0.01)
            slow_done.set()
        elif url == "https://site.test/x":
            # Ждём, пока slow успеет обнаружить x с глубиной 1
            await asyncio.wait_for(slow_done.wait(), timeout=2)
        return pages[url]

    monkeypatch.setattr(AsyncCrawler, "fetch_and_parse", fake_fetch_and_parse)

    async with AsyncCrawler(max_concurrent=5, per_domain_limit=5, max_depth=2) as crawler:
        results = await crawler.crawl(
            start_urls=["https://site.test/fast", "https://site.test/slow"],
            max_pages=10,
            max_depth=2,
            same_domain_only=True,
            progress_interval=3600,
        )

    assert set(results.keys()) == set(pages.keys())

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


@pytest.mark.asyncio
async def test_crawl_uses_final_url_for_relative_links_and_keeps_source_url(monkeypatch):
    """Редирект: относительные ссылки резолвятся относительно конечного URL."""

    async def fake_fetch_and_parse(self, url: str, **kwargs):
        # Имитируем поведение fetch_and_parse после редиректа /old -> /docs/index.html
        return {
            "url": url,
            "final_url": "https://example.com/docs/index.html",
            "title": "Docs",
            "text": "",
            "links": ["https://example.com/docs/next.html"],
            "metadata": {},
        }

    monkeypatch.setattr(AsyncCrawler, "fetch_and_parse", fake_fetch_and_parse)

    async with AsyncCrawler(max_concurrent=2, per_domain_limit=2, max_depth=0) as crawler:
        results = await crawler.crawl(
            start_urls=["https://example.com/old"],
            max_pages=10,
            max_depth=0,
            same_domain_only=True,
            progress_interval=3600,
        )

    assert "https://example.com/old" in results
    page = results["https://example.com/old"]
    assert page["url"] == "https://example.com/old"
    assert page["final_url"] == "https://example.com/docs/index.html"
    assert page["links"] == ["https://example.com/docs/next.html"]


@pytest.mark.asyncio
async def test_crawl_blocks_redirect_to_external_domain_when_same_domain_only(monkeypatch):
    """При same_domain_only=True редирект на внешний домен должен блокироваться."""

    async def fake_fetch_and_parse(self, url: str, **kwargs):
        raise RuntimeError("ClientResponseError: 403 Redirect blocked by crawl rules: https://evil.test/")

    monkeypatch.setattr(AsyncCrawler, "fetch_and_parse", fake_fetch_and_parse)

    async with AsyncCrawler(max_concurrent=2, per_domain_limit=2, max_depth=0) as crawler:
        results = await crawler.crawl(
            start_urls=["https://example.com/"],
            max_pages=10,
            max_depth=0,
            same_domain_only=True,
            progress_interval=3600,
        )

    assert results == {}
    assert "https://example.com/" in crawler.failed_urls


@pytest.mark.asyncio
async def test_crawl_does_not_hang_when_all_max_pages_slots_reserved(monkeypatch):
    """max_pages=3 и 3 воркера: стартовая страница отдаёт три ссылки.

    Два слота заняты загрузками in-flight, третий воркер упирается в лимит резерва.
    Он не должен возвращать ссылку в очередь по кругу без ожидания: такой цикл
    не отдаёт управление event loop, и начатые загрузки не могут завершиться.
    """
    root = "https://site.test/"
    a = "https://site.test/a"
    b = "https://site.test/b"
    c = "https://site.test/c"
    pages = {
        root: {"url": root, "title": "Root", "text": "", "links": [a, b, c], "metadata": {}},
        a: {"url": a, "title": "A", "text": "", "links": [], "metadata": {}},
        b: {"url": b, "title": "B", "text": "", "links": [], "metadata": {}},
        c: {"url": c, "title": "C", "text": "", "links": [], "metadata": {}},
    }
    calls: list[str] = []

    async def fake_fetch_and_parse(self, url: str, **kwargs):
        calls.append(url)
        if url != root:
            # Держим слоты занятыми, чтобы свободный воркер упёрся в исчерпанный резерв.
            await asyncio.sleep(0.05)
        return pages[url]

    monkeypatch.setattr(AsyncCrawler, "fetch_and_parse", fake_fetch_and_parse)

    async with AsyncCrawler(max_concurrent=3, per_domain_limit=3, max_depth=1) as crawler:
        results = await asyncio.wait_for(
            crawler.crawl(
                start_urls=[root],
                max_pages=3,
                max_depth=1,
                same_domain_only=True,
                progress_interval=3600,
            ),
            timeout=5,
        )

    assert len(results) == 3
    assert root in results
    assert set(results) <= {root, a, b, c}
    # Лишняя загрузка сверх max_pages не запускалась, уже загруженные страницы не отброшены.
    assert len(calls) == 3


@pytest.mark.asyncio
async def test_crawl_wakes_waiting_worker_when_slot_freed_by_error(monkeypatch):
    """Воркер, ожидающий слот, должен проснуться после освобождения резерва при ошибке."""
    root = "https://site.test/"
    bad = "https://site.test/bad"
    good = "https://site.test/good"
    pages = {
        root: {"url": root, "title": "Root", "text": "", "links": [bad, good], "metadata": {}},
        good: {"url": good, "title": "Good", "text": "", "links": [], "metadata": {}},
    }

    async def fake_fetch_and_parse(self, url: str, **kwargs):
        if url == bad:
            # Пока bad грузится, второй воркер ждёт освобождения слота.
            await asyncio.sleep(0.05)
            raise aiohttp.ClientError("boom")
        return pages[url]

    monkeypatch.setattr(AsyncCrawler, "fetch_and_parse", fake_fetch_and_parse)

    async with AsyncCrawler(max_concurrent=3, per_domain_limit=3, max_depth=1) as crawler:
        results = await asyncio.wait_for(
            crawler.crawl(
                start_urls=[root],
                max_pages=2,
                max_depth=1,
                same_domain_only=True,
                progress_interval=3600,
            ),
            timeout=5,
        )

    assert set(results) == {root, good}
    assert bad in crawler.failed_urls

