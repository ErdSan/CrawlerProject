"""Локальные тесты редиректов (День 3, правки по ревью).

Используют локальный aiohttp-сервер, без выхода в интернет.
"""

from __future__ import annotations

import asyncio
from typing import AsyncIterator

import aiohttp
from aiohttp import web
import pytest

from crawler import AsyncCrawler


async def _start_server(app: web.Application) -> tuple[web.AppRunner, str]:
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]  # type: ignore[union-attr]
    return runner, f"http://127.0.0.1:{port}"


@pytest.fixture
async def local_servers() -> AsyncIterator[tuple[str, str, list[str]]]:
    external_hits: list[str] = []

    main_app = web.Application()

    async def old_handler(request: web.Request) -> web.Response:
        raise web.HTTPFound("/docs/index.html")

    async def docs_handler(request: web.Request) -> web.Response:
        return web.Response(
            text=(
                "<html><head><title>Docs</title></head><body>"
                '<a href="next.html">Next</a>'
                '<img src="pic.png" alt="Pic">'
                "</body></html>"
            ),
            content_type="text/html",
        )

    async def to_external_handler(request: web.Request) -> web.Response:
        raise web.HTTPFound(request.query["to"])

    main_app.router.add_get("/old", old_handler)
    main_app.router.add_get("/docs/index.html", docs_handler)
    main_app.router.add_get("/to-external", to_external_handler)

    other_app = web.Application()

    async def other_handler(request: web.Request) -> web.Response:
        external_hits.append(str(request.rel_url))
        return web.Response(text="<html><body>external</body></html>", content_type="text/html")

    other_app.router.add_get("/{tail:.*}", other_handler)

    main_runner, main_base = await _start_server(main_app)
    other_runner, other_base = await _start_server(other_app)
    try:
        yield main_base, other_base, external_hits
    finally:
        await main_runner.cleanup()
        await other_runner.cleanup()


@pytest.mark.asyncio
async def test_redirect_uses_final_url_for_relative_links_and_keeps_source_url(local_servers):
    main_base, _other_base, _hits = local_servers
    source_url = f"{main_base}/old"

    async with AsyncCrawler(max_concurrent=2, per_domain_limit=2) as crawler:
        result = await crawler.fetch_and_parse(source_url)

    assert result["url"] == source_url
    assert result["final_url"] == f"{main_base}/docs/index.html"
    assert f"{main_base}/docs/next.html" in result["links"]
    assert f"{main_base}/next.html" not in result["links"]
    assert f"{main_base}/docs/pic.png" in [img["src"] for img in result["images"]]


@pytest.mark.asyncio
async def test_crawl_blocks_redirect_to_external_domain_when_same_domain_only(local_servers):
    main_base, other_base, external_hits = local_servers
    start_url = f"{main_base}/to-external?to={other_base}/secret"

    async with AsyncCrawler(max_concurrent=2, per_domain_limit=2, max_depth=0) as crawler:
        results = await crawler.crawl(
            start_urls=[start_url],
            max_pages=10,
            max_depth=0,
            same_domain_only=True,
            progress_interval=3600,
        )

    assert results == {}
    assert start_url in crawler.failed_urls
    assert "Redirect blocked by crawl rules" in crawler.failed_urls[start_url]
    assert external_hits == []  # переход на внешний домен не состоялся
