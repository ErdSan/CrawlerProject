"""Тесты для HTMLParser и fetch_and_parse (День 2)."""

from __future__ import annotations

import pytest

from crawler import AsyncCrawler, HTMLParser


SAMPLE_HTML = """
<!doctype html>
<html lang="en">
<head>
  <title>  Example Page  </title>
  <meta name="description" content="  Demo description  ">
  <meta name="keywords" content="python, crawler, async">
  <meta property="og:title" content="OG Example">
</head>
<body>
  <h1>Main heading</h1>
  <h2>Sub heading</h2>
  <p>Hello <strong>world</strong>.</p>
  <a href="/about">About</a>
  <a href="https://example.com/contact">Contact</a>
  <a href="page2.html#section">Page 2</a>
  <a href="mailto:test@example.com">Mail</a>
  <a href="javascript:void(0)">Bad</a>
  <img src="/img/logo.png" alt="Logo">
  <img src="https://cdn.example.com/pic.jpg" alt="Pic">
  <ul>
    <li>Item 1</li>
    <li>Item 2</li>
  </ul>
  <ol>
    <li>First</li>
  </ol>
  <table>
    <tr><th>Name</th><th>Value</th></tr>
    <tr><td>A</td><td>1</td></tr>
  </table>
  <script>console.log('ignore me')</script>
</body>
</html>
"""


@pytest.mark.asyncio
async def test_parse_html_valid_document():
    parser = HTMLParser()
    result = await parser.parse_html(SAMPLE_HTML, "https://example.com/base/")

    assert result["url"] == "https://example.com/base/"
    assert result["title"] == "Example Page"
    # Нормализация пробелов может отличаться в зависимости от парсера,
    # поэтому проверяем наличие ключевых слов.
    assert "Hello" in result["text"]
    assert "world" in result["text"]
    assert result["text_length"] == len(result["text"])
    assert result["metadata"]["description"] == "Demo description"
    assert result["metadata"]["keywords"] == "python, crawler, async"
    assert result["links_count"] == 3
    assert result["images_count"] == 2
    assert result["headings"]["h1"] == ["Main heading"]
    assert result["headings"]["h2"] == ["Sub heading"]
    assert result["lists"]["ul"] == [["Item 1", "Item 2"]]
    assert result["lists"]["ol"] == [["First"]]
    assert result["tables"][0]["rows_count"] == 2


@pytest.mark.asyncio
async def test_parse_html_broken_html_returns_partial_result():
    parser = HTMLParser()
    broken = "<html><head><title>Broken <meta name='x' content='1'></head><body><p>Text"
    result = await parser.parse_html(broken, "https://example.com")

    assert result["url"] == "https://example.com"
    assert "Broken" in result["title"]
    assert "Text" in result["text"]
    assert isinstance(result["links"], list)
    assert isinstance(result["metadata"], dict)


def test_extract_links_converts_relative_and_filters_invalid():
    parser = HTMLParser()
    from bs4 import BeautifulSoup

    soup = BeautifulSoup(
        """
        <a href="/a">A</a>
        <a href="b/c?q=1#frag">B</a>
        <a href="//cdn.example.com/lib.js">CDN</a>
        <a href="mailto:x@example.com">mail</a>
        <a href="javascript:alert(1)">js</a>
        <a href="https://other.com/x">other</a>
        """,
        "html.parser",
    )

    links = parser.extract_links(soup, "https://example.com/docs/index.html")
    assert "https://example.com/a" in links
    assert "https://example.com/docs/b/c?q=1" in links
    assert "https://cdn.example.com/lib.js" in links
    assert "https://other.com/x" in links
    assert all(not link.startswith("mailto:") for link in links)
    assert all(not link.startswith("javascript:") for link in links)


def test_extract_links_same_domain_only_option():
    parser = HTMLParser()
    from bs4 import BeautifulSoup

    soup = BeautifulSoup(
        '<a href="/internal">in</a><a href="https://external.com/p">out</a>',
        "html.parser",
    )
    links = parser.extract_links(soup, "https://example.com", same_domain_only=True)
    assert links == ["https://example.com/internal"]


def test_extract_images_resolves_relative_src():
    parser = HTMLParser()
    from bs4 import BeautifulSoup

    soup = BeautifulSoup('<img src="/img/a.png" alt="A"><img src=""><img src="/img/a.png" alt="dup">', "html.parser")
    images = parser.extract_images(soup, "https://example.com/page")
    assert images == [{"src": "https://example.com/img/a.png", "alt": "A"}]


@pytest.mark.asyncio
async def test_fetch_and_parse_returns_structured_data(monkeypatch):
    html = """
    <html><head><title>Demo</title><meta name="description" content="Desc"></head>
    <body><h1>Hello</h1><a href="/next">next</a></body></html>
    """

    async with AsyncCrawler(max_concurrent=2) as crawler:
        async def fake_fetch_html(url: str, **kwargs) -> tuple[str, str]:
            return html, url

        monkeypatch.setattr(crawler, "_fetch_html", fake_fetch_html)
        result = await crawler.fetch_and_parse("https://example.com/start")

    assert result["url"] == "https://example.com/start"
    assert result["title"] == "Demo"
    assert result["metadata"]["description"] == "Desc"
    assert "Hello" in result["text"]
    assert result["links"] == ["https://example.com/next"]
