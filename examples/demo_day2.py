from __future__ import annotations

import asyncio
import json
import logging
import sys
from pathlib import Path

# Позволяет запускать скрипт напрямую из PyCharm/любой рабочей директории
ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from crawler import AsyncCrawler


def setup_logging() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
        datefmt="%H:%M:%S",
    )


def print_summary(result: dict) -> None:
    summary = {
        "url": result.get("url"),
        "title": result.get("title"),
        "text_length": result.get("text_length", len(result.get("text", ""))),
        "links_count": result.get("links_count", len(result.get("links", []))),
        "images_count": result.get("images_count", len(result.get("images", []))),
        "links": (result.get("links") or [])[:5],
    }
    print(json.dumps(summary, ensure_ascii=False, indent=2))


async def main() -> None:
    setup_logging()
    urls = [
        "https://example.com",
        "https://www.python.org",
        "https://httpbin.org/html",
    ]

    print("=" * 70)
    print("День 2: загрузка + парсинг HTML")
    print("=" * 70)

    async with AsyncCrawler(max_concurrent=5) as crawler:
        for url in urls:
            try:
                result = await crawler.fetch_and_parse(url)
                print("\n--- Результат ---")
                print_summary(result)

                headings = result.get("headings", {})
                h1 = headings.get("h1", [])
                if h1:
                    print(f"H1: {h1[:2]}")

                metadata = result.get("metadata", {})
                description = metadata.get("description", "")
                if description:
                    print(f"Description: {description[:120]}")

            except Exception as exc:
                print(f"\n[ОШИБКА] {url}: {type(exc).__name__}: {exc}")


if __name__ == "__main__":
    asyncio.run(main())
