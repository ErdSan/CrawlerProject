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


async def main() -> None:
    setup_logging()

    start_urls = [
        "https://example.com",
        "https://www.python.org",
    ]

    async with AsyncCrawler(max_concurrent=5, per_domain_limit=2, max_depth=1) as crawler:
        results = await crawler.crawl(
            start_urls=start_urls,
            max_pages=10,
            max_depth=1,
            same_domain_only=True,
            exclude_patterns=[r"/search", r"#"],
            progress_interval=1.0,
        )

    output_dir = ROOT / "output"
    output_dir.mkdir(parents=True, exist_ok=True)
    output_path = output_dir / "day3_results.json"

    # Полный словарь результатов обхода сохраняется в JSON
    output_path.write_text(json.dumps(results, ensure_ascii=False, indent=2), encoding="utf-8")

    print("\n" + "=" * 70)
    print(f"Обработано страниц: {len(results)}")
    print(f"Ошибок: {len(crawler.failed_urls)}")
    print(f"Посещено URL: {len(crawler.visited_urls)}")
    print(f"Результаты сохранены в: {output_path}")
    print("=" * 70)

    for url, data in list(results.items())[:10]:
        summary = {
            "url": url,
            "title": data.get("title"),
            "text_length": data.get("text_length", len(data.get("text", ""))),
            "links_count": data.get("links_count", len(data.get("links", []))),
            "images_count": data.get("images_count", len(data.get("images", []))),
        }
        print(json.dumps(summary, ensure_ascii=False))


if __name__ == "__main__":
    asyncio.run(main())
