from __future__ import annotations

import asyncio
import logging
import sys
import time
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


async def fetch_sequential(urls: list[str]) -> tuple[dict[str, str], float]:
    crawler = AsyncCrawler(max_concurrent=1)
    start = time.perf_counter()
    results: dict[str, str] = {}
    try:
        for url in urls:
            try:
                results[url] = await crawler.fetch_url(url)
            except Exception:
                # Ошибка уже залогирована внутри crawler
                pass
    finally:
        await crawler.close()
    return results, time.perf_counter() - start


async def fetch_parallel(urls: list[str], max_concurrent: int = 5) -> tuple[dict[str, str], float]:
    start = time.perf_counter()
    async with AsyncCrawler(max_concurrent=max_concurrent) as crawler:
        results = await crawler.fetch_urls(urls)
    return results, time.perf_counter() - start


async def main() -> None:
    setup_logging()
    urls = [
        "https://example.com",
        "https://www.python.org",
        "https://httpbin.org/delay/1",
        "https://httpbin.org/delay/2",
        "https://httpbin.org/status/404",  # демонстрация HTTP-ошибки
        "https://httpbin.org/get",
        "https://this-domain-does-not-exist-12345.example",  # демонстрация сетевой ошибки
    ]

    print("=" * 70)
    print("Демонстрация: параллельная загрузка")
    print("=" * 70)
    parallel_results, parallel_time = await fetch_parallel(urls, max_concurrent=5)
    print(f"\nПараллельно: загружено {len(parallel_results)}/{len(urls)} за {parallel_time:.2f} с")
    for url in urls:
        status = "OK" if url in parallel_results else "ОШИБКА"
        size = len(parallel_results[url]) if url in parallel_results else 0
        print(f"  [{status:6}] {url} ({size} байт)")

    print("\n" + "=" * 70)
    print("Демонстрация: последовательная загрузка (для сравнения)")
    print("=" * 70)
    # Берём только валидные URL для честного сравнения времени
    valid_urls = [
        "https://example.com",
        "https://www.python.org",
        "https://httpbin.org/delay/1",
        "https://httpbin.org/delay/2",
        "https://httpbin.org/get",
    ]
    seq_results, seq_time = await fetch_sequential(valid_urls)
    par_results_valid, par_time_valid = await fetch_parallel(valid_urls, max_concurrent=5)
    print(f"\nПоследовательно: {len(seq_results)}/{len(valid_urls)} за {seq_time:.2f} с")
    print(f"Параллельно:     {len(par_results_valid)}/{len(valid_urls)} за {par_time_valid:.2f} с")
    if par_time_valid > 0:
        speedup = seq_time / par_time_valid
        print(f"Ускорение: x{speedup:.2f}")


if __name__ == "__main__":
    asyncio.run(main())
