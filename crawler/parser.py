from __future__ import annotations

import asyncio
import logging
from typing import Any
from urllib.parse import urljoin, urldefrag, urlparse

from bs4 import BeautifulSoup, FeatureNotFound


class HTMLParser:
    """Парсер HTML-контента с извлечением структурированных данных."""

    def __init__(self, parser: str = "html.parser") -> None:
        self._parser = parser
        self._logger = logging.getLogger(self.__class__.__name__)

    def _make_soup(self, html: str) -> BeautifulSoup:
        """Создаёт BeautifulSoup с fallback на встроенный html.parser."""
        try:
            return BeautifulSoup(html or "", self._parser)
        except FeatureNotFound:
            if self._parser != "html.parser":
                self._logger.warning(
                    "Парсер '%s' недоступен, используется html.parser", self._parser
                )
                return BeautifulSoup(html or "", "html.parser")
            raise
        except Exception as exc:  # pragma: no cover - защитный fallback
            self._logger.warning("Ошибка создания DOM (%s), fallback на html.parser: %s", type(exc).__name__, exc)
            return BeautifulSoup(html or "", "html.parser")

    def _normalize_url(self, href: str, base_url: str) -> str | None:
        """Преобразует ссылку в абсолютный валидный URL или возвращает None."""
        if href is None:
            return None
        href = href.strip()
        if not href:
            return None

        lowered = href.lower()
        if lowered.startswith(("javascript:", "mailto:", "tel:", "data:", "vbscript:")):
            return None

        try:
            absolute = urljoin(base_url, href)
            absolute, _frag = urldefrag(absolute)
            parsed = urlparse(absolute)
        except Exception as exc:
            self._logger.warning("Некорректный URL %r (base=%s): %s", href, base_url, exc)
            return None

        if parsed.scheme not in ("http", "https"):
            return None
        if not parsed.netloc:
            return None
        return absolute

    def _resolve_base_url(self, soup: BeautifulSoup, url: str) -> str:
        """Возвращает базовый URL документа с учётом первого <base href>.

        <base href> разрешается относительно конечного URL ответа. Если тег
        отсутствует или его href некорректен, базой остаётся URL страницы.
        """
        try:
            for tag in soup.find_all("base"):
                href = (tag.get("href") or "").strip()
                if not href:
                    continue
                resolved = self._normalize_url(href, url)
                if resolved:
                    return resolved
                self._logger.warning(
                    "Некорректный <base href=%r> на %s: используется URL страницы", href, url
                )
                return url
        except Exception as exc:
            self._logger.warning("Ошибка при разборе <base href> на %s: %s", url, exc)
        return url

    def _is_same_domain(self, url: str, base_url: str) -> bool:
        try:
            return urlparse(url).netloc.lower() == urlparse(base_url).netloc.lower()
        except Exception:
            return False

    def extract_links(
        self,
        soup: BeautifulSoup,
        base_url: str,
        *,
        same_domain_only: bool = False,
    ) -> list[str]:
        """Извлекает все ссылки из HTML и возвращает абсолютные URL."""
        links: list[str] = []
        seen: set[str] = set()
        try:
            anchors = soup.find_all("a")
        except Exception as exc:
            self._logger.warning("Ошибка при извлечении ссылок (%s): %s", base_url, exc)
            return links

        for tag in anchors:
            try:
                href = tag.get("href")
                normalized = self._normalize_url(href, base_url)
                if not normalized:
                    continue
                if same_domain_only and not self._is_same_domain(normalized, base_url):
                    continue
                if normalized in seen:
                    continue
                seen.add(normalized)
                links.append(normalized)
            except Exception as exc:
                self._logger.warning("Пропущена некорректная ссылка на %s: %s", base_url, exc)
        return links

    def extract_text(self, soup: BeautifulSoup, selector: str | None = None) -> str:
        """Извлекает текстовое содержимое страницы или выбранного блока."""
        try:
            root: Any = soup
            if selector:
                root = soup.select_one(selector)
                if root is None:
                    self._logger.warning("CSS-селектор %r не найден, возвращена пустая строка", selector)
                    return ""

            # Убираем шумные элементы
            for tag in root.find_all(["script", "style", "noscript", "template"]):
                tag.decompose()

            text = root.get_text(separator=" ", strip=True)
            return " ".join(text.split())
        except Exception as exc:
            self._logger.warning("Ошибка при извлечении текста: %s", exc)
            return ""

    def extract_metadata(self, soup: BeautifulSoup) -> dict[str, str]:
        """Извлекает метаданные страницы (title, description, keywords и др.)."""
        metadata: dict[str, str] = {}
        try:
            title_tag = soup.find("title")
            if title_tag and title_tag.get_text(strip=True):
                metadata["title"] = " ".join(title_tag.get_text(" ", strip=True).split())
        except Exception as exc:
            self._logger.warning("Ошибка при извлечении title: %s", exc)

        try:
            for meta in soup.find_all("meta"):
                name = (meta.get("name") or meta.get("property") or meta.get("http-equiv") or "").strip().lower()
                content = meta.get("content")
                if not name or not content:
                    continue
                content = " ".join(str(content).split())
                if content and name not in metadata:
                    metadata[name] = content
        except Exception as exc:
            self._logger.warning("Ошибка при извлечении meta-тегов: %s", exc)

        # Удобные алиасы
        if "description" not in metadata:
            for key in ("og:description", "twitter:description"):
                if key in metadata:
                    metadata["description"] = metadata[key]
                    break
        if "keywords" not in metadata:
            metadata.setdefault("keywords", "")
        if "description" not in metadata:
            metadata.setdefault("description", "")

        return metadata

    def extract_images(self, soup: BeautifulSoup, base_url: str) -> list[dict[str, str]]:
        """Извлекает изображения (src, alt) с преобразованием src в абсолютный URL."""
        images: list[dict[str, str]] = []
        seen: set[str] = set()
        try:
            for img in soup.find_all("img"):
                raw_src = (img.get("src") or "").strip()
                if not raw_src:
                    continue
                src = self._normalize_url(raw_src, base_url)
                if not src or src in seen:
                    continue
                seen.add(src)
                alt = " ".join((img.get("alt") or "").split())
                images.append({"src": src, "alt": alt})
        except Exception as exc:
            self._logger.warning("Ошибка при извлечении изображений: %s", exc)
        return images

    def extract_headings(self, soup: BeautifulSoup) -> dict[str, list[str]]:
        """Извлекает заголовки h1-h3."""
        headings: dict[str, list[str]] = {"h1": [], "h2": [], "h3": []}
        try:
            for level in headings:
                for tag in soup.find_all(level):
                    text = " ".join(tag.get_text(" ", strip=True).split())
                    if text:
                        headings[level].append(text)
        except Exception as exc:
            self._logger.warning("Ошибка при извлечении заголовков: %s", exc)
        return headings

    def extract_tables(self, soup: BeautifulSoup) -> list[dict[str, Any]]:
        """Извлекает табличные данные."""
        tables: list[dict[str, Any]] = []
        try:
            for table in soup.find_all("table"):
                rows: list[list[str]] = []
                for tr in table.find_all("tr"):
                    cells = tr.find_all(["th", "td"])
                    row = [" ".join(cell.get_text(" ", strip=True).split()) for cell in cells]
                    if any(cell for cell in row):
                        rows.append(row)
                if rows:
                    tables.append({"rows": rows, "rows_count": len(rows)})
        except Exception as exc:
            self._logger.warning("Ошибка при извлечении таблиц: %s", exc)
        return tables

    def extract_lists(self, soup: BeautifulSoup) -> dict[str, list[list[str]]]:
        """Извлекает списки ul/ol."""
        result: dict[str, list[list[str]]] = {"ul": [], "ol": []}
        try:
            for list_tag_name in ("ul", "ol"):
                for lst in soup.find_all(list_tag_name):
                    items: list[str] = []
                    for li in lst.find_all("li", recursive=False):
                        text = " ".join(li.get_text(" ", strip=True).split())
                        if text:
                            items.append(text)
                    # Fallback если li не найдены как прямые дети
                    if not items:
                        for li in lst.find_all("li"):
                            text = " ".join(li.get_text(" ", strip=True).split())
                            if text:
                                items.append(text)
                    if items:
                        result[list_tag_name].append(items)
        except Exception as exc:
            self._logger.warning("Ошибка при извлечении списков: %s", exc)
        return result

    async def parse_html(self, html: str, url: str) -> dict[str, Any]:
        """Парсит HTML и возвращает структурированные данные.

        При ошибках парсинга возвращает частичный результат и логирует предупреждение.
        """
        result: dict[str, Any] = {
            "url": url,
            "title": "",
            "text": "",
            "text_length": 0,
            "links": [],
            "links_count": 0,
            "metadata": {"title": "", "description": "", "keywords": ""},
            "images": [],
            "images_count": 0,
            "headings": {"h1": [], "h2": [], "h3": []},
            "tables": [],
            "lists": {"ul": [], "ol": []},
            "parse_error": None,
        }

        try:
            soup = await asyncio.to_thread(self._make_soup, html)
        except Exception as exc:
            self._logger.warning("Не удалось разобрать HTML для %s: %s", url, exc)
            result["parse_error"] = str(exc)
            return result

        # Базовый адрес для относительных ссылок и изображений: первый <base href>,
        # разрешённый относительно конечного URL ответа (иначе сам URL страницы).
        base_url = self._resolve_base_url(soup, url)

        # Каждый блок извлечения независим, чтобы вернуть частичный результат.
        try:
            result["metadata"] = self.extract_metadata(soup)
        except Exception as exc:
            self._logger.warning("Частичная ошибка metadata для %s: %s", url, exc)

        result["title"] = result.get("metadata", {}).get("title", "") or ""

        try:
            result["text"] = self.extract_text(soup)
            result["text_length"] = len(result["text"])
        except Exception as exc:
            self._logger.warning("Частичная ошибка text для %s: %s", url, exc)

        try:
            result["links"] = self.extract_links(soup, base_url)
            result["links_count"] = len(result["links"])
        except Exception as exc:
            self._logger.warning("Частичная ошибка links для %s: %s", url, exc)

        try:
            result["images"] = self.extract_images(soup, base_url)
            result["images_count"] = len(result["images"])
        except Exception as exc:
            self._logger.warning("Частичная ошибка images для %s: %s", url, exc)

        try:
            result["headings"] = self.extract_headings(soup)
        except Exception as exc:
            self._logger.warning("Частичная ошибка headings для %s: %s", url, exc)

        try:
            result["tables"] = self.extract_tables(soup)
        except Exception as exc:
            self._logger.warning("Частичная ошибка tables для %s: %s", url, exc)

        try:
            result["lists"] = self.extract_lists(soup)
        except Exception as exc:
            self._logger.warning("Частичная ошибка lists для %s: %s", url, exc)

        return result
