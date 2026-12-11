"""Decoding and parsing of archived HTML."""

import codecs
import re
from urllib.parse import urljoin, urlsplit

from bs4 import BeautifulSoup


META_CHARSET = re.compile(
    rb"<meta\b[^>]*\bcharset\s*=\s*['\"]?\s*([a-z0-9_.:-]+)", re.IGNORECASE
)


def decode_html(raw_html, charset=None):
    if raw_html.startswith(codecs.BOM_UTF8):
        encoding = "utf-8-sig"
    elif raw_html.startswith((codecs.BOM_UTF32_LE, codecs.BOM_UTF32_BE)):
        encoding = "utf-32"
    elif raw_html.startswith((codecs.BOM_UTF16_LE, codecs.BOM_UTF16_BE)):
        encoding = "utf-16"
    else:
        meta_charset = META_CHARSET.search(raw_html[:4096])
        encoding = charset or (meta_charset[1].decode("ascii") if meta_charset else "utf-8")

    for candidate in (encoding, "utf-8"):
        try:
            return raw_html.decode(candidate), False
        except LookupError:
            continue
        except UnicodeDecodeError:
            return raw_html.decode(candidate, errors="replace"), True


def resolve_link(base_url, href):
    href = href.strip()
    if not href or href.startswith("#"):
        return None

    try:
        absolute = urljoin(base_url, href)
        parts = urlsplit(absolute)
        if parts.scheme in ("http", "https") and parts.hostname:
            return absolute, parts.hostname.rstrip(".")
    except ValueError:
        return None

    return None


def parse_html(raw_html, page_url, charset=None):
    if raw_html is None:
        return None, None, None, [], False

    html, decode_replaced = decode_html(raw_html, charset)
    soup = BeautifulSoup(html, "html.parser")
    title = " ".join(soup.title.get_text(" ", strip=True).split()) if soup.title else None
    declared_language = soup.html.get("lang") if soup.html else None

    base = soup.find("base", href=True)
    base_link = resolve_link(page_url, base["href"]) if base else None
    base_url = base_link[0] if base_link else page_url
    links = []
    for element in soup.select("a[href], area[href]"):
        link = resolve_link(base_url, element["href"])
        if link:
            links.append(link)

    hidden = soup.select("head, title, script, style, template, nav, [role=navigation], [hidden]")
    for element in reversed(hidden):
        element.decompose()

    content = soup.body or soup
    text = " ".join(content.get_text(" ", strip=True).split())
    return title, text, declared_language, links, decode_replaced
