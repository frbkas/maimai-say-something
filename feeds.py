"""Read the two public feeds and keep a bounded local queue of fresh articles."""
from __future__ import annotations

import html
import re
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta
from email.utils import parsedate_to_datetime
from html.parser import HTMLParser
from urllib.parse import urlsplit, urlunsplit
from xml.etree import ElementTree
from zoneinfo import ZoneInfo

import aiohttp

FEEDS = {
    "IT之家": "https://www.ithome.com/rss/",
    "少数派": "https://sspai.com/feed",
}
# B 站不走 RSS，单列一个来源名，抓取和正文由 bilibili.py 负责。
BILIBILI = "B站热门"
MAX_AGE = 48 * 3600
ZONE = ZoneInfo("Asia/Shanghai")


def window_start(now: float) -> float:
    local = datetime.fromtimestamp(now, ZONE).replace(hour=0, minute=0, second=0, microsecond=0)
    return (local - timedelta(days=1)).timestamp()
_BODY_LIMIT = 2 * 1024 * 1024
_AD_TITLE = re.compile(r"^(?:广告|推广)[：:丨,，\s]|【(?:广告|推广)】|(?:领券|满减|补贴价|到手价|限时抢购|好价汇总)")
_PATHS = {
    "IT之家": ({"www.ithome.com", "ithome.com"}, re.compile(r"/\d+/\d+/\d+\.htm")),
    "少数派": ({"sspai.com", "www.sspai.com"}, re.compile(r"/post/\d+")),
}
_BILIBILI_HOSTS = frozenset({"www.bilibili.com", "bilibili.com", "m.bilibili.com"})
_BILIBILI_PATH = re.compile(r"/video/(BV[0-9A-Za-z]{10})(?:/.*)?")
_BODY_TARGETS = {
    "IT之家": ("paragraph", ""),
    "少数派": ("", "article__main__content"),
}
_VOID_TAGS = frozenset({
    "area", "base", "br", "col", "embed", "hr", "img", "input", "link", "meta", "param", "source", "track", "wbr",
})
_SKIP_TAGS = frozenset({"script", "style"})


@dataclass(frozen=True)
class Article:
    source: str
    title: str
    url: str
    published: float
    excerpt: str


def article_url(source: str, raw: str) -> str:
    parts = urlsplit(raw.strip())
    hosts, path = _PATHS[source]
    if parts.scheme in {"https", "http"} and parts.netloc.lower() in hosts and path.fullmatch(parts.path):
        return urlunsplit(("https", urlsplit(FEEDS[source]).netloc, parts.path, "", ""))
    return ""


def resolve_article(raw: str) -> tuple[str, str]:
    """Return the source and canonical URL for a candidate link, or empty strings."""
    if not isinstance(raw, str) or not raw.strip():
        return "", ""
    for source in FEEDS:
        canonical = article_url(source, raw)
        if canonical:
            return source, canonical
    # 非 RSS 来源（B 站、热门榜单）延迟导入，避免和 feeds 形成循环依赖。
    from . import bilibili
    canonical = bilibili.resolve(raw)
    if canonical:
        return BILIBILI, canonical
    from .hot import resolve as resolve_hot
    return resolve_hot(raw)


class _BodyTextParser(HTMLParser):
    """收集目标元素内部的纯文本。

    只依赖标准库：宿主环境不保证装了 beautifulsoup4，正文解析不能假设它存在。
    """

    def __init__(self, match_id: str, match_class: str) -> None:
        super().__init__(convert_charrefs=True)
        self._match_id = match_id
        self._match_class = match_class
        self._depth = 0
        self._skip = 0
        self.parts: list[str] = []
        self.found = False

    def _matches(self, attrs: list[tuple[str, str | None]]) -> bool:
        values = dict(attrs)
        if self._match_id and values.get("id") == self._match_id:
            return True
        classes = (values.get("class") or "").split()
        return bool(self._match_class) and self._match_class in classes

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag in _SKIP_TAGS:
            if self._depth:
                self._skip += 1
            return
        if self._skip:
            if tag not in _VOID_TAGS:
                self._skip += 1
            return
        if self._depth:
            if tag not in _VOID_TAGS:
                self._depth += 1
            return
        if self._matches(attrs):
            self.found = True
            if tag not in _VOID_TAGS:
                self._depth = 1

    def handle_startendtag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if not self.found and not self._skip and not self._depth and self._matches(attrs):
            self.found = True

    def handle_endtag(self, tag: str) -> None:
        if tag in _SKIP_TAGS:
            if self._skip:
                self._skip -= 1
            return
        if self._skip or not self._depth:
            return
        self._depth -= 1

    def handle_data(self, data: str) -> None:
        if self._depth and not self._skip:
            text = data.strip()
            if text:
                self.parts.append(text)


def _plain_text(markup: str) -> str:
    """把 RSS 里的 HTML 片段压成一行纯文本。"""
    text = re.sub(r"<!\[CDATA\[|\]\]>", " ", markup or "")
    return " ".join(html.unescape(re.sub(r"<[^>]+>", " ", text)).split())


def extract_body(source: str, data: bytes) -> str:
    target = _BODY_TARGETS.get(source)
    if target is None:
        return ""
    parser = _BodyTextParser(*target)
    parser.feed(data.decode("utf-8", errors="replace"))
    parser.close()
    return "\n".join(parser.parts)


def parse_feed(source: str, data: bytes, now: float) -> dict[str, Article]:
    if re.search(rb"<!\s*(?:DOCTYPE|ENTITY)\b", data.replace(b"\x00", b""), re.I):
        raise ValueError("RSS 包含不支持的文档声明")
    root = ElementTree.fromstring(data)
    channel = root.find("channel")
    if channel is None:
        raise ValueError("RSS 缺少 channel")
    articles = {}
    for item in channel.findall("item"):
        try:
            url = article_url(source, item.findtext("link", ""))
            published = parsedate_to_datetime(item.findtext("pubDate", "")).timestamp()
        except (ValueError, OverflowError, OSError, AttributeError):
            continue
        title = " ".join(item.findtext("title", "").split())[:160]
        if not url or not title or published < window_start(now) or published > now + 600:
            continue
        markup = item.findtext("{http://purl.org/rss/1.0/modules/content/}encoded") or item.findtext("description", "")
        excerpt = _plain_text(markup)[:700]
        articles[url] = Article(source, title, url, published, excerpt)
    return articles


def extract_sspai(data: bytes) -> str:
    return extract_body("少数派", data)


async def fetch(client: aiohttp.ClientSession, url: str) -> bytes:
    async with client.get(url, allow_redirects=False) as response:
        if response.status != 200:
            raise ValueError(f"HTTP {response.status}")
        data = bytearray()
        async for chunk in response.content.iter_chunked(65536):
            data.extend(chunk)
            if len(data) > _BODY_LIMIT:
                raise ValueError("来源响应超出大小上限")
        return bytes(data)


async def refresh(client: aiohttp.ClientSession, source: str, now: float) -> list[Article]:
    articles = parse_feed(source, await fetch(client, FEEDS[source]), now)
    if not articles:
        raise ValueError("RSS 没有可识别的新近条目")
    return sorted(
        (row for row in articles.values() if not _AD_TITLE.search(row.title)),
        key=lambda row: row.published,
        reverse=True,
    )


def remember(queue: dict, articles: list[Article], now: float) -> None:
    queue.update({row.url: asdict(row) for row in articles})
    for url, row in list(queue.items()):
        if row["published"] < window_start(now):
            del queue[url]


def select_candidates(queue: dict, now: float) -> list[dict]:
    rows = sorted(queue.values(), key=lambda row: row["published"], reverse=True)
    return [row for row in rows if row["published"] >= window_start(now)]
