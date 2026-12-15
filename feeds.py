"""Read the two public feeds and keep a bounded local queue of fresh articles."""
from __future__ import annotations

import asyncio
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
    "爱范儿": "https://www.ifanr.com/feed",
    "IT之家": "https://www.ithome.com/rss/",
}
_ITHOME = "IT之家"
_ITHOME_RANK_URL = "https://www.ithome.com/block/rank.html"
_ITHOME_GRADE_URL = "https://dyn.ithome.com/grade/{newsid}"
_ITHOME_GRADE_TIMEOUT = 3.0
_ITHOME_MAX_ITEMS = 20
_GRADE_SCORE = re.compile(r"文章价值\s*<span[^>]*>\s*([0-9]+(?:\.[0-9]+)?)\s*</span>\s*分")
_GRADE_RATERS = re.compile(r"([0-9]+)\s*人打分")
_GRADE_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                  "(KHTML, like Gecko) Chrome/124.0 Safari/537.36",
    "Referer": "https://www.ithome.com/",
}
# B 站不走 RSS，单列一个来源名，抓取和正文由 bilibili.py 负责。
BILIBILI = "B站热门"
ZONE = ZoneInfo("Asia/Shanghai")


def window_start(now: float) -> float:
    local = datetime.fromtimestamp(now, ZONE).replace(hour=0, minute=0, second=0, microsecond=0)
    return (local - timedelta(days=1)).timestamp()
_BODY_LIMIT = 2 * 1024 * 1024
_AD_TITLE = re.compile(
    r"^(?:广告|推广)[：:丨,，\s]"
    r"|【(?:广告|推广)】"
    r"|(?:领券|满减|补贴价|到手价|限时抢购|好价汇总"
    r"|→\s*\d+(?:\.\d+)?\s*元"
    r"|\d+(?:\.\d+)?\s*元[^\n]{0,16}新低|新低\s*\d+(?:\.\d+)?\s*元|史低"
    r"|国补(?:价|后|再降|直降|立减|到手)|(?:享|叠|叠加)国补"
    r"|直降|立减|补货|以旧换新"
    r"|先享价|(?:现时|限时)?权益价"
    r"|预售[^\n]*万元|国行开售|限时优惠|秒杀价)"
)


def is_ad_title(title: str) -> bool:
    return bool(_AD_TITLE.search(title or ""))
_PATHS = {
    "爱范儿": ({"www.ifanr.com", "ifanr.com"}, re.compile(r"(/\d+)/?")),
    "IT之家": ({"www.ithome.com", "ithome.com"}, re.compile(r"(/\d+/\d+/\d+\.htm)")),
}
_BODY_TARGETS = {
    "爱范儿": ("", "c-article-content"),
    "IT之家": ("paragraph", ""),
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
    rank: int = 0


def candidate_sort_key(row: dict) -> tuple[int, int, float]:
    """Ranked items sort ahead in rank order (1, 2, ...); unranked items follow newest-first."""
    raw_rank = row.get("rank")
    rank = int(raw_rank) if isinstance(raw_rank, (int, float)) and raw_rank > 0 else 0
    published = float(row.get("published") or 0.0)
    return (1 if rank > 0 else 0, -rank if rank > 0 else 0, published)


def article_url(source: str, raw: str) -> str:
    parts = urlsplit(raw.strip())
    if parts.scheme not in {"https", "http"}:
        return ""
    host = parts.netloc.lower()
    rule = _PATHS.get(source)
    if rule is None:
        return ""
    hosts, pattern = rule
    if host not in hosts:
        return ""
    matched = pattern.fullmatch(parts.path)
    if not matched:
        return ""
    return urlunsplit(("https", urlsplit(FEEDS[source]).netloc, matched.group(1), "", ""))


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
        self._stack: list[str] = []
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
            if self._stack:
                self._skip += 1
            return
        if self._skip:
            return
        if self._stack:
            if tag in {"p", "li"} and len(self._stack) > 1 and self._stack[-1] == tag:
                self._stack.pop()
            if tag not in _VOID_TAGS:
                self._stack.append(tag)
            return
        if not self.found and self._matches(attrs):
            self.found = True
            if tag not in _VOID_TAGS:
                self._stack.append(tag)

    def handle_startendtag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if not self.found and not self._skip and not self._stack and self._matches(attrs):
            self.found = True

    def handle_endtag(self, tag: str) -> None:
        if tag in _SKIP_TAGS:
            if self._skip > 0:
                self._skip -= 1
            return
        if self._skip or not self._stack:
            return
        for idx in range(len(self._stack) - 1, -1, -1):
            if self._stack[idx] == tag:
                del self._stack[idx:]
                break

    def handle_data(self, data: str) -> None:
        if self._stack and not self._skip:
            text = data.strip()
            if text:
                self.parts.append(text)


def _plain_text(markup: str) -> str:
    """把 RSS 里的 HTML 片段压成一行纯文本。"""
    text = re.sub(r"<!\[CDATA\[|\]\]>", " ", markup or "")
    return " ".join(html.unescape(re.sub(r"<[^>]+>", " ", text)).split())


class _ITHomeRankParser(HTMLParser):
    """Extract (title, href) pairs exclusively from IT之家 24h daily rank <ul id="d-1">."""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self._ul_depth = 0
        self._done = False
        self._in_link = False
        self._href = ""
        self._attr_title = ""
        self._text_parts: list[str] = []
        self.items: list[tuple[str, str]] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if self._done:
            return
        values = dict(attrs)
        if tag == "ul":
            if self._ul_depth > 0:
                self._ul_depth += 1
            elif values.get("id") == "d-1":
                self._ul_depth = 1
            return
        if self._ul_depth > 0 and tag == "a":
            self._in_link = True
            self._href = values.get("href") or ""
            self._attr_title = values.get("title") or ""
            self._text_parts.clear()

    def handle_endtag(self, tag: str) -> None:
        if self._done or self._ul_depth == 0:
            return
        if tag == "a" and self._in_link:
            raw_title = self._attr_title or "".join(self._text_parts)
            self.items.append((raw_title, self._href))
            self._in_link = False
            self._href = ""
            self._attr_title = ""
            self._text_parts.clear()
            return
        if tag == "ul":
            self._ul_depth -= 1
            if self._ul_depth == 0:
                self._in_link = False
                self._done = True

    def handle_data(self, data: str) -> None:
        if self._in_link:
            self._text_parts.append(data)


def parse_ithome_rank(data: bytes) -> list[tuple[str, str]]:
    """Parse IT之家 daily rank HTML (#d-1) into deduplicated (title, canonical_url) pairs."""
    parser = _ITHomeRankParser()
    parser.feed(data.decode("utf-8", errors="replace"))
    parser.close()
    rows: list[tuple[str, str]] = []
    seen: set[str] = set()
    for raw_title, raw_href in parser.items:
        url = article_url(_ITHOME, raw_href)
        title = " ".join(raw_title.split())[:160]
        if not url or not title or url in seen:
            continue
        seen.add(url)
        rows.append((title, url))
    return rows


def ithome_newsid(url: str) -> str:
    """从 IT之家文章链接推出评分接口需要的 newsid，例如 /1/041/764.htm → 1041764。"""
    canonical = article_url(_ITHOME, url)
    if not canonical:
        return ""
    digits = re.sub(r"\D", "", urlsplit(canonical).path)
    return str(int(digits)) if digits else ""


def parse_ithome_grade(text: str) -> str:
    """解析 IT之家“文章价值”评分脚本片段，返回可直接拼进正文的一行。"""
    if not isinstance(text, str) or not text:
        return ""
    score = _GRADE_SCORE.search(text)
    if not score:
        return ""
    raters = _GRADE_RATERS.search(text)
    count = f"（{raters.group(1)} 人打分）" if raters else ""
    return f"文章价值：{score.group(1)} 分{count}"


async def ithome_grade(client: aiohttp.ClientSession, url: str) -> str:
    """读 IT之家文章正文时附带评分；接口失败、超时或老文章无数据都返回空串。"""
    newsid = ithome_newsid(url)
    if not newsid:
        return ""
    try:
        async with asyncio.timeout(_ITHOME_GRADE_TIMEOUT):
            async with client.get(_ITHOME_GRADE_URL.format(newsid=newsid),
                                  headers=_GRADE_HEADERS, allow_redirects=False) as response:
                if response.status != 200:
                    return ""
                raw = await read_bounded(response)
    except (aiohttp.ClientError, TimeoutError, ValueError):
        return ""
    return parse_ithome_grade(raw.decode("utf-8", errors="replace"))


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


async def read_bounded(response: aiohttp.ClientResponse, limit: int = _BODY_LIMIT) -> bytes:
    """流式读取响应体，超过字节上限时直接中止。"""
    data = bytearray()
    async for chunk in response.content.iter_chunked(65536):
        data.extend(chunk)
        if len(data) > limit:
            raise ValueError("来源响应超出大小上限")
    return bytes(data)


async def fetch(client: aiohttp.ClientSession, url: str) -> bytes:
    async with client.get(url, allow_redirects=False) as response:
        if response.status != 200:
            raise ValueError(f"HTTP {response.status}")
        return await read_bounded(response)


async def refresh(client: aiohttp.ClientSession, source: str, now: float) -> list[Article]:
    articles = parse_feed(source, await fetch(client, FEEDS[source]), now)
    if source != _ITHOME:
        if not articles:
            raise ValueError("RSS 没有可识别的新近条目")
        return sorted(
            (row for row in articles.values() if not is_ad_title(row.title)),
            key=lambda row: row.published,
            reverse=True,
        )

    try:
        rank_rows = parse_ithome_rank(await fetch(client, _ITHOME_RANK_URL))
    except (aiohttp.ClientError, TimeoutError, ValueError):
        rank_rows = []

    picked: list[Article] = []
    seen: set[str] = set()
    for title, url in rank_rows:
        if url in seen or is_ad_title(title):
            continue
        seen.add(url)
        rank_pos = len(picked) + 1
        existing = articles.get(url)
        if existing is not None:
            picked.append(Article(
                source,
                title or existing.title,
                url,
                existing.published,
                existing.excerpt,
                rank=rank_pos,
            ))
        else:
            picked.append(Article(
                source,
                title,
                url,
                now - (rank_pos - 1) * 0.001,
                "",
                rank=rank_pos,
            ))
        if len(picked) >= _ITHOME_MAX_ITEMS:
            break

    if len(picked) < _ITHOME_MAX_ITEMS:
        for row in sorted(articles.values(), key=lambda item: item.published, reverse=True):
            if row.url in seen or is_ad_title(row.title):
                continue
            seen.add(row.url)
            picked.append(row)
            if len(picked) >= _ITHOME_MAX_ITEMS:
                break

    if not picked:
        raise ValueError("RSS 没有可识别的新近条目")
    return picked


def remember(queue: dict, articles: list[Article], now: float) -> None:
    ranked_sources = {row.source for row in articles if row.rank > 0}
    for row in queue.values():
        if isinstance(row, dict) and row.get("source") in ranked_sources:
            row["rank"] = 0
    for row in articles:
        item = asdict(row)
        existing = queue.get(row.url)
        if isinstance(existing, dict):
            prev = existing.get("published")
            if isinstance(prev, (int, float)) and prev > 0:
                item["published"] = min(float(prev), item["published"])
        queue[row.url] = item
    cutoff = window_start(now)
    for url, row in list(queue.items()):
        if row["published"] < cutoff:
            del queue[url]


def select_candidates(queue: dict, now: float) -> list[dict]:
    rows = sorted(queue.values(), key=candidate_sort_key, reverse=True)
    return [row for row in rows if row["published"] >= window_start(now)]
