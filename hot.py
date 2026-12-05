"""标题级热门来源（知乎/抖音/微博/头条/V2EX）的抓取与读取。

这些来源都只有公开榜单，没有可匿名抓取的正文；正文工具会给模型一段
「标题 + 摘要/热度」的短资料，并明确告知没有正文，避免它编内容。
每个来源单独失败，不影响其它来源。

知乎从 2026-12-05 起对无登录请求统一返回 403（unhuman 风控），这里加了一层
tophub 镜像兜底：接口还能用就直连，被拦就解析镜像页，两个都失败才报错。
"""
from __future__ import annotations

import html
import logging
import re
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any
from urllib.parse import parse_qs, quote, urlsplit, urlunsplit

import aiohttp

from .feeds import Article

_LOG = logging.getLogger(__name__)
_UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
       "(KHTML, like Gecko) Chrome/124.0 Safari/537.36")
_JSON_HEADERS = {"Accept": "application/json, text/plain, */*"}
# 知乎直连被风控后用的公开镜像页（tophub 聚合的知乎热榜）。
_ZHIHU_TOPHUB = "https://tophub.today/n/mproPpoq6O"


def _strip(markup: str) -> str:
    return " ".join(html.unescape(re.sub(r"<[^>]+>", " ", markup or "")).split())


def _note(row: dict[str, Any], kind: str) -> str:
    return (f"（{kind}，没有可读正文，只能基于标题和热度评论）\n"
            f"标题：{row.get('title') or ''}\n摘要：{row.get('excerpt') or ''}")[:600]


async def _payload(client: aiohttp.ClientSession, url: str, referer: str) -> Any:
    headers = {**_JSON_HEADERS, "User-Agent": _UA, "Referer": referer}
    async with client.get(url, headers=headers, allow_redirects=False) as response:
        if response.status != 200:
            raise ValueError(f"HTTP {response.status}")
        return await response.json(content_type=None)


# ---------------------------------------------------------------- 知乎热榜

def _match_zhihu(raw: str) -> str:
    parts = urlsplit(raw.strip())
    if parts.netloc.lower() not in {"www.zhihu.com", "zhihu.com"}:
        return ""
    match = re.fullmatch(r"/question/(\d+)(?:/answer/\d+)?", parts.path)
    return f"https://www.zhihu.com/question/{match.group(1)}" if match else ""


def _parse_zhihu(payload: Any, now: float) -> list[Article]:
    rows = []
    for item in (payload or {}).get("data") or []:
        target = item.get("target") if isinstance(item, dict) else None
        if not isinstance(target, dict):
            continue
        question_id = target.get("id")
        if not question_id:
            match = re.search(r"/questions?/(\d+)", str(target.get("url") or ""))
            question_id = match.group(1) if match else ""
        title = " ".join(str(target.get("title") or "").split())[:160]
        if not question_id or not title:
            continue
        url = f"https://www.zhihu.com/question/{question_id}"
        excerpt = _strip(str(target.get("excerpt") or ""))[:700]
        rows.append(Article("知乎热榜", title, url, now, excerpt))
    if not rows:
        raise ValueError("知乎热榜没有可识别条目")
    return rows


_ZHIHU_MIRROR_ROW = re.compile(
    r'<div><a href="(https://www\.zhihu\.com/question/\d+)"[^>]*>(.*?)</a></div>', re.S)


def _parse_zhihu_tophub(markup: str, now: float) -> list[Article]:
    """解析 tophub 镜像页里的知乎热榜条目（标题 + 问题链接）。"""
    rows = []
    seen: set[str] = set()
    for url, raw_title in _ZHIHU_MIRROR_ROW.findall(markup or ""):
        title = " ".join(html.unescape(re.sub(r"<[^>]+>", " ", raw_title)).split())[:160]
        if not title or url in seen:
            continue
        seen.add(url)
        rows.append(Article("知乎热榜", title, url, now, ""))
    if not rows:
        raise ValueError("知乎热榜镜像没有可识别条目")
    return rows


async def _fetch_zhihu(client: aiohttp.ClientSession, now: float) -> list[Article]:
    """先直连知乎接口；被 unhuman 风控拦下就退回 tophub 镜像。"""
    try:
        payload = await _payload(client, "https://api.zhihu.com/topstory/hot-list?limit=30",
                                 "https://www.zhihu.com/hot")
        return _parse_zhihu(payload, now)
    except (ValueError, TimeoutError, aiohttp.ClientError):
        _LOG.info("知乎热榜直连不可用，改用 tophub 镜像")
    async with client.get(_ZHIHU_TOPHUB,
                          headers={**_JSON_HEADERS, "User-Agent": _UA,
                                   "Referer": "https://tophub.today/"},
                          allow_redirects=False) as response:
        if response.status != 200:
            raise ValueError(f"知乎镜像 HTTP {response.status}")
        markup = await response.text()
    return _parse_zhihu_tophub(markup, now)


# ---------------------------------------------------------------- 抖音热点

def _match_douyin(raw: str) -> str:
    parts = urlsplit(raw.strip())
    if parts.netloc.lower() not in {"www.douyin.com", "douyin.com"}:
        return ""
    match = re.fullmatch(r"/hot/(\d+)", parts.path)
    return f"https://www.douyin.com/hot/{match.group(1)}" if match else ""


def _parse_douyin(payload: Any, now: float) -> list[Article]:
    data = (payload or {}).get("data") or {}
    rows = []
    for item in data.get("word_list") or []:
        if not isinstance(item, dict):
            continue
        word = " ".join(str(item.get("word") or "").split())[:160]
        sentence_id = item.get("sentence_id")
        if not word or not sentence_id:
            continue
        hot = item.get("hot_value")
        excerpt = f"热度 {hot}" if isinstance(hot, int) else ""
        rows.append(Article("抖音热点", word, f"https://www.douyin.com/hot/{sentence_id}", now, excerpt))
    if not rows:
        raise ValueError("抖音热点没有可识别条目")
    return rows


# ---------------------------------------------------------------- 微博热搜

def _match_weibo(raw: str) -> str:
    parts = urlsplit(raw.strip())
    if parts.netloc.lower() != "s.weibo.com" or parts.path != "/weibo":
        return ""
    query = parse_qs(parts.query)
    word = (query.get("q") or [""])[0].strip("#").strip()
    if not word:
        return ""
    return f"https://s.weibo.com/weibo?q=%23{quote(word, safe='')}%23"


def _parse_weibo(payload: Any, now: float) -> list[Article]:
    data = (payload or {}).get("data") or {}
    rows = []
    for item in data.get("realtime") or []:
        if not isinstance(item, dict) or item.get("is_ad"):
            continue
        word = " ".join(str(item.get("word") or "").split())[:160]
        if not word:
            continue
        num = item.get("num")
        excerpt = f"热度 {num}" if isinstance(num, (int, float)) else ""
        url = f"https://s.weibo.com/weibo?q=%23{quote(word, safe='')}%23"
        rows.append(Article("微博热搜", word, url, now, excerpt))
    if not rows:
        raise ValueError("微博热搜没有可识别条目")
    return rows


# ---------------------------------------------------------------- 头条热榜

def _match_toutiao(raw: str) -> str:
    parts = urlsplit(raw.strip())
    if parts.netloc.lower() not in {"www.toutiao.com", "toutiao.com"}:
        return ""
    if not re.fullmatch(r"/(?:trending|article|w)/\d+/?", parts.path):
        return ""
    return urlunsplit(("https", "www.toutiao.com", parts.path, "", ""))


def _parse_toutiao(payload: Any, now: float) -> list[Article]:
    rows = []
    for item in (payload or {}).get("data") or []:
        if not isinstance(item, dict):
            continue
        title = " ".join(str(item.get("Title") or "").split())[:160]
        url = str(item.get("Url") or "")
        if not title:
            continue
        canonical = _match_toutiao(url)
        cluster = item.get("ClusterIdStr")
        if not canonical and cluster:
            canonical = f"https://www.toutiao.com/trending/{cluster}/"
        if not canonical:
            continue
        hot = item.get("HotValue")
        excerpt = f"热度 {hot}" if isinstance(hot, (int, float)) else ""
        rows.append(Article("头条热榜", title, canonical, now, str(excerpt)))
    if not rows:
        raise ValueError("头条热榜没有可识别条目")
    return rows


# ---------------------------------------------------------------- V2EX

def _match_v2ex(raw: str) -> str:
    parts = urlsplit(raw.strip())
    if parts.netloc.lower() not in {"www.v2ex.com", "v2ex.com"}:
        return ""
    match = re.fullmatch(r"/t/(\d+)", parts.path)
    return f"https://www.v2ex.com/t/{match.group(1)}" if match else ""


def _parse_v2ex(payload: Any, now: float) -> list[Article]:
    rows = []
    for item in payload if isinstance(payload, list) else []:
        if not isinstance(item, dict):
            continue
        title = " ".join(str(item.get("title") or "").split())[:160]
        topic_id = item.get("id")
        if not title or not isinstance(topic_id, int):
            continue
        created = item.get("created")
        published = float(created) if isinstance(created, (int, float)) else now
        excerpt = _strip(str(item.get("content_rendered") or ""))[:700]
        name = (item.get("node") or {}).get("name") or ""
        if name:
            excerpt = f"{name} · {excerpt}" if excerpt else str(name)
        rows.append(Article("V2EX", title, f"https://www.v2ex.com/t/{topic_id}", published, excerpt))
    if not rows:
        raise ValueError("V2EX 没有可识别条目")
    return rows


async def _read_v2ex(client: aiohttp.ClientSession, canonical: str, row: dict[str, Any]) -> str:
    topic_id = canonical.rsplit("/", 1)[-1]
    payload = await _payload(client, f"https://www.v2ex.com/api/topics/show.json?id={topic_id}",
                             "https://www.v2ex.com/")
    if isinstance(payload, list) and payload and isinstance(payload[0], dict):
        body = _strip(str(payload[0].get("content_rendered") or ""))
        if body:
            return body[:4000]
    return _note(row, "V2EX 热门")


@dataclass(frozen=True)
class HotSource:
    name: str
    match: Callable[[str], str]
    request: str
    referer: str
    parse: Callable[[Any, float], list[Article]]
    note: str
    read: Callable[[aiohttp.ClientSession, str, dict[str, Any]], Awaitable[str]] | None = None
    fetch: Callable[[aiohttp.ClientSession, float], Awaitable[list[Article]]] | None = None


HOT_SOURCES: dict[str, HotSource] = {
    spec.name: spec
    for spec in (
        HotSource("知乎热榜", _match_zhihu, "", "", _parse_zhihu, "知乎热榜",
                  fetch=_fetch_zhihu),
        HotSource("抖音热点", _match_douyin,
                  "https://www.douyin.com/aweme/v1/web/hot/search/list/"
                  "?device_platform=webapp&aid=6383&channel=channel_pc_web&detail_list=1",
                  "https://www.douyin.com/", _parse_douyin, "抖音热点"),
        HotSource("微博热搜", _match_weibo, "https://weibo.com/ajax/side/hotSearch",
                  "https://weibo.com/", _parse_weibo, "微博热搜"),
        HotSource("头条热榜", _match_toutiao,
                  "https://www.toutiao.com/hot-event/hot-board/?origin=toutiao_pc",
                  "https://www.toutiao.com/", _parse_toutiao, "头条热榜"),
        HotSource("V2EX", _match_v2ex, "https://www.v2ex.com/api/topics/hot.json",
                  "https://www.v2ex.com/", _parse_v2ex, "V2EX 热门", _read_v2ex),
    )
}


def resolve(raw: str) -> tuple[str, str]:
    """识别热门来源链接，返回 (来源名, 规范链接)。"""
    if not isinstance(raw, str) or not raw.strip():
        return "", ""
    for source, spec in HOT_SOURCES.items():
        canonical = spec.match(raw)
        if canonical:
            return source, canonical
    return "", ""


async def fetch(client: aiohttp.ClientSession, source: str, now: float) -> list[Article]:
    spec = HOT_SOURCES[source]
    if spec.fetch is not None:
        return await spec.fetch(client, now)
    payload = await _payload(client, spec.request, spec.referer)
    return spec.parse(payload, now)


async def read(client: aiohttp.ClientSession, source: str, canonical: str, row: dict[str, Any]) -> str:
    spec = HOT_SOURCES[source]
    if spec.read is not None:
        return await spec.read(client, canonical, row)
    return _note(row, spec.note)
