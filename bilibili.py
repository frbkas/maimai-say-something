"""B 站热门与全站榜：公开接口取候选，正文用简介、标签和弹幕拼起来。

不用任何账号 Cookie。弹幕接口返回 raw deflate，解压后是 XML。
"""
from __future__ import annotations

import asyncio
import html
import json
import re
import time
import zlib
from typing import Any
from urllib.parse import urlsplit

import aiohttp

from .feeds import Article, _BODY_LIMIT, read_bounded

HOT = "B站热门"
RANK = "B站全站榜"
SOURCES: tuple[str, ...] = (HOT, RANK)
_BODY_CHARS = 4000
_MAX_ITEMS = 20
_DANMAKU_LIMIT = 60
_COMMENT_LIMIT = 3
_COMMENT_CHARS = 80
_COMMENT_MIN_CHARS = 8
_COMMENT_TIMEOUT = 4.0
_HOSTS = frozenset({"www.bilibili.com", "bilibili.com", "m.bilibili.com"})
_PATH = re.compile(r"/video/(BV[0-9A-Za-z]{10})(?:/.*)?")
_POPULAR = "https://api.bilibili.com/x/web-interface/popular?ps=20&pn=1"
_RANK = "https://api.bilibili.com/x/web-interface/ranking/v2?rid=0&type=all"
_ENDPOINTS = {HOT: _POPULAR, RANK: _RANK}
_VIEW = "https://api.bilibili.com/x/web-interface/view?bvid={bvid}"
_TAGS = "https://api.bilibili.com/x/tag/archive/tags?bvid={bvid}"
_DANMAKU = "https://comment.bilibili.com/{cid}.xml"
_COMMENTS = ("https://api.bilibili.com/x/v2/reply/main"
             "?type=1&oid={aid}&mode=3&next=0&ps=20")
_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                  "(KHTML, like Gecko) Chrome/124.0 Safari/537.36",
    "Referer": "https://www.bilibili.com/",
    "Accept": "application/json, text/plain, */*",
}
_DANMAKU_ITEM = re.compile(r'<d p="[^"]*">(.*?)</d>', re.S)
_NOISE = re.compile(r"[0-9\W_]+")
_COMMENT_EMOTICON = re.compile(r"\[[^\[\]]{1,10}\]")
_COMMENT_TEXT = re.compile(r"[0-9A-Za-z\u4e00-\u9fff]")
_HOME = "https://www.bilibili.com/"
# DummyCookieJar 不保存 Set-Cookie，但 view 接口必须带 buvid3，否则 412；
# 这里自己缓存一次首页拿到的 buvid3，6 小时内复用。
_buvid: tuple[float, str] | None = None


async def _buvid_cookie(client: aiohttp.ClientSession, *, force: bool = False) -> str:
    global _buvid
    if _buvid is not None and not force and time.monotonic() - _buvid[0] < 6 * 3600:
        return _buvid[1]
    try:
        async with client.get(_HOME, headers=_HEADERS, allow_redirects=False) as response:
            names = []
            for raw in response.headers.getall("Set-Cookie", []):
                name = raw.split(";", 1)[0].strip()
                if name and name.split("=", 1)[0] in {"buvid3", "b_nut"}:
                    names.append(name)
    except (aiohttp.ClientError, TimeoutError):
        names = []
    _buvid = (time.monotonic(), "; ".join(names)) if names else None
    return _buvid[1] if _buvid else ""


def _canonical(raw: str) -> str:
    parts = urlsplit(raw.strip())
    if parts.scheme not in {"https", "http"} or parts.netloc.lower() not in _HOSTS:
        return ""
    match = _PATH.fullmatch(parts.path)
    return f"https://www.bilibili.com/video/{match.group(1)}" if match else ""


def resolve(raw: str) -> str:
    """把任意 B 站视频链接规范成 /video/BV… 形式。"""
    return _canonical(raw) if isinstance(raw, str) and raw.strip() else ""


def _excerpt(item: dict[str, Any]) -> str:
    owner = (item.get("owner") or {}).get("name") or ""
    stat = item.get("stat") or {}
    views = stat.get("view")
    parts = [part for part in (owner, item.get("tname") or "",
                               f"{views} 播放" if isinstance(views, int) else "") if part]
    desc = " ".join(str(item.get("desc") or "").split())
    text = "｜".join(parts)
    return (f"{text}｜{desc}" if text and desc else text or desc)[:700]


async def _json(client: aiohttp.ClientSession, url: str) -> Any:
    cookie = await _buvid_cookie(client)
    for attempt in range(2):
        headers = {**_HEADERS, **({"Cookie": cookie} if cookie else {})}
        async with client.get(url, headers=headers, allow_redirects=False) as response:
            if response.status == 412 and attempt == 0:
                cookie = await _buvid_cookie(client, force=True)
                continue
            if response.status != 200:
                raise ValueError(f"HTTP {response.status}")
            raw = await read_bounded(response)
            payload = json.loads(raw.decode("utf-8"))
            break
    else:  # pragma: no cover - 两次都 412
        raise ValueError("B 站接口持续返回 412")
    if not isinstance(payload, dict) or payload.get("code") != 0:
        code = payload.get("code") if isinstance(payload, dict) else "?"
        raise ValueError(f"B 站接口 code={code}")
    return payload.get("data")


async def fetch(client: aiohttp.ClientSession, source: str, now: float) -> list[Article]:
    endpoint = _ENDPOINTS.get(source)
    if endpoint is None:
        raise ValueError(f"未知 B 站来源: {source}")
    data = await _json(client, endpoint)
    if not isinstance(data, dict):
        data = {}
    rows = []
    for item in (data.get("list") or [])[:_MAX_ITEMS]:
        if not isinstance(item, dict):
            continue
        bvid = str(item.get("bvid") or "").strip()
        url = f"https://www.bilibili.com/video/{bvid}" if re.fullmatch(r"BV[0-9A-Za-z]{10}", bvid) else ""
        title = " ".join(str(item.get("title") or "").split())[:160]
        if not url or not title:
            continue
        # 热门榜与全站榜没有稳定时间戳，按榜序递减记录抓取时间，48 小时窗口按首次入队滚动。
        rows.append(Article(source, title, url, now - len(rows) * 0.001, _excerpt(item)))
    if not rows:
        raise ValueError(f"{source}没有可识别条目")
    return rows


async def fetch_hot(client: aiohttp.ClientSession, now: float) -> list[Article]:
    return await fetch(client, HOT, now)


def _strip(markup: str) -> str:
    return " ".join(html.unescape(re.sub(r"<[^>]+>", " ", markup or "")).split())


def _positive_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value > 0


async def _quiet(awaitable: Any, default: Any) -> Any:
    """单个附加接口失败时回退为空，不影响正文其他部分。"""
    try:
        return await awaitable
    except (ValueError, TimeoutError, aiohttp.ClientError):
        return default


async def _tags(client: aiohttp.ClientSession, bvid: str) -> list[str]:
    raw_tags = await _json(client, _TAGS.format(bvid=bvid))
    tag_items = raw_tags if isinstance(raw_tags, list) else (
        raw_tags.get("tags") if isinstance(raw_tags, dict) else []
    )
    return [str(tag.get("tag_name") or "") for tag in (tag_items or [])
            if isinstance(tag, dict) and tag.get("tag_name")]


async def _danmaku(client: aiohttp.ClientSession, cid: Any) -> list[str]:
    if not _positive_int(cid):
        return []
    url = _DANMAKU.format(cid=cid)
    async with client.get(url, headers=_HEADERS, allow_redirects=False) as response:
        if response.status != 200:
            return []
        raw = await read_bounded(response)
    try:
        text = zlib.decompressobj(-15).decompress(raw, _BODY_LIMIT).decode("utf-8", errors="replace")
    except zlib.error:
        text = raw.decode("utf-8", errors="replace")
    picked: list[str] = []
    seen: set[str] = set()
    for match in _DANMAKU_ITEM.findall(text):
        line = " ".join(html.unescape(match).split())
        if len(line) < 3 or _NOISE.fullmatch(line) or line in seen:
            continue
        seen.add(line)
        picked.append(line)
        if len(picked) >= _DANMAKU_LIMIT:
            break
    return picked


async def _comments(client: aiohttp.ClientSession, aid: Any) -> list[str]:
    if not _positive_int(aid):
        return []
    url = _COMMENTS.format(aid=aid)
    async with asyncio.timeout(_COMMENT_TIMEOUT):
        cookie = await _buvid_cookie(client)
        if not cookie:
            return []
        # 必须带 buvid3 才稳定返回热门评论；不带既慢又常超时。带 Cookie 时接口只给 3 条，
        # 而且顺序不完全是按赞数，所以下面仍要本地按赞重排。
        headers = {**_HEADERS, "Cookie": cookie}
        async with client.get(url, headers=headers, allow_redirects=False) as response:
            if response.status != 200:
                return []
            raw = await read_bounded(response)
    payload = json.loads(raw.decode("utf-8"))
    if not isinstance(payload, dict) or payload.get("code") != 0:
        return []
    data = payload.get("data")
    replies = data.get("replies") if isinstance(data, dict) else None
    if not isinstance(replies, list):
        return []
    candidates: list[tuple[int, str]] = []
    for reply in replies:
        if not isinstance(reply, dict):
            continue
        content = reply.get("content")
        message = " ".join(str(content.get("message") or "").split()) if isinstance(content, dict) else ""
        if not message:
            continue
        effective = "".join(_COMMENT_TEXT.findall(_COMMENT_EMOTICON.sub("", message)))
        if len(effective) < _COMMENT_MIN_CHARS:
            continue
        if len(message) > _COMMENT_CHARS:
            message = message[:_COMMENT_CHARS].rstrip() + "…"
        likes = reply.get("like")
        likes = likes if isinstance(likes, int) and not isinstance(likes, bool) and likes >= 0 else 0
        candidates.append((likes, message))
    candidates.sort(key=lambda item: -item[0])
    picked: list[str] = []
    seen: set[str] = set()
    for _likes, message in candidates:
        if message in seen:
            continue
        seen.add(message)
        picked.append(message)
        if len(picked) >= _COMMENT_LIMIT:
            break
    return picked


async def read(client: aiohttp.ClientSession, canonical: str, row: dict[str, Any]) -> str:
    bvid = canonical.rsplit("/", 1)[-1]
    try:
        view = await _json(client, _VIEW.format(bvid=bvid))
    except (ValueError, TimeoutError, aiohttp.ClientError):
        view = {}
    if not isinstance(view, dict):
        view = {}
    desc = _strip(str(view.get("desc") or ""))
    tags, danmaku, comments = await asyncio.gather(
        _quiet(_tags(client, bvid), []),
        _quiet(_danmaku(client, view.get("cid")), []),
        _quiet(_comments(client, view.get("aid")), []),
    )
    parts = [desc] if desc else []
    if tags:
        parts.append("标签：" + "、".join(tags[:12]))
    if comments:
        parts.append("热评节选：\n" + "\n".join(comments))
    if danmaku:
        parts.append("弹幕节选：" + "｜".join(danmaku))
    if not parts:
        title = str(row.get("title") or "")
        excerpt = str(row.get("excerpt") or "")
        parts = [f"（B 站这条暂时没读到简介/弹幕，接口可能限流）", f"标题：{title}"]
        if excerpt:
            parts.append(f"简介：{excerpt}")
    return "\n\n".join(parts)[:_BODY_CHARS]
