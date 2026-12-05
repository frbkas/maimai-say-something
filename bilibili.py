"""B 站热门：公开 popular 接口取候选，正文用简介、标签和弹幕拼起来。

不用任何账号 Cookie。弹幕接口返回 raw deflate，解压后是 XML。
"""
from __future__ import annotations

import html
import re
import time
import zlib
from typing import Any
from urllib.parse import urlsplit

import aiohttp

from .feeds import Article, fetch

HOT = "B站热门"
_BODY_CHARS = 4000
_HOSTS = frozenset({"www.bilibili.com", "bilibili.com", "m.bilibili.com"})
_PATH = re.compile(r"/video/(BV[0-9A-Za-z]{10})(?:/.*)?")
_POPULAR = "https://api.bilibili.com/x/web-interface/popular?ps=20&pn=1"
_VIEW = "https://api.bilibili.com/x/web-interface/view?bvid={bvid}"
_TAGS = "https://api.bilibili.com/x/tag/archive/tags?bvid={bvid}"
_DANMAKU = "https://comment.bilibili.com/{cid}.xml"
_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                  "(KHTML, like Gecko) Chrome/124.0 Safari/537.36",
    "Referer": "https://www.bilibili.com/",
    "Accept": "application/json, text/plain, */*",
}
_DANMAKU_ITEM = re.compile(r'<d p="[^"]*">(.*?)</d>', re.S)
_HOME = "https://www.bilibili.com/"
# DummyCookieJar 不保存 Set-Cookie，但 view 接口必须带 buvid3，否则 412；
# 这里自己缓存一次首页拿到的 buvid3，6 小时内复用。
_buvid: tuple[float, str] | None = None


async def _buvid_cookie(client: aiohttp.ClientSession, *, force: bool = False) -> str:
    global _buvid
    if _buvid is not None and not force and time.monotonic() - _buvid[0] < 6 * 3600:
        return _buvid[1]
    try:
        async with client.get(_HOME, headers=_HEADERS) as response:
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


async def _json(client: aiohttp.ClientSession, url: str) -> dict[str, Any]:
    cookie = await _buvid_cookie(client)
    for attempt in range(2):
        headers = {**_HEADERS, **({"Cookie": cookie} if cookie else {})}
        async with client.get(url, headers=headers, allow_redirects=False) as response:
            if response.status == 412 and attempt == 0:
                cookie = await _buvid_cookie(client, force=True)
                continue
            if response.status != 200:
                raise ValueError(f"HTTP {response.status}")
            payload = await response.json(content_type=None)
            break
    else:  # pragma: no cover - 两次都 412
        raise ValueError("B 站接口持续返回 412")
    if not isinstance(payload, dict) or payload.get("code") != 0:
        code = payload.get("code") if isinstance(payload, dict) else "?"
        raise ValueError(f"B 站接口 code={code}")
    data = payload.get("data")
    return data if isinstance(data, dict) else {}


async def fetch_hot(client: aiohttp.ClientSession, now: float) -> list[Article]:
    data = await _json(client, _POPULAR)
    rows = []
    for item in data.get("list") or []:
        if not isinstance(item, dict):
            continue
        bvid = str(item.get("bvid") or "").strip()
        url = f"https://www.bilibili.com/video/{bvid}" if re.fullmatch(r"BV[0-9A-Za-z]{10}", bvid) else ""
        title = " ".join(str(item.get("title") or "").split())[:160]
        if not url or not title:
            continue
        # 热门榜没有稳定时间戳，统一按抓取时间入队，48 小时窗口按抓取时间滚动。
        rows.append(Article(HOT, title, url, now, _excerpt(item)))
    if not rows:
        raise ValueError("B 站热门没有可识别条目")
    return rows


def _strip(markup: str) -> str:
    return " ".join(html.unescape(re.sub(r"<[^>]+>", " ", markup or "")).split())


async def _danmaku(client: aiohttp.ClientSession, cid: int) -> list[str]:
    url = _DANMAKU.format(cid=cid)
    async with client.get(url, headers=_HEADERS, allow_redirects=False) as response:
        if response.status != 200:
            return []
        raw = await response.read()
    try:
        text = zlib.decompress(raw, -15).decode("utf-8", errors="replace")
    except zlib.error:
        text = raw.decode("utf-8", errors="replace")
    lines = [html.unescape(match).strip() for match in _DANMAKU_ITEM.findall(text)]
    return [line for line in lines if line]


async def read(client: aiohttp.ClientSession, canonical: str, row: dict[str, Any]) -> str:
    bvid = canonical.rsplit("/", 1)[-1]
    try:
        view = await _json(client, _VIEW.format(bvid=bvid))
    except (ValueError, TimeoutError, aiohttp.ClientError):
        view = {}
    desc = _strip(str(view.get("desc") or ""))
    cid = view.get("cid")
    tags: list[str] = []
    try:
        payload = await _json(client, _TAGS.format(bvid=bvid))
        tags = [str(tag.get("tag_name") or "") for tag in payload.get("tags") or []
                if isinstance(tag, dict) and tag.get("tag_name")]
    except (ValueError, TimeoutError, aiohttp.ClientError):
        tags = []
    danmaku = await _danmaku(client, cid) if isinstance(cid, int) and cid > 0 else []
    parts = [desc] if desc else []
    if tags:
        parts.append("标签：" + "、".join(tags[:12]))
    if danmaku:
        parts.append("弹幕节选：" + "｜".join(danmaku[:60]))
    if not parts:
        title = str(row.get("title") or "")
        excerpt = str(row.get("excerpt") or "")
        parts = [f"（B 站这条暂时没读到简介/弹幕，接口可能限流）", f"标题：{title}"]
        if excerpt:
            parts.append(f"简介：{excerpt}")
    return "\n\n".join(parts)[:_BODY_CHARS]
