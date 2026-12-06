"""非 RSS 讨论型公开来源预留模块。"""
from __future__ import annotations

import html
import json
import re
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any

import aiohttp

from .feeds import Article, read_bounded

_UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
       "(KHTML, like Gecko) Chrome/124.0 Safari/537.36")
_JSON_HEADERS = {"Accept": "application/json, text/plain, */*"}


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
        raw = await read_bounded(response)
        return json.loads(raw.decode("utf-8"))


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


HOT_SOURCES: dict[str, HotSource] = {}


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
