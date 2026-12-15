"""Native settings and the report viewer for 麦叠没话找话."""
from __future__ import annotations

import asyncio
from datetime import datetime
import time
from typing import Any

from maibot_sdk import API

from . import bilibili
from .feeds import FEEDS, ZONE
from .hot import HOT_SOURCES

_PLATFORM_LABELS = {"qq": "QQ", "internal": "内部", "telegram": "TG", "discord": "DC", "wechat": "微信"}
_ALL_SOURCES = (*bilibili.SOURCES, *FEEDS, *HOT_SOURCES)


class ReaderPanelMixin:
    """Populate the native multi-select from the bot's existing conversations."""

    async def _refresh_chat_choices(self) -> None:
        while True:
            options = await self._list_chat_choices()
            if options is not None:
                self._chat_choices = options
            await asyncio.sleep(30)

    def get_webui_config_schema(self, **kwargs: Any) -> dict[str, Any]:
        schema = super().get_webui_config_schema(**kwargs)
        fields = schema["sections"]["chat"]["fields"]
        field = fields["allowed_streams"]
        labels = dict(self._chat_choices)
        for stream_id in self._target_streams():
            labels.setdefault(stream_id, f"已选会话 · {stream_id}")
        field.update(type="array", ui_type="select", multiple=True, choices=list(labels))
        field["i18n"] = {"zh-CN": {f"choice:{key}": label for key, label in labels.items()}}
        if not self._chat_choices:
            field["hint"] = "暂未读取到已有会话，请稍后重新打开设置。"
        # 资讯来源多选：全部 4 个免登录直达来源（B站热门、B站全站榜、爱范儿、IT之家），取消勾选即停抓这一路。
        feeds = schema["sections"]["feeds"]["fields"]
        feeds["sources"].update(type="array", ui_type="select", multiple=True, choices=list(_ALL_SOURCES))
        # 面板打开时把「下一次主动发言」写进开关的说明里，省得再翻日志。
        stamp = datetime.now(ZONE).strftime("%H:%M")
        fields["enabled"]["hint"] = f"{self.next_run_text(time.time())}\n（{stamp} 算的，重开设置会刷新）"
        return schema

    async def _list_chat_choices(self) -> dict[str, str] | None:
        try:
            streams = await self.ctx.chat.get_all_streams(platform="all_platforms")
        except Exception:
            self.ctx.logger.exception("读取已有会话失败")
            return None
        if not isinstance(streams, list):
            self.ctx.logger.warning("SDK 未返回已有会话列表")
            return None

        rows: list[tuple[str, str, str, str]] = []
        for stream in streams:
            if not isinstance(stream, dict):
                continue
            stream_id = stream.get("stream_id")
            if not isinstance(stream_id, str) or not stream_id:
                continue
            is_group = stream.get("is_group_session") is True
            kind = "群聊" if is_group else "私聊"
            if is_group:
                name = stream.get("group_name")
                identity = stream.get("group_id")
            else:
                name = stream.get("user_cardname") or stream.get("user_nickname")
                identity = stream.get("user_id")
            name = str(name or "").strip()
            identity = str(identity or "").strip()
            platform = str(stream.get("platform") or "").strip().lower()
            display = name or (identity[-6:] if identity else stream_id[-6:])
            rows.append((stream_id, platform, display, kind))

        platforms = {platform for _, platform, _, _ in rows if platform}
        labels: dict[str, str] = {}
        for stream_id, platform, display, kind in rows:
            prefix = f"{_PLATFORM_LABELS.get(platform, platform.upper())} · " if platform and len(platforms) > 1 else ""
            labels[stream_id] = f"{prefix}{display}（{kind}）"
        return dict(sorted(labels.items(), key=lambda item: item[1].casefold()))

    @API("reader_news_report", description="查看全部已获取资讯")
    async def panel_news_report(self) -> dict[str, str]:
        return {"text": self._news_report()}

    @API("reader_schedule", description="查看下一次主动发言时间")
    async def panel_schedule(self) -> dict[str, str]:
        return {"text": self.next_run_text(time.time())}

    @API("reader_console", description="查看运行状态、来源抓取与最近分享结果")
    async def panel_console(self) -> dict[str, Any]:
        return self._console_payload(time.time())

    @API("reader_trial", description="立即抓取并真实试跑一轮")
    async def panel_trial(self, stream_id: str = "") -> dict[str, Any]:
        result = await self._panel_trial(stream_id)
        return {**result, "console": self._console_payload(time.time())}

    @API("reader_pause", description="临时暂停主动发言 1 小时")
    async def panel_pause(self) -> dict[str, Any]:
        now = time.time()
        if not self.config.plugin.enabled:
            return {"ok": False, "message": "插件未启用，无需暂停。",
                    "console": self._console_payload(now)}
        until = self._pause_for(now=now)
        return {
            "ok": True,
            "message": f"已暂停主动发言 1 小时，到 {self._moment_text(until, now)} 自动恢复。",
            "console": self._console_payload(now),
        }

    @API("reader_resume", description="恢复被临时暂停的主动发言")
    async def panel_resume(self) -> dict[str, Any]:
        now = time.time()
        was_paused = self._paused_until() > now
        self._resume_now()
        return {
            "ok": True,
            "message": "已恢复主动发言。" if was_paused else "当前没有暂停中的主动发言。",
            "console": self._console_payload(now),
        }
