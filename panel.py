"""Native settings and the report viewer for 麦叠没话找话."""
from __future__ import annotations

import asyncio
import time
from typing import Any

from maibot_sdk import API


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
        # 面板打开时把「下一次主动发言」写进开关的说明里，省得再翻日志。
        fields["enabled"]["hint"] = self.next_run_text(time.time())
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

        labels = {}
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
            platform = str(stream.get("platform") or "").strip()
            parts = [f"{platform.upper()} {kind}".strip(), name or identity or stream_id]
            if name and identity and identity != name:
                parts.append(identity)
            if account_id := stream.get("account_id"):
                parts.append(f"账号 {account_id}")
            if scope := stream.get("scope"):
                parts.append(str(scope))
            labels[stream_id] = " · ".join(parts)
        return dict(sorted(labels.items(), key=lambda item: item[1].casefold()))

    @API("reader_news_report", description="查看全部已获取资讯")
    async def panel_news_report(self) -> dict[str, str]:
        return {"text": self._news_report()}

    @API("reader_schedule", description="查看下一次主动发言时间")
    async def panel_schedule(self) -> dict[str, str]:
        return {"text": self.next_run_text(time.time())}
