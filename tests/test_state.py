"""插件状态与配置迁移测试：不联网、不依赖运行中的 MaiBot。"""
from __future__ import annotations

import asyncio
import json
import logging
import re
import tempfile
import time
import unittest
from datetime import datetime
from pathlib import Path
from types import MappingProxyType
from unittest.mock import AsyncMock, patch
from zoneinfo import ZoneInfo

from tests import _support

plugin_module = _support.plugin_module()
ZONE = ZoneInfo("Asia/Shanghai")
HERE = Path(__file__).resolve().parent


def at(year: int, month: int, day: int, hour: int = 12, minute: int = 0) -> float:
    return datetime(year, month, day, hour, minute, tzinfo=ZONE).timestamp()


def article(url: str, published: float, source: str = "爱范儿", title: str = "标题") -> dict:
    return {"source": source, "title": title, "url": url, "published": published, "excerpt": ""}


def with_plugin(chat: dict) -> dict:
    """SDK 要求配置里必须带 [plugin].config_version，测试夹具统一补上。"""
    return {"plugin": {"config_version": "1.6.1"}, "chat": dict(chat)}


class StateTestCase(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(dir=HERE)
        self.path = Path(self._tmp.name) / "state.json"
        self.now = at(2026, 12, 2, 15)
        self.plugin = plugin_module.IdleReaderPlugin(state_path=self.path)

    def tearDown(self) -> None:
        self._tmp.cleanup()


class SharedTests(StateTestCase):
    def test_empty_state_has_all_buckets(self) -> None:
        self.assertEqual(
            set(self.plugin._state),
            {"articles", "chats", "settings", "shared", "reads", "stats", "feeds", "shares"},
        )

    def test_mark_and_read_shared(self) -> None:
        self.plugin._mark_shared("https://www.ithome.com/1/035/338.htm", self.now)
        self.assertEqual(self.plugin._shared_recent(self.now), {"https://www.ithome.com/1/035/338.htm"})
        self.assertTrue(self.path.exists())

    def test_share_survives_midnight(self) -> None:
        """跨零点时仍按照发送时间去重。"""
        url = "https://www.ithome.com/1/035/338.htm"
        self.plugin._mark_shared(url, at(2026, 12, 2, 23, 30))
        self.assertEqual(self.plugin._shared_recent(at(2026, 12, 3, 0, 5)), {url})
        self.assertIn(url, self.plugin._state["shared"])

    def test_outdated_share_is_pruned(self) -> None:
        old = "https://www.ithome.com/1/035/300.htm"
        fresh = "https://www.ithome.com/1/035/339.htm"
        self.plugin._mark_shared(old, at(2026, 11, 20, 9))
        self.plugin._mark_shared(fresh, self.now)
        self.assertEqual(list(self.plugin._state["shared"]), [fresh])

    def test_legacy_day_string_is_understood(self) -> None:
        url = "https://www.ithome.com/1/035/338.htm"
        self.path.write_text(json.dumps({"shared": {url: "2026-12-02"}}), encoding="utf-8")
        self.plugin._read_state()
        self.assertEqual(self.plugin._shared_recent(self.now), {url})

    def test_state_survives_reload(self) -> None:
        self.plugin._mark_shared("https://www.ithome.com/1/035/338.htm", self.now)
        reloaded = plugin_module.IdleReaderPlugin(state_path=self.path)
        reloaded._read_state()
        self.assertEqual(reloaded._shared_recent(self.now), {"https://www.ithome.com/1/035/338.htm"})

    def test_corrupt_state_falls_back_to_empty(self) -> None:
        self.path.write_text("{not json", encoding="utf-8")
        plugin = plugin_module.IdleReaderPlugin(state_path=self.path)
        plugin._read_state()
        self.assertEqual(plugin._state["shared"], {})


class CandidateTests(StateTestCase):
    def test_shared_link_is_excluded(self) -> None:
        fresh = article("https://www.ithome.com/1/035/338.htm", at(2026, 12, 2, 9))
        other = article("https://www.ithome.com/1/035/339.htm", at(2026, 12, 2, 10))
        self.plugin._state["articles"] = {row["url"]: row for row in (fresh, other)}
        self.plugin._mark_shared(fresh["url"], self.now)
        self.assertEqual([row["url"] for row in self.plugin._candidates(self.now)], [other["url"]])

    def test_stale_rows_are_excluded(self) -> None:
        stale = article("https://www.ithome.com/1/035/300.htm", at(2026, 11, 30, 9))
        self.plugin._state["articles"] = {stale["url"]: stale}
        self.assertEqual(self.plugin._candidates(self.now), [])

    def test_shared_across_midnight_stays_excluded(self) -> None:
        """23:30 发过的新闻，第二天 00:05 仍在有效期内，必须继续排除。"""
        row = article("https://www.ithome.com/1/035/338.htm", at(2026, 12, 2, 23))
        self.plugin._state["articles"] = {row["url"]: row}
        self.plugin._mark_shared(row["url"], at(2026, 12, 2, 23, 30))
        self.assertEqual(self.plugin._candidates(at(2026, 12, 3, 0, 5)), [])


class PendingTaskTests(StateTestCase):
    """队列里已经躺着一个任务时，不要再叠一个上去。"""

    def settings(self):
        return plugin_module.ChatConfig(idle_seconds=7200)

    def test_fresh_task_blocks_the_next_enqueue(self) -> None:
        self.plugin._state["chats"]["stream-a"] = {"pending_at": self.now}
        until = self.plugin._pending_until("stream-a", self.settings())
        self.assertEqual(until, self.now + 1800)

    def test_lease_shrinks_for_short_window(self) -> None:
        self.assertEqual(plugin_module.IdleReaderPlugin._pending_lease(
            plugin_module.ChatConfig(idle_seconds=7200), 600.0), 300.0)

    def test_lease_has_a_short_floor(self) -> None:
        self.assertEqual(plugin_module.IdleReaderPlugin._pending_lease(
            plugin_module.ChatConfig(idle_seconds=7200), 72.0), 90.0)

    def test_short_idle_is_lifted_to_the_floor(self) -> None:
        settings = plugin_module.ChatConfig(idle_seconds=72)
        self.assertEqual(settings.idle_seconds, 1800)
        self.assertEqual(settings.idle_hours, 0.5)

    def test_poll_interval_uses_the_floor_for_short_idle(self) -> None:
        self.plugin._plugin_config_instance = plugin_module.ReaderConfig.model_validate(
            with_plugin({"allowed_streams": ["stream-a"], "idle_seconds": 72}))
        self.assertEqual(self.plugin._poll_interval(), 300.0)

    def test_poll_interval_never_exceeds_configured_check(self) -> None:
        self.plugin._plugin_config_instance = plugin_module.ReaderConfig.model_validate(
            with_plugin({"allowed_streams": ["stream-a"], "idle_seconds": 7200}))
        self.assertEqual(self.plugin._poll_interval(), 300.0)

    def test_inbound_after_enqueue_clears_pending(self) -> None:
        self.plugin._state["chats"]["stream-a"] = {"pending_at": self.now}
        self.plugin._last_inbound["stream-a"] = self.now + 5
        self.assertEqual(self.plugin._pending_until("stream-a", self.settings()), 0.0)

    def test_next_run_waits_for_the_lease(self) -> None:
        self.plugin._plugin_config_instance = plugin_module.ReaderConfig.model_validate(
            with_plugin({"allowed_streams": ["stream-a"], "idle_seconds": 7200}))
        self.plugin._state["chats"]["stream-a"] = {
            "last_trigger": self.now - 7200, "attempts": 1, "pending_at": self.now,
        }
        moment = self.plugin.next_run_at("stream-a", self.now)
        self.assertGreaterEqual(moment, self.now + 1800)


class EscalationTests(StateTestCase):
    """没人接话时逐级拉长，但带抖动、可关闭、有 24 小时上限。"""

    LADDER = (2.0, 3.0, 5.0, 8.0, 13.0, 24.0)

    def settings(self, **chat):
        base = {"allowed_streams": ["stream-a"], "enabled": True, "idle_seconds": 7200}
        base.update(chat)
        self.plugin._plugin_config_instance = plugin_module.ReaderConfig.model_validate({
            "plugin": {"config_version": "1.6.1", "enabled": True}, "chat": base,
        })
        return self.plugin.config.chat

    def test_wait_grows_with_each_miss(self) -> None:
        settings = self.settings()
        waits = [self.plugin._required_wait("stream-a", settings, step) / 3600 for step in range(6)]
        for hours, expected in zip(waits, self.LADDER, strict=True):
            self.assertAlmostEqual(hours, expected, delta=expected * 0.15 + 0.01)

    def test_jitter_is_stable_and_bounded(self) -> None:
        settings = self.settings()
        first = self.plugin._required_wait("stream-a", settings, 0)
        self.assertEqual(first, self.plugin._required_wait("stream-a", settings, 0))
        self.assertGreaterEqual(first, 7200 * 0.85)
        self.assertLessEqual(first, 7200 * 1.15)

    def test_jitter_differs_between_sessions(self) -> None:
        settings = self.settings()
        self.assertNotEqual(
            self.plugin._required_wait("stream-a", settings, 0),
            self.plugin._required_wait("stream-b", settings, 0),
        )

    def test_switch_off_keeps_the_base_interval(self) -> None:
        settings = self.settings(escalate=False)
        waits = [self.plugin._required_wait("stream-a", settings, step) for step in range(6)]
        for wait in waits:
            self.assertAlmostEqual(wait / 3600, 2.0, delta=0.31)

    def test_wait_never_exceeds_a_day(self) -> None:
        settings = self.settings()
        self.assertLessEqual(self.plugin._required_wait("stream-a", settings, 40), 86400)


class ScheduleTextTests(StateTestCase):
    """面板上那行「下一次主动发言」要读得懂，不能甩一长串会话 ID。"""

    def settings(self):
        self.plugin._plugin_config_instance = plugin_module.ReaderConfig.model_validate({
            "plugin": {"config_version": "1.6.1", "enabled": True},
            "chat": {"allowed_streams": ["stream-a"], "idle_seconds": 7200, "enabled": True},
        })
        return self.plugin.config.chat

    def test_short_label_is_used(self) -> None:
        self.settings()
        self.plugin._chat_choices = {"stream-a": "某（私聊）"}
        text = self.plugin.next_run_text(self.now)
        self.assertIn("某（私聊） →", text)

    def test_overlong_label_is_cut(self) -> None:
        self.settings()
        self.plugin._chat_choices = {"stream-a": "很长的会话名字" * 4}
        text = self.plugin.next_run_text(self.now)
        self.assertIn("…", text)

    def test_unknown_stream_falls_back_to_id_tail(self) -> None:
        self.settings()
        self.plugin._chat_choices = {}
        text = self.plugin.next_run_text(self.now)
        self.assertIn("会话 ream-a", text)


class ReportTests(StateTestCase):
    def test_empty_report_has_header(self) -> None:
        report = self.plugin._news_report()
        self.assertIn("共 0 条", report)
        self.assertIn("已发 0 条", report)
        self.assertIn("等待抓取", report)

    def test_report_groups_sources_and_marks_shared(self) -> None:
        # _news_report 用的是真实时钟，夹具时间必须落在“昨天 00:00 起”的窗口里。
        recent = time.time() - 60
        rows = [
            article("https://www.ifanr.com/1698533", recent),
            article("https://www.ifanr.com/1698534", recent),
            article("https://www.ithome.com/1/035/338.htm", recent, source="IT之家", title="IT"),
        ]
        self.plugin._state["articles"] = {row["url"]: row for row in rows}
        self.plugin._mark_shared(rows[0]["url"], time.time())
        report = self.plugin._news_report()
        self.assertIn("共 3 条", report)
        self.assertIn("已发 1 条", report)
        self.assertIn("—— 爱范儿 ——", report)
        self.assertIn("—— IT之家 ——", report)
        self.assertEqual(report.count("（已发）"), 1)
        # 已发条目仍留在清单里，只是带标记。
        self.assertIn(rows[0]["url"], report)

    def test_report_counts_only_enabled_sources(self) -> None:
        self.plugin._plugin_config_instance = plugin_module.ReaderConfig.model_validate({
            "plugin": {"config_version": "1.7.6", "enabled": True},
            "feeds": {"sources": ["爱范儿"]},
        })
        recent = time.time() - 60
        rows = [
            article("https://www.ifanr.com/1698533", recent),
            article("https://www.ithome.com/1/035/338.htm", recent, source="IT之家", title="IT快讯"),
        ]
        self.plugin._state["articles"] = {row["url"]: row for row in rows}
        self.plugin._mark_shared(rows[1]["url"], time.time(), "stream-a")
        report = self.plugin._news_report("stream-a")
        self.assertIn("共 1 条 · 已发 0 条", report)
        self.assertNotIn("IT之家", report)


class ConfigMigrationTests(StateTestCase):
    def test_legacy_single_stream_is_migrated(self) -> None:
        config, changed = self.plugin.normalize_plugin_config(with_plugin({"allowed_stream": "stream-a"}))
        self.assertTrue(changed)
        self.assertEqual(config["chat"]["allowed_streams"], ["stream-a"])

    def test_unselected_sentinel_becomes_empty_list(self) -> None:
        config, _ = self.plugin.normalize_plugin_config(with_plugin({"allowed_stream": "__unselected__"}))
        self.assertEqual(config["chat"]["allowed_streams"], [])

    def test_state_stream_is_used_when_config_is_silent(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.path.write_text(json.dumps({"settings": {"stream_id": "abc123"}}), encoding="utf-8")
        plugin = plugin_module.IdleReaderPlugin(state_path=self.path)
        config, _ = plugin.normalize_plugin_config(with_plugin({}))
        self.assertEqual(config["chat"]["allowed_streams"], ["abc123"])

    def test_modern_config_is_untouched(self) -> None:
        original = with_plugin({"allowed_streams": ["a", "b"]})
        config, _ = self.plugin.normalize_plugin_config(original)
        self.assertEqual(config["chat"]["allowed_streams"], ["a", "b"])

    def test_none_config_populates_defaults_and_is_idempotent(self) -> None:
        normalized, changed = self.plugin.normalize_plugin_config(None)
        self.assertTrue(changed)
        again, changed_again = self.plugin.normalize_plugin_config(MappingProxyType(normalized))
        self.assertFalse(changed_again)
        self.assertEqual(again, normalized)

    def test_legacy_default_intents_are_migrated_while_custom_intent_survives(self) -> None:
        old_14 = (
            "这个会话已经安静了一阵。结合关系和最近聊过的事，想开口就自然搭一句，没什么想说就等待。"
            "资讯只在跟当下有关系或你真想聊时选一条，先读正文，确定要分享就先调用 say_something_share 把链接发出去，"
            "然后再用 reply 说一句你自己的吐槽，别重复标题也别再发链接。"
        )
        old_175 = (
            "这个会话已经安静了一阵。想开口就自然搭一句，用你自己的短句，别复述对方或历史里的原话，"
            "也别把候选一条条罗列出来。看到有意思的，先用 say_something_read_article 按编号读正文，"
            "觉得值得就调 say_something_share，把编号和 1～2 句短评（50 字以内，必须自然带出事件或对象名字，"
            "让群友不点链接也能看懂你在吐槽啥，别写新闻摘要）填进 comment 发出去，"
            "插件只会在下面补一行链接；发完后直接调用无参数的 wait 结束本轮，别再调用 reply 或其他发言工具。"
            "上一轮刚聊过同类话题或没什么想说就调用无参数的 wait 静默结束。"
        )
        for old_intent in (old_14, old_175):
            config, changed = self.plugin.normalize_plugin_config(
                with_plugin({"allowed_streams": ["stream-a"], "intent": old_intent}),
            )
            self.assertTrue(changed)
            self.assertEqual(config["chat"]["intent"], plugin_module.DEFAULT_INTENT)

        base, _ = self.plugin.normalize_plugin_config(None)
        base["chat"]["intent"] = "我自定义的一句话"
        custom_cfg, custom_changed = self.plugin.normalize_plugin_config(base)
        self.assertEqual(custom_cfg["chat"]["intent"], "我自定义的一句话")
        self.assertFalse(custom_changed)

    def test_legacy_default_sources_are_migrated_while_custom_sources_survive(self) -> None:
        base, _ = self.plugin.normalize_plugin_config(None)
        for old_sources in (
            ["IT之家", "少数派", "B站热门", "V2EX", "知乎热榜"],
            ["IT之家", "少数派", "爱范儿", "小众软件", "机核", "B站热门", "V2EX"],
            ["B站热门", "B站全站榜", "机核", "爱范儿", "中新网生活"],
        ):
            migrated, changed = self.plugin.normalize_plugin_config({**base, "feeds": {**base["feeds"], "sources": old_sources}})
            self.assertTrue(changed)
            self.assertEqual(migrated["feeds"]["sources"], list(plugin_module.DEFAULT_SOURCES))

        custom = {**base, "feeds": {**base["feeds"], "sources": ["IT之家", "爱范儿"]}}
        kept, kept_changed = self.plugin.normalize_plugin_config(custom)
        self.assertFalse(kept_changed)
        self.assertEqual(kept["feeds"]["sources"], ["IT之家", "爱范儿"])


class ConfigModelTests(unittest.TestCase):
    def test_defaults_are_release_ready(self) -> None:
        model = plugin_module.ReaderConfig()
        self.assertEqual(model.plugin.config_version, "1.7.11")
        self.assertEqual(model.chat.allowed_streams, [])
        self.assertEqual(model.chat.idle_hours, 2.0)
        self.assertEqual(model.chat.idle_seconds, 7200)
        self.assertEqual(model.feeds.poll_seconds, 1800)
        self.assertEqual(model.chat.quiet_start, "01:00")
        self.assertEqual(model.chat.quiet_end, "08:00")

    def test_legacy_idle_seconds_maps_to_hours(self) -> None:
        model = plugin_module.ReaderConfig.model_validate({"chat": {"idle_seconds": 10800}})
        self.assertAlmostEqual(model.chat.idle_hours, 3.0, places=4)

    def test_idle_hours_drives_seconds(self) -> None:
        model = plugin_module.ReaderConfig.model_validate({"chat": {"idle_hours": 0.5}})
        self.assertEqual(model.chat.idle_seconds, 1800)

    def test_quiet_window_wraps_midnight(self) -> None:
        chat = plugin_module.ReaderConfig().chat
        self.assertTrue(plugin_module._quiet(at(2026, 12, 2, 2), chat))
        self.assertFalse(plugin_module._quiet(at(2026, 12, 2, 12), chat))
        chat.quiet_start, chat.quiet_end = "22:00", "06:00"
        self.assertTrue(plugin_module._quiet(at(2026, 12, 2, 23), chat))
        self.assertTrue(plugin_module._quiet(at(2026, 12, 2, 5), chat))
        self.assertFalse(plugin_module._quiet(at(2026, 12, 2, 12), chat))


class SharedScopeTests(StateTestCase):
    """已发链接按会话记账：A 群发过的，不该挡住 B 群。"""

    def test_share_only_blocks_the_same_chat(self) -> None:
        url = "https://www.ithome.com/1/035/338.htm"
        self.plugin._mark_shared(url, self.now, "stream-a")
        self.assertIn(url, self.plugin._shared_recent(self.now, "stream-a"))
        self.assertNotIn(url, self.plugin._shared_recent(self.now, "stream-b"))

    def test_new_share_in_another_chat_does_not_extend_first_chats_window(self) -> None:
        url = "https://www.ithome.com/1/035/338.htm"
        self.plugin._mark_shared(url, self.now, "stream-a")
        self.plugin._mark_shared(url, self.now + 36 * 3600, "stream-b")
        reloaded = plugin_module.IdleReaderPlugin(state_path=self.path)
        reloaded._read_state()
        expires = self.now + plugin_module._SHARED_TTL
        self.assertIn(url, reloaded._shared_recent(expires - 1, "stream-a"))
        self.assertNotIn(url, reloaded._shared_recent(expires, "stream-a"))
        self.assertIn(url, reloaded._shared_recent(expires, "stream-b"))

    def test_legacy_global_entry_still_blocks_every_chat(self) -> None:
        url = "https://sspai.com/post/1"
        self.path.write_text(json.dumps({"shared": {url: self.now}}), encoding="utf-8")
        self.plugin._read_state()
        self.assertIn(url, self.plugin._shared_recent(self.now, "stream-a"))
        self.assertIn(url, self.plugin._shared_recent(self.now, "stream-b"))

    def test_report_counts_only_this_chat(self) -> None:
        now = time.time()
        rows = [article("https://www.ifanr.com/1698533", now - 60)]
        self.plugin._state["articles"] = {row["url"]: row for row in rows}
        self.plugin._mark_shared(rows[0]["url"], now, "stream-a")
        self.assertIn("已发 1 条", self.plugin._news_report("stream-a"))
        self.assertIn("已发 0 条", self.plugin._news_report("stream-b"))


class SettleAttemptsTests(StateTestCase):
    """只有真开口、而且没人接话才升一级；计划器沉默不算失败。"""

    def settle(self, **chat) -> int:
        state = {"last_trigger": self.now - 600, "attempts": 0, "pending_at": self.now - 600}
        state.update(chat)
        self.plugin._state["chats"]["stream-a"] = state
        settings = plugin_module.ChatConfig(idle_seconds=7200)
        return self.plugin._settle_attempts(state, self.latest_human, self.latest_any, self.now, settings)

    def setUp(self) -> None:
        super().setUp()
        self.latest_human = self.now - 3600
        self.latest_any = self.now - 3600

    def test_silent_round_keeps_the_ladder(self) -> None:
        self.assertEqual(self.settle(), 0)

    def test_spoken_round_without_reply_escalates_once(self) -> None:
        self.latest_any = self.now - 300  # 排队之后它发了消息
        self.assertEqual(self.settle(), 1)
        self.assertEqual(self.plugin._state["stats"]["spoken"], 1)

    def test_same_round_is_only_counted_once(self) -> None:
        self.latest_any = self.now - 300
        self.settle()
        chat = self.plugin._state["chats"]["stream-a"]
        self.assertEqual(self.plugin._settle_attempts(chat, self.latest_human, self.latest_any), 1)

    def test_human_reply_resets_the_ladder(self) -> None:
        self.settle(attempts=4)
        self.latest_human = self.now - 60
        self.latest_any = self.now - 60
        self.assertEqual(self.settle(attempts=4), 0)

    def test_silent_round_is_recorded(self) -> None:
        self.latest_any = self.now - 3600  # 排队之后一条消息都没有
        self.settle(last_trigger=self.now - 1800, pending_at=self.now - 1800)
        self.assertEqual(self.plugin._state["stats"]["silent"], 1)
        self.assertEqual(self.plugin._state["chats"]["stream-a"]["pending_at"], 0.0)


class PromptCandidateTests(StateTestCase):
    def setUp(self) -> None:
        super().setUp()
        rows = []
        for index in range(12):
            rows.append(article(f"https://www.ifanr.com/{1698000 + index}", self.now - index * 60))
        for index in range(6):
            rows.append(article(f"https://www.ithome.com/1/035/{index:03d}.htm", self.now - index * 60,
                                source="IT之家", title="IT"))
        self.plugin._state["articles"] = {row["url"]: row for row in rows}

    def test_candidates_are_plain_numbered_titles(self) -> None:
        lines = self.plugin._prompt_candidates(self.now, "stream-a")
        self.assertEqual(len(lines), 18)
        for line in lines:
            self.assertRegex(line, r"^[0-9a-f]{8}｜[^｜]+｜.+$")
            self.assertNotIn("http", line)

    def test_long_title_is_clipped(self) -> None:
        row = article("https://www.ithome.com/1/035/999.htm", self.now, title="长" * 120)
        self.plugin._state["articles"][row["url"]] = row
        lines = self.plugin._prompt_candidates(self.now, "stream-a")
        self.assertTrue(any(line.endswith("…") for line in lines))

    def test_shared_article_is_left_out(self) -> None:
        first = self.plugin._prompt_candidates(self.now, "stream-a")[0]
        code = first.split("｜")[0]
        row = next(row for row in self.plugin._state["articles"].values()
                   if plugin_module._article_id(row["url"]) == code)
        self.plugin._mark_shared(row["url"], self.now, "stream-a")
        again = [line.split("｜")[0] for line in self.plugin._prompt_candidates(self.now, "stream-a")]
        self.assertNotIn(code, again)

    def test_cross_source_same_title_is_deduped_while_same_source_kept(self) -> None:
        rows = [
            article("https://www.ifanr.com/1698701", self.now + 10, source="爱范儿", title="开源模型发布新版本"),
            article("https://www.ithome.com/1/035/701.htm", self.now + 5, source="IT之家", title="开源模型发布新版本"),
            article("https://www.ifanr.com/1698702", self.now + 1, source="爱范儿", title="开源模型发布新版本"),
        ]
        self.plugin._state["articles"] = {row["url"]: row for row in rows}
        codes = [line.split("｜")[0] for line in self.plugin._prompt_candidates(self.now, "stream-a")]
        self.assertIn(plugin_module._article_id(rows[0]["url"]), codes)
        self.assertNotIn(plugin_module._article_id(rows[1]["url"]), codes)
        self.assertIn(plugin_module._article_id(rows[2]["url"]), codes)

    def test_prompt_candidates_round_robin_caps_per_source_and_total_at_80(self) -> None:
        rows: list[dict] = []
        for index in range(100):
            rows.append(article(f"https://www.ifanr.com/{1698000 + index}", self.now - index, source="爱范儿", title=f"爱{index}"))
            rows.append(article(f"https://www.bilibili.com/video/BV1xx411c7{index:02d}", self.now - index, source="B站热门", title=f"B{index}"))
        for index in range(2):
            rows.append(article(f"https://www.ithome.com/1/035/{800 + index:03d}.htm", self.now - 500 - index, source="IT之家", title=f"IT{index}"))
        for index in range(5):
            rows.append(article(f"https://www.bilibili.com/video/BV1yy411c7{index:02d}", self.now - 500 - index, source="B站全站榜", title=f"榜{index}"))
        self.plugin._state["articles"] = {row["url"]: row for row in rows}
        lines = self.plugin._prompt_candidates(self.now, "stream-a")
        counts = {"爱范儿": 0, "B站热门": 0, "IT之家": 0, "B站全站榜": 0}
        for line in lines:
            counts[line.split("｜")[1]] += 1
        self.assertEqual(counts["IT之家"], 2)
        self.assertEqual(counts["B站全站榜"], 5)
        self.assertEqual(counts["爱范儿"], plugin_module._PER_SOURCE_PROMPT_LIMIT)
        self.assertEqual(counts["B站热门"], plugin_module._PER_SOURCE_PROMPT_LIMIT)
        self.assertEqual(len(lines), 47)

        full_rows: list[dict] = []
        for index in range(30):
            full_rows.append(article(f"https://www.ifanr.com/{1699000 + index}", self.now - index, source="爱范儿", title=f"爱满{index}"))
            full_rows.append(article(f"https://www.ithome.com/1/036/{100 + index:03d}.htm", self.now - index, source="IT之家", title=f"IT满{index}"))
            full_rows.append(article(f"https://www.bilibili.com/video/BV1aa411c7{index:02d}", self.now - index, source="B站热门", title=f"热满{index}"))
            full_rows.append(article(f"https://www.bilibili.com/video/BV1bb411c7{index:02d}", self.now - index, source="B站全站榜", title=f"榜满{index}"))
        self.plugin._state["articles"] = {row["url"]: row for row in full_rows}
        full_lines = self.plugin._prompt_candidates(self.now, "stream-a")
        self.assertEqual(len(full_lines), plugin_module._PROMPT_CANDIDATE_LIMIT)
        full_counts = {"爱范儿": 0, "B站热门": 0, "IT之家": 0, "B站全站榜": 0}
        for line in full_lines:
            full_counts[line.split("｜")[1]] += 1
        self.assertEqual(full_counts, {src: 20 for src in full_counts})

    def test_single_source_prompt_candidates_caps_at_20_and_prefers_ranked(self) -> None:
        rows = [
            article("https://www.ithome.com/1/036/001.htm", self.now - 3600, source="IT之家", title="日榜第一") | {"rank": 1},
            article("https://www.ithome.com/1/036/002.htm", self.now - 3500, source="IT之家", title="日榜第二") | {"rank": 2},
        ]
        for index in range(25):
            rows.append(article(f"https://www.ithome.com/1/036/{100 + index:03d}.htm", self.now - index, source="IT之家", title=f"快讯{index}"))
        self.plugin._state["articles"] = {row["url"]: row for row in rows}
        lines = self.plugin._prompt_candidates(self.now, "stream-a", source="IT之家")
        self.assertEqual(len(lines), 20)
        self.assertTrue(lines[0].endswith("｜日榜第一"))
        self.assertTrue(lines[1].endswith("｜日榜第二"))

    def test_read_state_prunes_ithome_ad_titles(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        ad_row = article("https://www.ithome.com/1/037/712.htm", self.now, source="IT之家",
                         title="16+512G 7999 → 3899 元：华为 Pura 80 Pro+ 新低")
        good_row = article("https://www.ithome.com/1/037/596.htm", self.now, source="IT之家",
                           title="因收到合规通知，“B 站空降助手”宣布下架")
        self.path.write_text(json.dumps({
            "articles": {ad_row["url"]: ad_row, good_row["url"]: good_row},
            "settings": {"state_version": plugin_module._STATE_VERSION},
        }, ensure_ascii=False), encoding="utf-8")
        reloaded = plugin_module.IdleReaderPlugin(state_path=self.path)
        reloaded._read_state()
        self.assertNotIn(ad_row["url"], reloaded._state["articles"])
        self.assertIn(good_row["url"], reloaded._state["articles"])


class StateUpgradeTests(StateTestCase):
    """旧版本升级：shared 变成带会话维度的结构，attempts 归零，别一升级就卡在最高阶梯。"""

    def test_legacy_state_is_migrated(self) -> None:
        legacy = {
            "articles": {},
            "chats": {"stream-a": {"last_trigger": self.now - 600, "attempts": 5, "pending_at": self.now}},
            "settings": {"stream_id": "stream-a"},
            "shared": {"https://www.ithome.com/1/035/338.htm": self.now},
            "reads": {"stream-a|https://sspai.com/post/1": self.now},
        }
        self.path.write_text(json.dumps(legacy), encoding="utf-8")
        plugin = plugin_module.IdleReaderPlugin(state_path=self.path)
        plugin._read_state()
        entry = plugin._state["shared"]["https://www.ithome.com/1/035/338.htm"]
        self.assertEqual(entry, {"": self.now})
        self.assertEqual(plugin._state["chats"]["stream-a"]["attempts"], 0)
        self.assertEqual(plugin._state["settings"]["state_version"], plugin_module._STATE_VERSION)
        self.assertIn(("stream-a", "https://sspai.com/post/1"), plugin._recent_reads)
        # 迁移结果要当场落盘，否则下次重载又从旧版本号迁一遍。
        saved = json.loads(self.path.read_text(encoding="utf-8"))
        self.assertEqual(saved["settings"]["state_version"], plugin_module._STATE_VERSION)

    def test_legacy_share_shape_under_current_version_is_normalized(self) -> None:
        """降级回旧版再升回来时，旧代码会把 shared 写回 {at, streams}，版本号却仍是 4。"""
        url = "https://www.ithome.com/1/035/338.htm"
        self.path.write_text(json.dumps({
            "settings": {"state_version": plugin_module._STATE_VERSION},
            "shared": {url: {"at": self.now, "streams": ["stream-a"]}},
        }), encoding="utf-8")
        self.plugin._read_state()
        self.assertEqual(self.plugin._state["shared"][url], {"stream-a": self.now})
        self.assertIn(url, self.plugin._shared_recent(self.now, "stream-a"))
        self.assertNotIn(url, self.plugin._shared_recent(self.now, "stream-b"))
        saved = json.loads(self.path.read_text(encoding="utf-8"))
        self.assertEqual(saved["shared"][url], {"stream-a": self.now})

    def test_unreadable_share_values_are_dropped_without_crashing(self) -> None:
        url = "https://www.ithome.com/1/035/338.htm"
        self.path.write_text(json.dumps({
            "settings": {"state_version": plugin_module._STATE_VERSION},
            "shared": {url: {"stream-a": "oops", "stream-b": None}},
        }), encoding="utf-8")
        self.plugin._read_state()
        self.assertEqual(self.plugin._shared_recent(self.now, "stream-a"), set())
        self.assertEqual(self.plugin._state["shared"][url], {})

    def test_stale_hold_is_dropped_on_upgrade(self) -> None:
        legacy = {
            "settings": {"state_version": 2, "oversize_until": self.now + 7200, "oversize_hits": 2},
            "chats": {"stream-a": {"last_trigger": self.now - 600, "attempts": 3}},
        }
        self.path.write_text(json.dumps(legacy), encoding="utf-8")
        plugin = plugin_module.IdleReaderPlugin(state_path=self.path)
        plugin._read_state()
        self.assertNotIn("oversize_until", plugin._state["settings"])
        self.assertNotIn("oversize_hits", plugin._state["settings"])
        self.assertEqual(plugin._state["chats"]["stream-a"]["attempts"], 3)

    def test_hold_recorded_after_upgrade_survives_reload(self) -> None:
        state = {
            "settings": {"state_version": plugin_module._STATE_VERSION, "oversize_until": self.now + 7200},
            "chats": {},
        }
        self.path.write_text(json.dumps(state), encoding="utf-8")
        plugin = plugin_module.IdleReaderPlugin(state_path=self.path)
        plugin._read_state()
        self.assertEqual(plugin._hold_until(), self.now + 7200)

    def test_removed_sources_are_pruned_on_read_state(self) -> None:
        state = {
            "settings": {"state_version": plugin_module._STATE_VERSION},
            "articles": {
                "https://www.ifanr.com/1698533": article("https://www.ifanr.com/1698533", self.now),
                "https://www.ithome.com/1/035/338.htm": article("https://www.ithome.com/1/035/338.htm", self.now, source="IT之家", title="IT"),
                "https://www.zhihu.com/question/42": article("https://www.zhihu.com/question/42", self.now, source="知乎热榜", title="旧知乎"),
                "https://www.v2ex.com/t/99": article("https://www.v2ex.com/t/99", self.now, source="V2EX", title="旧V2EX"),
                "https://www.gcores.com/articles/223186": article("https://www.gcores.com/articles/223186", self.now, source="机核", title="旧机核"),
                "https://www.solidot.org/story?sid=86091": article("https://www.solidot.org/story?sid=86091", self.now, source="Solidot", title="旧Solidot"),
            },
        }
        self.path.write_text(json.dumps(state), encoding="utf-8")
        plugin = plugin_module.IdleReaderPlugin(state_path=self.path)
        plugin._read_state()
        self.assertIn("https://www.ifanr.com/1698533", plugin._state["articles"])
        self.assertIn("https://www.ithome.com/1/035/338.htm", plugin._state["articles"])
        for removed in (
            "https://www.zhihu.com/question/42",
            "https://www.v2ex.com/t/99",
            "https://www.gcores.com/articles/223186",
            "https://www.solidot.org/story?sid=86091",
        ):
            self.assertNotIn(removed, plugin._state["articles"])
        saved = json.loads(self.path.read_text(encoding="utf-8"))
        self.assertNotIn("https://www.zhihu.com/question/42", saved["articles"])


class ConfigClampTests(StateTestCase):
    """静默窗口过短会把规划器上下文撑爆，归一化阶段必须抬到下限（30 分钟）。"""

    def test_tiny_idle_is_clamped_to_floor_when_normalizing(self) -> None:
        config, changed = self.plugin.normalize_plugin_config(with_plugin({"idle_hours": 0.02}))
        self.assertTrue(changed)
        self.assertEqual(config["chat"]["idle_hours"], 0.5)
        self.assertEqual(config["chat"]["idle_seconds"], 1800)

    def test_legacy_seconds_are_clamped_too(self) -> None:
        config, _ = self.plugin.normalize_plugin_config(with_plugin({"idle_seconds": 72}))
        self.assertGreaterEqual(config["chat"]["idle_seconds"], 1800)

    def test_longer_idle_survives(self) -> None:
        config, _ = self.plugin.normalize_plugin_config(with_plugin({"idle_hours": 6.0}))
        self.assertEqual(config["chat"]["idle_hours"], 6.0)
        self.assertEqual(config["chat"]["idle_seconds"], 21600)


class OversizeGuardTests(StateTestCase):
    """规划器上下文被撑爆时先熔断，别让它继续往下滚。"""

    def setUp(self) -> None:
        super().setUp()
        self.plugin._plugin_config_instance = plugin_module.ReaderConfig.model_validate({
            "plugin": {"config_version": "1.6.1", "enabled": True},
            "chat": {"allowed_streams": ["stream-a"], "enabled": True, "idle_hours": 2.0},
        })

    def test_large_prompt_tokens_open_the_breaker(self) -> None:
        import asyncio
        asyncio.run(self.plugin.guard_oversize(prompt_tokens=2_000_000, session_id="stream-a"))
        self.assertGreater(self.plugin._hold_until(), time.time())

    def test_breaker_backs_off_exponentially(self) -> None:
        import asyncio
        asyncio.run(self.plugin.guard_oversize(prompt_tokens=2_000_000))
        first = self.plugin._hold_until() - time.time()
        asyncio.run(self.plugin.guard_oversize(prompt_tokens=2_000_000))
        second = self.plugin._hold_until() - time.time()
        self.assertGreater(second, first)
        self.assertLessEqual(second, 24 * 3600 + 5)

    def test_normal_prompt_is_ignored(self) -> None:
        import asyncio
        asyncio.run(self.plugin.guard_oversize(prompt_tokens=30_000))
        self.assertEqual(self.plugin._hold_until(), 0.0)

    def test_marker_in_output_also_trips_it(self) -> None:
        import asyncio
        asyncio.run(self.plugin.guard_oversize(
            prompt_tokens=1000,
            output_items=[{"content": "AI provider temporarily unavailable: oversized prompt"}]))
        self.assertGreater(self.plugin._hold_until(), time.time())

    def test_panel_mentions_the_breaker(self) -> None:
        import asyncio
        asyncio.run(self.plugin.guard_oversize(prompt_tokens=2_000_000))
        self.assertIn("暂停到", self.plugin.next_run_text(time.time()))


class PlannerTrimTests(StateTestCase):
    """旧主动任务留在历史里只会被重复发送，请求前必须摘掉，只留最新一条。"""

    def setUp(self) -> None:
        super().setUp()
        self.plugin._plugin_config_instance = plugin_module.ReaderConfig.model_validate({
            "plugin": {"config_version": "1.6.1", "enabled": True},
            "chat": {"allowed_streams": ["stream-a"], "enabled": True, "idle_hours": 2.0},
        })

    @staticmethod
    def _item(text: str, item_type: str = "UserMessageItem", plugin: str = "frbkas.say-something") -> dict:
        if item_type == "UserMessageItem":
            body = f'<plugin_proactive_task id="proactive:{plugin}:1" plugin_id="{plugin}">\n{text}\n</plugin_proactive_task>'
        else:
            body = text
        return {"item_type": item_type, "meta": {"item_id": text}, "parts": [{"text": body}]}

    def test_only_latest_proactive_task_survives(self) -> None:
        import asyncio
        items = [
            self._item("系统提示", "SystemMessageItem"),
            self._item("第一轮候选"),
            self._item("用户说了一句普通的话", "UserMessageItem", plugin="other.plugin"),
            self._item("第二轮候选"),
            self._item("第三轮候选"),
        ]
        result = asyncio.run(self.plugin.keep_latest_proactive(items=items))
        self.assertIsNotNone(result)
        self.assertEqual(result["action"], "continue")
        kept = result["modified_kwargs"]["items"]
        self.assertEqual(len(kept), 3)
        self.assertIn("第三轮候选", kept[-1]["parts"][0]["text"])
        self.assertIn("系统提示", kept[0]["parts"][0]["text"])
        self.assertIn("用户说了一句普通的话", kept[1]["parts"][0]["text"])

    def test_single_task_is_left_alone(self) -> None:
        import asyncio
        items = [self._item("唯一一轮")]
        self.assertIsNone(asyncio.run(self.plugin.keep_latest_proactive(items=items)))

    def test_foreign_plugin_tasks_are_not_touched(self) -> None:
        import asyncio
        items = [
            self._item("别人的任务一", plugin="other.plugin"),
            self._item("别人的任务二", plugin="other.plugin"),
        ]
        self.assertIsNone(asyncio.run(self.plugin.keep_latest_proactive(items=items)))

    def test_disabled_plugin_leaves_items_alone(self) -> None:
        import asyncio
        self.plugin._plugin_config_instance = plugin_module.ReaderConfig.model_validate({
            "plugin": {"config_version": "1.6.1", "enabled": False},
            "chat": {"allowed_streams": ["stream-a"], "enabled": True, "idle_hours": 2.0},
        })
        items = [self._item("一"), self._item("二")]
        self.assertIsNone(asyncio.run(self.plugin.keep_latest_proactive(items=items)))

    def test_other_kwargs_are_echoed_back(self) -> None:
        items = [self._item("一"), self._item("二")]
        result = asyncio.run(self.plugin.keep_latest_proactive(items=items, session_id="stream-a"))
        self.assertEqual(result["modified_kwargs"]["session_id"], "stream-a")
        self.assertEqual(len(result["modified_kwargs"]["items"]), 1)

    def test_proactive_marker_with_long_attributes_still_recognized(self) -> None:
        long_attr = "x" * 240
        items = [
            {
                "item_type": "UserMessageItem",
                "parts": [{"text": f'<plugin_proactive_task extra="{long_attr}" plugin_id="frbkas.say-something">\n一\n</plugin_proactive_task>'}],
            },
            {
                "item_type": "UserMessageItem",
                "parts": [{"text": f'<plugin_proactive_task extra="{long_attr}" plugin_id="frbkas.say-something">\n二\n</plugin_proactive_task>'}],
            },
        ]
        result = asyncio.run(self.plugin.keep_latest_proactive(items=items))
        self.assertIsNotNone(result)
        kept = result["modified_kwargs"]["items"]
        self.assertEqual(len(kept), 1)
        self.assertIn("\n二\n", kept[0]["parts"][0]["text"])


class SharedBodyTrimTests(StateTestCase):
    """已分享文章的正文在回复完成后清成短占位；没分享或还在等 reply 的保留原文。"""

    def setUp(self) -> None:
        super().setUp()
        self.plugin._plugin_config_instance = plugin_module.ReaderConfig.model_validate({
            "plugin": {"config_version": "1.7.11", "enabled": True},
            "chat": {"allowed_streams": ["stream-a"], "enabled": True, "idle_hours": 2.0},
        })
        self.body = "这是一段很长的文章正文。" * 200
        self.code = "f0c72c69"

    @staticmethod
    def _call(call_id: str, name: str, args: dict) -> dict:
        return {
            "item_type": "FunctionCallItem",
            "meta": {"item_id": f"m-{call_id}", "logical_turn_id": "turn-1"},
            "tool_call": {"call_id": call_id, "func_name": name, "args": args},
        }

    @staticmethod
    def _output(call_id: str, name: str, output: str, success: bool = True) -> dict:
        return {
            "item_type": "FunctionCallOutputItem",
            "meta": {"item_id": f"o-{call_id}", "logical_turn_id": "turn-1"},
            "call_id": call_id,
            "tool_name": name,
            "output": output,
            "success": success,
        }

    def _read_output(self, title: str = "测试新闻标题") -> str:
        payload = {"source": "IT之家", "title": title, "body": self.body}
        return plugin_module._ARTICLE_PREFIX + json.dumps(payload, ensure_ascii=False)

    @staticmethod
    def _share_output(success: bool = True) -> str:
        if success:
            return json.dumps({"success": True, "outcome": "sent", "title": "测试新闻标题"}, ensure_ascii=False)
        return json.dumps({"success": False, "error": "没发出去"}, ensure_ascii=False)

    def _sequence(self, reply: bool = True, share_success: bool = True) -> list[dict]:
        items = [
            self._call("c-read", "say_something_read_article", {"item": self.code}),
            self._output("c-read", "say_something_read_article", self._read_output()),
            self._call("c-share", "say_something_share", {"item": self.code}),
            self._output("c-share", "say_something_share", self._share_output(share_success), success=share_success),
        ]
        if reply:
            items.extend([
                self._call("c-reply", "reply", {"chat_anlyze": "刚刚分享了测试新闻"}),
                self._output("c-reply", "reply", '"麦麦"已生成并发送了回复'),
            ])
        return items

    def test_shared_body_is_trimmed_once_reply_finished(self) -> None:
        import asyncio
        items = self._sequence()
        result = asyncio.run(self.plugin.trim_shared_reads(items=items, session_id="stream-a"))
        self.assertIsNotNone(result)
        self.assertEqual(result["action"], "continue")
        kept = result["modified_kwargs"]["items"]
        self.assertEqual(result["modified_kwargs"]["session_id"], "stream-a")
        self.assertEqual(len(kept), len(items))
        trimmed = kept[1]
        self.assertIsNot(trimmed, items[1])
        self.assertEqual(trimmed["meta"], items[1]["meta"])
        self.assertEqual(trimmed["call_id"], "c-read")
        self.assertEqual(trimmed["tool_name"], "say_something_read_article")
        self.assertTrue(trimmed["success"])
        self.assertIn("已读并分享：IT之家《测试新闻标题》", trimmed["output"])
        self.assertNotIn("很长的文章正文", trimmed["output"])
        self.assertLess(len(trimmed["output"]), 150)
        # 其他条目（包括分享输出、reply）原样保留。
        self.assertIs(kept[3], items[3])
        self.assertIs(kept[4], items[4])

    def test_body_kept_while_waiting_for_reply(self) -> None:
        import asyncio
        items = self._sequence(reply=False)
        self.assertIsNone(asyncio.run(self.plugin.trim_shared_reads(items=items)))

    def test_unshared_read_is_never_trimmed(self) -> None:
        import asyncio
        items = [
            self._call("c-read", "say_something_read_article", {"item": self.code}),
            self._output("c-read", "say_something_read_article", self._read_output()),
            self._call("c-reply", "reply", {}),
            self._output("c-reply", "reply", "回复完成"),
        ]
        self.assertIsNone(asyncio.run(self.plugin.trim_shared_reads(items=items)))

    def test_failed_share_does_not_trim_body(self) -> None:
        import asyncio
        items = self._sequence(reply=True, share_success=False)
        self.assertIsNone(asyncio.run(self.plugin.trim_shared_reads(items=items)))

    def test_share_success_can_come_from_output_json(self) -> None:
        import asyncio
        items = self._sequence()
        items[3].pop("success")
        result = asyncio.run(self.plugin.trim_shared_reads(items=items))
        self.assertIsNotNone(result)
        self.assertIn("已读并分享", result["modified_kwargs"]["items"][1]["output"])

    def test_other_article_body_is_kept(self) -> None:
        import asyncio
        other = "a1b2c3d4"
        items = self._sequence()
        items[3:3] = [
            self._call("c-read2", "say_something_read_article", {"item": other}),
            self._output("c-read2", "say_something_read_article", self._read_output("另一篇")),
        ]
        result = asyncio.run(self.plugin.trim_shared_reads(items=items))
        self.assertIsNotNone(result)
        kept = result["modified_kwargs"]["items"]
        self.assertIn("已读并分享", kept[1]["output"])
        self.assertEqual(kept[4]["output"], self._read_output("另一篇"))

    def test_trim_is_idempotent(self) -> None:
        import asyncio
        items = self._sequence()
        first = asyncio.run(self.plugin.trim_shared_reads(items=items))
        self.assertIsNotNone(first)
        second = asyncio.run(self.plugin.trim_shared_reads(items=first["modified_kwargs"]["items"]))
        self.assertIsNone(second)

    def test_disabled_plugin_leaves_items_alone(self) -> None:
        import asyncio
        self.plugin._plugin_config_instance = plugin_module.ReaderConfig.model_validate({
            "plugin": {"config_version": "1.7.11", "enabled": False},
            "chat": {"allowed_streams": ["stream-a"], "enabled": True, "idle_hours": 2.0},
        })
        self.assertIsNone(asyncio.run(self.plugin.trim_shared_reads(items=self._sequence())))


class _FakeCtx:
    def __init__(self) -> None:
        self.logger = logging.getLogger("test.say_something")
        self.send = type("Send", (), {"text": AsyncMock(return_value=True), "custom": AsyncMock(return_value=True)})()
        self.message = type("Message", (), {"get_by_time_in_chat": AsyncMock(return_value=[])})()
        self.maisaka = type(
            "Maisaka",
            (),
            {"proactive": type("Proactive", (), {"trigger": AsyncMock(return_value={"success": True, "queued": True, "task_id": "t1"})})()},
        )()


class QueueTrimTests(StateTestCase):
    def test_trim_queue_preserves_slower_sources_and_drops_removed_sources(self) -> None:
        queue: dict[str, dict] = {
            "https://www.zhihu.com/question/42": article(
                "https://www.zhihu.com/question/42", self.now + 500, source="知乎热榜", title="旧知乎",
            ),
        }
        for idx in range(350):
            url = f"https://www.bilibili.com/video/BV1xx41{idx:05d}"
            queue[url] = article(url, self.now + idx, source="B站热门", title=f"热播{idx}")
        for idx in range(5):
            url = f"https://www.ithome.com/1/035/{idx:03d}.htm"
            queue[url] = article(url, self.now - 1000 + idx, source="IT之家", title=f"新闻{idx}")
        self.plugin._state["articles"] = queue
        self.plugin._trim_queue()
        trimmed = self.plugin._state["articles"]
        self.assertEqual(len(trimmed), plugin_module._QUEUE_LIMIT)
        self.assertNotIn("https://www.zhihu.com/question/42", trimmed)
        ithome = [row for row in trimmed.values() if row["source"] == "IT之家"]
        self.assertEqual(len(ithome), 5)


class ShareToolTests(StateTestCase):
    def setUp(self) -> None:
        super().setUp()
        self.plugin._ctx = _FakeCtx()
        self.plugin._plugin_config_instance = plugin_module.ReaderConfig.model_validate({
            "plugin": {"config_version": "1.7.6", "enabled": True},
            "chat": {"allowed_streams": ["stream-a", "stream-b"], "enabled": True},
        })
        self.url = "https://www.ithome.com/1/035/338.htm"
        self.code = plugin_module._article_id(self.url)
        self.plugin._state["articles"] = {self.url: article(self.url, time.time() - 60, title="测试新闻")}

    def test_share_blocks_duplicate_in_same_stream_and_allows_other_stream(self) -> None:
        self.plugin._recent_reads[("stream-a", self.url)] = time.time()
        self.plugin._recent_reads[("stream-b", self.url)] = time.time()
        first = asyncio.run(self.plugin.share_article(item=self.code, comment="看看", stream_id="stream-a"))
        self.assertTrue(first["success"])
        self.plugin._recent_reads[("stream-a", self.url)] = time.time()
        dup = asyncio.run(self.plugin.share_article(item=self.code, comment="再来", stream_id="stream-a"))
        self.assertFalse(dup["success"])
        self.assertIn("已经在这个会话分享过", dup["error"])
        other = asyncio.run(self.plugin.share_article(item=self.code, comment="B群看看", stream_id="stream-b"))
        self.assertTrue(other["success"])

    def test_share_blocks_link_reappearing_in_rank_after_36_hours(self) -> None:
        url = "https://www.bilibili.com/video/BV1xx411c7mD"
        first_sent = at(2026, 12, 9, 23, 33)
        now = at(2026, 12, 11, 11, 34)
        row = article(url, now - 60, source="B站全站榜")
        old_state = {
            "settings": {"state_version": 3},
            "articles": {url: row},
            "shared": {url: {"at": first_sent, "streams": ["stream-a"]}},
        }
        self.path.write_text(json.dumps(old_state), encoding="utf-8")
        self.plugin._read_state()
        self.plugin._recent_reads[("stream-a", url)] = now
        self.assertEqual(self.plugin._candidates(now, "stream-a"), [])
        self.assertEqual(self.plugin._candidates(now, "stream-b"), [row])
        with patch.object(plugin_module.time, "time", return_value=now):
            result = asyncio.run(self.plugin.share_article(item=plugin_module._article_id(url), stream_id="stream-a"))
        self.assertFalse(result["success"])
        self.assertIn("已经在这个会话分享过", result["error"])
        self.plugin._ctx.send.text.assert_not_called()

    def test_concurrent_shares_send_the_link_once(self) -> None:
        async def exercise() -> None:
            sending = asyncio.Event()
            release = asyncio.Event()

            async def send(*args) -> bool:
                sending.set()
                await release.wait()
                return True

            self.plugin._ctx.send.text.side_effect = send
            self.plugin._recent_reads[("stream-a", self.url)] = time.time()
            first = asyncio.create_task(self.plugin.share_article(item=self.code, stream_id="stream-a"))
            await asyncio.wait_for(sending.wait(), timeout=1)
            try:
                duplicate = await asyncio.wait_for(
                    self.plugin.share_article(item=self.code, stream_id="stream-a"), timeout=1,
                )
                self.assertFalse(duplicate["success"])
            finally:
                release.set()
                self.assertTrue((await first)["success"])
            self.plugin._ctx.send.text.assert_awaited_once_with(self.url, "stream-a")

        asyncio.run(exercise())

    def test_share_consumes_recent_read_and_writes_state_once(self) -> None:
        self.plugin._recent_reads[("stream-a", self.url)] = time.time()
        writes = 0
        original_write = self.plugin._write_state

        def counted_write() -> None:
            nonlocal writes
            writes += 1
            original_write()

        self.plugin._write_state = counted_write
        result = asyncio.run(self.plugin.share_article(item=self.code, stream_id="stream-a"))
        self.assertTrue(result["success"])
        self.assertIn("reply", result["note"])
        self.assertIn("简短表达", result["note"])
        self.assertEqual(writes, 1)
        self.assertNotIn(("stream-a", self.url), self.plugin._recent_reads)

    def test_row_for_item_resolves_non_canonical_url(self) -> None:
        found = self.plugin._row_for_item("http://ithome.com/1/035/338.htm?from=rss")
        self.assertIsNotNone(found)
        self.assertEqual(found[1], self.url)

    def test_share_sends_pure_canonical_link_only(self) -> None:
        ifanr_url = "https://www.ifanr.com/1698533"
        ifanr_code = plugin_module._article_id(ifanr_url)
        row = article(ifanr_url, time.time() - 30, source="爱范儿", title="爱范儿原题")
        row["excerpt"] = "这是一段绝对不该贴进群聊的原文摘要"
        self.plugin._state["articles"][ifanr_url] = row
        self.plugin._recent_reads[("stream-a", ifanr_url)] = time.time()
        result = asyncio.run(self.plugin.share_article(
            item=ifanr_code, comment="不应发送的 Planner 台词", stream_id="stream-a",
        ))
        self.assertTrue(result["success"])
        sent_text = self.plugin._ctx.send.text.call_args.args[0]
        self.assertEqual(sent_text, ifanr_url)
        self.assertNotIn("comment", [p.name for p in self.plugin.share_article.__maibot_tool__["parameters"]]
                         if hasattr(self.plugin.share_article, "__maibot_tool__") else [])


class _PlainHttpClient:
    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return False


class ReadArticleTests(StateTestCase):
    def setUp(self) -> None:
        super().setUp()
        self.plugin._ctx = _FakeCtx()
        self.plugin._plugin_config_instance = plugin_module.ReaderConfig.model_validate({
            "plugin": {"config_version": "1.7.10", "enabled": True},
            "chat": {"allowed_streams": ["stream-a"], "enabled": True},
        })
        self.url = "https://www.ithome.com/1/041/764.htm"
        self.code = plugin_module._article_id(self.url)
        self.plugin._state["articles"] = {
            self.url: article(self.url, time.time() - 60, source="IT之家", title="测试新闻"),
        }

    def _read_with(self, html: bytes, source: str, url: str, grade: str) -> tuple[dict, AsyncMock]:
        self.plugin._state["articles"][url] = article(url, time.time() - 60, source=source, title="测试新闻")
        grade_mock = AsyncMock(return_value=grade)
        with patch.object(plugin_module.IdleReaderPlugin, "_http_client",
                          staticmethod(lambda timeout=10.0: _PlainHttpClient())), \
             patch.object(plugin_module, "fetch", AsyncMock(return_value=html)), \
             patch.object(plugin_module, "ithome_grade", grade_mock):
            result = asyncio.run(
                self.plugin.read_article(item=plugin_module._article_id(url), stream_id="stream-a"),
            )
        return result, grade_mock

    def test_ithome_read_prepends_value_score(self) -> None:
        html = '<div id="paragraph"><p>IT正文</p></div>'.encode()
        result, grade_mock = self._read_with(html, "IT之家", self.url, "文章价值：4.8 分（290 人打分）")
        self.assertNotIn("error", result)
        payload = json.loads(result["content"].split("\n", 1)[1])
        self.assertEqual(payload["body"], "文章价值：4.8 分（290 人打分）\n\nIT正文")
        grade_mock.assert_awaited_once()

    def test_ithome_read_without_grade_keeps_body(self) -> None:
        html = '<div id="paragraph"><p>IT正文</p></div>'.encode()
        result, _ = self._read_with(html, "IT之家", self.url, "")
        self.assertNotIn("error", result)
        payload = json.loads(result["content"].split("\n", 1)[1])
        self.assertEqual(payload["body"], "IT正文")

    def test_ifanr_read_does_not_request_ithome_grade(self) -> None:
        url = "https://www.ifanr.com/1698533"
        html = '<article class="c-article-content"><p>范儿正文</p></article>'.encode()
        result, grade_mock = self._read_with(html, "爱范儿", url, "文章价值：4.8 分")
        self.assertNotIn("error", result)
        payload = json.loads(result["content"].split("\n", 1)[1])
        self.assertEqual(payload["body"], "范儿正文")
        grade_mock.assert_not_awaited()


class CommandTests(StateTestCase):
    def setUp(self) -> None:
        super().setUp()
        self.fake_ctx = _FakeCtx()
        self.plugin._ctx = self.fake_ctx
        self.plugin._plugin_config_instance = plugin_module.ReaderConfig.model_validate({
            "plugin": {"config_version": "1.7.6", "enabled": True},
            "chat": {"allowed_streams": [], "enabled": True},
        })

    def test_trial_without_targets_or_when_locked_replies_status(self) -> None:
        asyncio.run(self.plugin.trial_command(stream_id="stream-a"))
        no_target_reply = self.fake_ctx.send.text.call_args_list[-1].args[0]
        self.assertIn("选择适用会话", no_target_reply)
        self.plugin._plugin_config_instance = plugin_module.ReaderConfig.model_validate({
            "plugin": {"config_version": "1.7.6", "enabled": True},
            "chat": {"allowed_streams": ["stream-a"], "enabled": True},
        })

        async def run_locked() -> None:
            async with self.plugin._trigger_lock:
                await self.plugin.trial_command(stream_id="stream-a")

        asyncio.run(run_locked())
        locked_reply = self.fake_ctx.send.text.call_args_list[-1].args[0]
        self.assertIn("已有一轮资讯任务正在提交", locked_reply)

    def test_sources_command_and_legacy_aliases_send_single_summary(self) -> None:
        self.plugin._plugin_config_instance = plugin_module.ReaderConfig.model_validate({
            "plugin": {"config_version": "1.7.6", "enabled": True},
            "chat": {"allowed_streams": ["stream-a"], "enabled": True},
            "feeds": {"sources": ["IT之家", "爱范儿"]},
        })
        now = time.time() - 60
        self.plugin._state["articles"] = {
            "https://www.ithome.com/1/035/338.htm": article("https://www.ithome.com/1/035/338.htm", now, "IT之家", "IT"),
            "https://www.ifanr.com/1698533": article("https://www.ifanr.com/1698533", now, "爱范儿", "范"),
        }
        pattern = re.compile(self.plugin.sources_command.__maibot_command__["pattern"]
                             if hasattr(self.plugin.sources_command, "__maibot_command__")
                             else r"^/资讯来源(?:测试|预览)?\s*$")
        for text in ("/资讯来源", "/资讯来源测试", "/资讯来源预览"):
            self.assertIsNotNone(pattern.match(text), text)
            self.fake_ctx.send.text = AsyncMock(return_value=True)
            asyncio.run(self.plugin.sources_command(stream_id="stream-a"))
            self.assertEqual(self.fake_ctx.send.text.call_count, 1)
            summary = self.fake_ctx.send.text.call_args.args[0]
            self.assertIn("IT之家", summary)
            self.assertIn("https://www.ithome.com/1/035/338.htm", summary)
            self.assertIn("爱范儿", summary)
            self.assertIn("https://www.ifanr.com/1698533", summary)

    def test_sources_command_allows_immediate_repeat(self) -> None:
        self.plugin._plugin_config_instance = plugin_module.ReaderConfig.model_validate({
            "plugin": {"config_version": "1.7.6", "enabled": True},
            "chat": {"allowed_streams": ["stream-a"], "enabled": True},
        })
        asyncio.run(self.plugin.sources_command(stream_id="stream-a"))
        first = self.fake_ctx.send.text.call_args_list[-1].args[0]
        self.assertIn("B站热门", first)
        self.assertNotIn("秒后再来", first)
        asyncio.run(self.plugin.sources_command(stream_id="stream-a"))
        second = self.fake_ctx.send.text.call_args_list[-1].args[0]
        self.assertIn("B站热门", second)
        self.assertNotIn("秒后再来", second)

    def test_trial_command_accepts_spaceless_and_bracketed_sources(self) -> None:
        pattern = re.compile(r"^/资讯试跑(?:\s*(?P<source>.+?))?\s*$")
        cases = (
            ("/资讯试跑", None, ""),
            ("/资讯试跑 爱范儿", "爱范儿", "爱范儿"),
            ("/资讯试跑爱范儿", "爱范儿", "爱范儿"),
            ("/资讯试跑 [爱范儿]", "[爱范儿]", "爱范儿"),
            ("/资讯试跑 【全站榜】", "【全站榜】", "B站全站榜"),
            ("/资讯试跑 （ithome）", "（ithome）", "IT之家"),
            ("/资讯试跑 [ IT之家 ]", "[ IT之家 ]", "IT之家"),
        )
        for text, expected_group, expected_source in cases:
            matched = pattern.match(text)
            self.assertIsNotNone(matched, text)
            self.assertEqual(matched.group("source"), expected_group, text)
            self.assertEqual(plugin_module._match_source_name(matched.group("source") or ""), expected_source, text)

        self.plugin._plugin_config_instance = plugin_module.ReaderConfig.model_validate({
            "plugin": {"config_version": "1.7.6", "enabled": True},
            "chat": {"allowed_streams": ["stream-a"], "enabled": True},
        })
        now = time.time() - 60
        self.plugin._state["articles"] = {
            "https://www.ifanr.com/1698533": article("https://www.ifanr.com/1698533", now, "爱范儿", "爱范儿热文"),
        }
        self.plugin._sync = AsyncMock(return_value=1)
        asyncio.run(self.plugin.trial_command(stream_id="stream-a", matched_groups={"source": "[ifanr]"}))
        reply = self.fake_ctx.send.text.call_args_list[-1].args[0]
        self.assertIn("已抓到 1 条「爱范儿」候选", reply)

    def test_trial_with_source_filters_candidates_and_replies_status(self) -> None:
        self.plugin._plugin_config_instance = plugin_module.ReaderConfig.model_validate({
            "plugin": {"config_version": "1.7.6", "enabled": True},
            "chat": {"allowed_streams": ["stream-a"], "enabled": True},
        })
        now = time.time() - 60
        self.plugin._state["articles"] = {
            "https://www.ifanr.com/1698533": article("https://www.ifanr.com/1698533", now, "爱范儿", "爱范儿热文"),
            "https://www.ithome.com/1/035/338.htm": article("https://www.ithome.com/1/035/338.htm", now, "IT之家", "IT新闻"),
        }
        self.plugin._sync = AsyncMock(return_value=2)
        asyncio.run(self.plugin.trial_command(stream_id="stream-a", matched_groups={"source": "IT之家"}))
        trigger_call = self.fake_ctx.maisaka.proactive.trigger.call_args
        trigger_intent = trigger_call.args[1]
        self.assertEqual(trigger_call.kwargs["priority"], "normal")
        self.assertIn("IT新闻", trigger_intent)
        self.assertNotIn("爱范儿热文", trigger_intent)
        self.assertIn("不要调用 wait 跳过", trigger_intent)
        self.assertIn("先用它的编号调用 say_something_read_article 读正文", trigger_intent)
        self.assertIn("调用 reply", trigger_intent)
        self.assertNotIn("没什么想说就调用无参数的 wait 静默结束", trigger_intent)
        reply = self.fake_ctx.send.text.call_args_list[-1].args[0]
        self.assertIn("已抓到 1 条「IT之家」候选", reply)

    def test_trial_command_cooldown_blocks_rapid_repeat(self) -> None:
        self.plugin._plugin_config_instance = plugin_module.ReaderConfig.model_validate({
            "plugin": {"config_version": "1.7.6", "enabled": True},
            "chat": {"allowed_streams": ["stream-a"], "enabled": True},
        })
        now = time.time() - 60
        url = "https://www.ithome.com/1/035/338.htm"
        self.plugin._state["articles"] = {url: article(url, now, "IT之家", "IT新闻")}
        self.plugin._sync = AsyncMock(return_value=1)
        asyncio.run(self.plugin.trial_command(stream_id="stream-a"))
        self.assertEqual(self.fake_ctx.maisaka.proactive.trigger.await_count, 1)
        asyncio.run(self.plugin.trial_command(stream_id="stream-a"))
        reply = self.fake_ctx.send.text.call_args_list[-1].args[0]
        self.assertIn("刚提交过一轮试跑", reply)
        self.assertIn("秒后再试", reply)
        self.assertEqual(self.fake_ctx.maisaka.proactive.trigger.await_count, 1)

    def test_trial_appends_custom_intent_only_when_non_default(self) -> None:
        self.plugin._plugin_config_instance = plugin_module.ReaderConfig.model_validate({
            "plugin": {"config_version": "1.7.6", "enabled": True},
            "chat": {"allowed_streams": ["stream-a"], "enabled": True, "intent": "说话加点猫娘语气"},
        })
        now = time.time() - 60
        self.plugin._state["articles"] = {
            "https://www.ithome.com/1/035/338.htm": article("https://www.ithome.com/1/035/338.htm", now, "IT之家", "IT新闻"),
        }
        self.plugin._sync = AsyncMock(return_value=1)
        asyncio.run(self.plugin.trial_command(stream_id="stream-a"))
        trigger_intent = self.fake_ctx.maisaka.proactive.trigger.call_args.args[1]
        self.assertIn("说话加点猫娘语气", trigger_intent)
        self.assertNotIn("没什么想说就调用无参数的 wait 静默结束", trigger_intent)

    def test_trial_unknown_or_disabled_source_replies_error(self) -> None:
        self.plugin._plugin_config_instance = plugin_module.ReaderConfig.model_validate({
            "plugin": {"config_version": "1.7.6", "enabled": True},
            "chat": {"allowed_streams": ["stream-a"], "enabled": True},
            "feeds": {"sources": ["爱范儿"]},
        })
        asyncio.run(self.plugin.trial_command(stream_id="stream-a", matched_groups={"source": "未知站"}))
        unknown_reply = self.fake_ctx.send.text.call_args_list[-1].args[0]
        self.assertIn("不认识来源", unknown_reply)
        asyncio.run(self.plugin.trial_command(stream_id="stream-a", matched_groups={"source": "IT之家"}))
        reply = self.fake_ctx.send.text.call_args_list[-1].args[0]
        self.assertIn("当前未启用", reply)

    def test_format_exc_handles_empty_timeout_message(self) -> None:
        self.assertEqual(plugin_module._format_exc(TimeoutError()), "TimeoutError")
        self.assertEqual(plugin_module._format_exc(ValueError("bad")), "ValueError: bad")


class ConsoleTests(StateTestCase):
    """侧栏控制台：来源失败原因、最近分享结果、试跑与临时暂停。"""

    def setUp(self) -> None:
        super().setUp()
        self.fake_ctx = _FakeCtx()
        self.plugin._ctx = self.fake_ctx
        self.plugin._plugin_config_instance = plugin_module.ReaderConfig.model_validate({
            "plugin": {"config_version": "1.7.6", "enabled": True},
            "chat": {
                "allowed_streams": ["stream-a", "stream-b"],
                "enabled": True,
                "quiet_start": "00:00",
                "quiet_end": "00:00",
            },
            "feeds": {"sources": ["爱范儿", "IT之家"]},
        })
        self.plugin._chat_choices = {"stream-a": "群聊甲", "stream-b": "群聊乙"}

    def share(self, title: str, at: float, followed_at: float = 0.0,
              stream: str = "stream-a", url_suffix: str = "1") -> dict:
        return {
            "source": "爱范儿", "url": f"https://www.ifanr.com/{url_suffix}",
            "title": title, "stream": stream, "at": at, "followed_at": followed_at,
        }

    def test_console_payload_lists_feeds_shares_and_outcomes(self) -> None:
        self.plugin._state["feeds"]["爱范儿"] = {"ok": True, "at": self.now - 60, "error": ""}
        self.plugin._state["feeds"]["IT之家"] = {"ok": False, "at": self.now - 120, "error": "ValueError: HTTP 503"}
        self.plugin._state["shares"] = [
            self.share("旧闻", self.now - 1000, url_suffix="1"),
            self.share("新闻", self.now - 60, self.now - 30, url_suffix="2"),
            self.share("新文", self.now - 10, stream="stream-b", url_suffix="3"),
        ]
        payload = self.plugin._console_payload(self.now)
        self.assertTrue(payload["ok"])
        feeds = {row["source"]: row for row in payload["feeds"]}
        self.assertEqual(feeds["爱范儿"]["state"], "抓取成功")
        self.assertEqual(feeds["IT之家"]["state"], "上次抓取失败")
        self.assertIn("HTTP 503", feeds["IT之家"]["error"])
        self.assertEqual([row["title"] for row in payload["shares"]], ["新文", "新闻", "旧闻"])
        self.assertEqual([row["outcome"] for row in payload["shares"]], ["waiting", "replied", "silent"])
        self.assertEqual(payload["shares"][0]["stream_label"], "群聊乙")
        self.assertEqual(payload["shares"][1]["stream_label"], "群聊甲")
        self.assertEqual([row["label"] for row in payload["streams"]], ["群聊甲", "群聊乙"])
        self.assertFalse(payload["paused"])

    def test_console_limits_recent_shares_to_five_and_history_to_limit(self) -> None:
        for idx in range(8):
            self.plugin._state["shares"].append(self.share(f"T{idx}", self.now - idx, url_suffix=str(idx)))
        payload = self.plugin._console_payload(self.now)
        self.assertEqual([row["title"] for row in payload["shares"]], ["T7", "T6", "T5", "T4", "T3"])

        for idx in range(plugin_module._SHARE_HISTORY_LIMIT + 5):
            self.plugin._record_share(
                "爱范儿", f"https://www.ifanr.com/x{idx}", f"X{idx}", "stream-a", self.now,
            )
        self.assertEqual(len(self.plugin._state["shares"]), plugin_module._SHARE_HISTORY_LIMIT)
        self.assertEqual(self.plugin._state["shares"][-1]["title"], "X34")

    def test_share_article_records_history_and_inbound_marks_follow(self) -> None:
        now = time.time()
        url = "https://www.ifanr.com/1698533"
        code = plugin_module._article_id(url)
        self.plugin._state["articles"] = {url: article(url, now - 60, title="测试分享")}
        self.plugin._recent_reads[("stream-a", url)] = now
        result = asyncio.run(self.plugin.share_article(item=code, stream_id="stream-a"))
        self.assertTrue(result["success"])
        record = self.plugin._state["shares"][-1]
        self.assertEqual(record["url"], url)
        self.assertEqual(record["title"], "测试分享")
        self.assertEqual(record["stream"], "stream-a")
        self.assertEqual(record["followed_at"], 0.0)

        # 另一个会话的人说话不算这条的接话。
        asyncio.run(self.plugin.track_inbound({"session_id": "stream-b"}))
        self.assertEqual(record["followed_at"], 0.0)
        # 目标会话有人说话后记上接话时间，再说话不重复覆盖。
        asyncio.run(self.plugin.track_inbound({"session_id": "stream-a"}))
        followed_at = record["followed_at"]
        self.assertGreater(followed_at, 0.0)
        asyncio.run(self.plugin.track_inbound({"session_id": "stream-a"}))
        self.assertEqual(record["followed_at"], followed_at)

    def test_share_follow_ignores_messages_outside_window(self) -> None:
        old = self.share("超时", self.now - 601)
        self.plugin._state["shares"] = [old]
        self.assertFalse(self.plugin._mark_share_followed("stream-a", self.now))
        self.assertEqual(old["followed_at"], 0.0)

        fresh = self.share("新鲜", self.now - 60)
        self.plugin._state["shares"] = [fresh]
        self.assertTrue(self.plugin._mark_share_followed("stream-a", self.now))
        self.assertEqual(fresh["followed_at"], self.now)
        self.assertFalse(self.plugin._mark_share_followed("stream-a", self.now + 5))

    def test_pause_persists_and_blocks_automatic_rounds(self) -> None:
        self.plugin._pause_for(now=self.now, seconds=3600)
        self.assertEqual(self.plugin._paused_until(), self.now + 3600)
        self.assertEqual(self.plugin.next_run_at("stream-a", self.now + 60), self.now + 3600)
        self.assertIn("已暂停主动发言", self.plugin.next_run_text(self.now))

        reloaded = plugin_module.IdleReaderPlugin(state_path=self.path)
        reloaded._read_state()
        self.assertEqual(reloaded._paused_until(), self.now + 3600)

        self.plugin._check_idle_target = AsyncMock(return_value=True)
        triggered = asyncio.run(self.plugin._check_idle_locked(self.now + 60))
        self.assertFalse(triggered)
        self.plugin._check_idle_target.assert_not_awaited()

    def test_pause_and_resume_commands(self) -> None:
        self.assertIsNotNone(re.match(r"^/资讯暂停\s*$", "/资讯暂停 "))
        self.assertIsNotNone(re.match(r"^/资讯继续\s*$", "/资讯继续 "))

        asyncio.run(self.plugin.pause_command(stream_id="stream-a"))
        reply = self.fake_ctx.send.text.call_args.args[0]
        self.assertIn("已暂停主动发言 1 小时", reply)
        self.assertGreater(self.plugin._paused_until(), time.time())

        self.fake_ctx.send.text = AsyncMock(return_value=True)
        asyncio.run(self.plugin.pause_command(stream_id="stream-zzz"))
        blocked = self.fake_ctx.send.text.call_args.args[0]
        self.assertIn("只在设置选中的会话可用", blocked)

        asyncio.run(self.plugin.resume_command(stream_id="stream-a"))
        self.assertNotIn("paused_until", self.plugin._state["settings"])
        resumed = self.fake_ctx.send.text.call_args.args[0]
        self.assertIn("已恢复主动发言", resumed)

        self.fake_ctx.send.text = AsyncMock(return_value=True)
        asyncio.run(self.plugin.resume_command(stream_id="stream-a"))
        idle = self.fake_ctx.send.text.call_args.args[0]
        self.assertIn("没有暂停中的主动发言", idle)

    def test_panel_console_pause_and_resume_apis(self) -> None:
        payload = asyncio.run(self.plugin.panel_console())
        self.assertTrue(payload["ok"])
        self.assertFalse(payload["paused"])
        self.assertEqual(len(payload["streams"]), 2)

        paused = asyncio.run(self.plugin.panel_pause())
        self.assertTrue(paused["ok"])
        self.assertIn("已暂停主动发言 1 小时", paused["message"])
        self.assertTrue(paused["console"]["paused"])
        self.assertIn("已暂停主动发言", paused["console"]["schedule"])

        resumed = asyncio.run(self.plugin.panel_resume())
        self.assertTrue(resumed["ok"])
        self.assertIn("已恢复主动发言", resumed["message"])
        self.assertFalse(resumed["console"]["paused"])

        again = asyncio.run(self.plugin.panel_resume())
        self.assertIn("没有暂停中的主动发言", again["message"])

    def test_panel_trial_validates_stream_and_enqueues(self) -> None:
        bad = asyncio.run(self.plugin.panel_trial("stream-other"))
        self.assertFalse(bad["ok"])
        self.assertIn("不在适用会话", bad["message"])

        now = time.time() - 60
        url = "https://www.ifanr.com/1698533"
        self.plugin._state["articles"] = {url: article(url, now, title="面板试跑新闻")}
        self.plugin._sync = AsyncMock(return_value=1)
        result = asyncio.run(self.plugin.panel_trial("stream-a"))
        self.assertTrue(result["ok"])
        self.assertIn("已抓到 1 条候选", result["message"])
        self.assertIn("console", result)
        trigger = self.fake_ctx.maisaka.proactive.trigger.call_args
        self.assertEqual(trigger.args[0], "stream-a")
        self.assertEqual(trigger.kwargs["priority"], "normal")
        self.assertIn("面板试跑新闻", trigger.args[1])
        self.plugin._sync.assert_not_awaited()

    def test_panel_trial_cooldown_blocks_rapid_repeat(self) -> None:
        now = time.time() - 60
        url = "https://www.ifanr.com/1698533"
        self.plugin._state["articles"] = {url: article(url, now, title="面板试跑新闻")}
        self.plugin._sync = AsyncMock(return_value=1)
        first = asyncio.run(self.plugin.panel_trial("stream-a"))
        self.assertTrue(first["ok"])
        second = asyncio.run(self.plugin.panel_trial("stream-a"))
        self.assertFalse(second["ok"])
        self.assertIn("刚提交过一轮试跑", second["message"])
        self.assertIn("秒后再试", second["message"])
        self.assertEqual(self.fake_ctx.maisaka.proactive.trigger.await_count, 1)
        # 冷却结束后允许再次试跑。
        self.plugin._trial_ready_at = 0.0
        third = asyncio.run(self.plugin.panel_trial("stream-a"))
        self.assertTrue(third["ok"])
        self.assertEqual(self.fake_ctx.maisaka.proactive.trigger.await_count, 2)

    def test_panel_trial_refreshes_with_short_timeout_only_when_pool_empty(self) -> None:
        self.plugin._sync = AsyncMock(return_value=0)
        result = asyncio.run(self.plugin.panel_trial("stream-a"))
        self.assertFalse(result["ok"])
        self.assertIn("没有可用的新资讯", result["message"])
        self.fake_ctx.maisaka.proactive.trigger.assert_not_awaited()
        self.plugin._sync.assert_awaited_once_with(timeout=4.0)

    def test_panel_trial_sync_timeout_still_returns_quickly(self) -> None:
        async def timing_out(timeout=None):
            raise TimeoutError

        self.plugin._sync = timing_out
        result = asyncio.run(self.plugin.panel_trial("stream-a"))
        self.assertFalse(result["ok"])
        self.assertIn("没有可用的新资讯", result["message"])
        self.fake_ctx.maisaka.proactive.trigger.assert_not_awaited()

    def test_poll_feeds_records_failure_reason(self) -> None:
        self.plugin._fetch_source = AsyncMock(side_effect=ValueError("HTTP 502"))
        asyncio.run(self.plugin._poll_feeds(None))
        info = self.plugin._state["feeds"]["爱范儿"]
        self.assertIs(info["ok"], False)
        self.assertIn("HTTP 502", info["error"])
        payload = self.plugin._console_payload(self.now)
        it = next(row for row in payload["feeds"] if row["source"] == "爱范儿")
        self.assertEqual(it["state"], "上次抓取失败")
        self.assertIn("HTTP 502", it["error"])


class ScheduleAlignmentTests(StateTestCase):
    def setUp(self) -> None:
        super().setUp()
        self.fake_ctx = _FakeCtx()
        self.plugin._ctx = self.fake_ctx
        self.plugin._plugin_config_instance = plugin_module.ReaderConfig.model_validate({
            "plugin": {"config_version": "1.7.6", "enabled": True},
            "chat": {
                "allowed_streams": ["stream-a"],
                "enabled": True,
                "idle_hours": 2.0,
                "quiet_start": "00:00",
                "quiet_end": "00:00",
            },
        })

    def test_next_run_at_resets_attempts_after_human_inbound(self) -> None:
        last_trigger = self.now - 3600
        inbound = self.now - 600
        self.plugin._state["chats"]["stream-a"] = {
            "last_trigger": last_trigger,
            "attempts": 5,
            "pending_at": 0.0,
        }
        self.plugin._last_inbound["stream-a"] = inbound
        moment = self.plugin.next_run_at("stream-a", self.now)
        self.assertAlmostEqual(moment, inbound + 7200, places=2)

    def test_check_idle_target_persists_settle_changes_on_early_return(self) -> None:
        last_trigger = self.now - 300
        human_reply = self.now - 60
        self.plugin._state["chats"]["stream-a"] = {
            "last_trigger": last_trigger,
            "attempts": 4,
            "pending_at": last_trigger,
        }
        self.fake_ctx.message.get_by_time_in_chat = AsyncMock(
            return_value=[{"timestamp": human_reply}],
        )
        triggered = asyncio.run(
            self.plugin._check_idle_target("stream-a", self.now, self.plugin.config.chat),
        )
        self.assertFalse(triggered)
        saved = json.loads(self.path.read_text(encoding="utf-8"))
        self.assertEqual(saved["chats"]["stream-a"]["attempts"], 0)
        self.assertEqual(saved["chats"]["stream-a"]["pending_at"], 0.0)


if __name__ == "__main__":
    unittest.main()
