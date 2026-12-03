"""插件状态与配置迁移测试：不联网、不依赖运行中的 MaiBot。"""
from __future__ import annotations

import json
import tempfile
import time
import unittest
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

from tests import _support

plugin_module = _support.plugin_module()
ZONE = ZoneInfo("Asia/Shanghai")
HERE = Path(__file__).resolve().parent


def at(year: int, month: int, day: int, hour: int = 12, minute: int = 0) -> float:
    return datetime(year, month, day, hour, minute, tzinfo=ZONE).timestamp()


def article(url: str, published: float, source: str = "IT之家", title: str = "标题") -> dict:
    return {"source": source, "title": title, "url": url, "published": published, "excerpt": ""}


def with_plugin(chat: dict) -> dict:
    """SDK 要求配置里必须带 [plugin].config_version，测试夹具统一补上。"""
    return {"plugin": {"config_version": "1.5.2"}, "chat": dict(chat)}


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
        self.assertEqual(set(self.plugin._state), {"articles", "chats", "settings", "shared"})

    def test_mark_and_read_shared(self) -> None:
        self.plugin._mark_shared("https://www.ithome.com/1/035/338.htm", self.now)
        self.assertEqual(self.plugin._shared_recent(self.now), {"https://www.ithome.com/1/035/338.htm"})
        self.assertTrue(self.path.exists())

    def test_share_survives_midnight(self) -> None:
        """昨天 23:30 发过的新闻，今天 00:05 还在抓取窗口里，不能再发一次。"""
        url = "https://www.ithome.com/1/035/338.htm"
        self.plugin._mark_shared(url, at(2026, 12, 2, 23, 30))
        self.assertEqual(self.plugin._shared_recent(at(2026, 12, 3, 0, 5)), {url})
        self.assertIn(url, self.plugin._state["shared"])

    def test_outdated_share_is_pruned(self) -> None:
        old = "https://www.ithome.com/1/035/300.htm"
        fresh = "https://www.ithome.com/1/035/339.htm"
        self.plugin._mark_shared(old, at(2026, 11, 29, 9))
        self.plugin._mark_shared(fresh, self.now)
        self.assertEqual(list(self.plugin._state["shared"]), [fresh])

    def test_legacy_day_string_is_understood(self) -> None:
        url = "https://www.ithome.com/1/035/338.htm"
        self.plugin._state["shared"] = {url: "2026-12-02"}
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


class CommandCooldownTests(StateTestCase):
    def test_first_use_is_immediate(self) -> None:
        self.assertEqual(self.plugin._command_wait("stream-a"), 0.0)

    def test_second_use_within_a_minute_waits(self) -> None:
        self.plugin._command_at["stream-a"] = time.time()
        self.assertGreater(self.plugin._command_wait("stream-a"), 0.0)
        self.assertLessEqual(self.plugin._command_wait("stream-a"), 60.0)

    def test_cooldown_is_per_stream(self) -> None:
        self.plugin._command_at["stream-a"] = time.time()
        self.assertEqual(self.plugin._command_wait("stream-b"), 0.0)


class PendingTaskTests(StateTestCase):
    """队列里已经躺着一个任务时，不要再叠一个上去。"""

    def settings(self):
        return plugin_module.ChatConfig(idle_seconds=7200)

    def test_fresh_task_blocks_the_next_enqueue(self) -> None:
        self.plugin._state["chats"]["stream-a"] = {"pending_at": self.now}
        until = self.plugin._pending_until("stream-a", self.settings())
        self.assertEqual(until, self.now + 14400)

    def test_lease_shrinks_for_short_idle(self) -> None:
        self.assertEqual(plugin_module.IdleReaderPlugin._pending_lease(
            plugin_module.ChatConfig(idle_seconds=600)), 1200.0)

    def test_lease_has_a_three_minute_floor(self) -> None:
        self.assertEqual(plugin_module.IdleReaderPlugin._pending_lease(
            plugin_module.ChatConfig(idle_seconds=72)), 180.0)

    def test_poll_interval_follows_short_idle(self) -> None:
        self.plugin._plugin_config_instance = plugin_module.ReaderConfig.model_validate(
            with_plugin({"allowed_streams": ["stream-a"], "idle_seconds": 72}))
        self.assertEqual(self.plugin._poll_interval(), 72.0)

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
        self.assertGreaterEqual(moment, self.now + 14400)


class EscalationTests(StateTestCase):
    """没人接话时逐级拉长，但带抖动、可关闭、有 24 小时上限。"""

    LADDER = (2.0, 3.0, 5.0, 8.0, 13.0, 24.0)

    def settings(self, **chat):
        base = {"allowed_streams": ["stream-a"], "enabled": True, "idle_seconds": 7200}
        base.update(chat)
        self.plugin._plugin_config_instance = plugin_module.ReaderConfig.model_validate({
            "plugin": {"config_version": "1.5.2", "enabled": True}, "chat": base,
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
            "plugin": {"config_version": "1.5.2", "enabled": True},
            "chat": {"allowed_streams": ["stream-a"], "idle_seconds": 7200, "enabled": True},
        })
        return self.plugin.config.chat

    def test_short_label_is_used(self) -> None:
        self.settings()
        self.plugin._chat_short = {"stream-a": "森（私聊）"}
        text = self.plugin.next_run_text(self.now)
        self.assertIn("森（私聊） →", text)

    def test_overlong_label_is_cut(self) -> None:
        self.settings()
        self.plugin._chat_short = {"stream-a": "很长的会话名字" * 4}
        text = self.plugin.next_run_text(self.now)
        self.assertIn("…", text)

    def test_unknown_stream_falls_back_to_id_tail(self) -> None:
        self.settings()
        self.plugin._chat_short = {}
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
        rows = [
            article("https://www.ithome.com/1/035/338.htm", at(2026, 12, 2, 9)),
            article("https://www.ithome.com/1/035/339.htm", at(2026, 12, 2, 10)),
            article("https://sspai.com/post/119862", at(2026, 12, 2, 11), source="少数派", title="派"),
        ]
        self.plugin._state["articles"] = {row["url"]: row for row in rows}
        self.plugin._mark_shared(rows[0]["url"], self.now)
        report = self.plugin._news_report()
        self.assertIn("共 3 条", report)
        self.assertIn("已发 1 条", report)
        self.assertIn("—— IT之家 ——", report)
        self.assertIn("—— 少数派 ——", report)
        self.assertEqual(report.count("（已发）"), 1)
        # 已发条目仍留在清单里，只是带标记。
        self.assertIn(rows[0]["url"], report)


class ConfigMigrationTests(StateTestCase):
    def test_legacy_single_stream_is_migrated(self) -> None:
        config, changed = self.plugin.normalize_plugin_config(with_plugin({"allowed_stream": "ff19748be47d"}))
        self.assertTrue(changed)
        self.assertEqual(config["chat"]["allowed_streams"], ["ff19748be47d"])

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


class ConfigModelTests(unittest.TestCase):
    def test_defaults_are_release_ready(self) -> None:
        model = plugin_module.ReaderConfig()
        self.assertEqual(model.plugin.config_version, "1.5.2")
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


if __name__ == "__main__":
    unittest.main()
