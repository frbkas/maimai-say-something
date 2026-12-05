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
        self.assertEqual(set(self.plugin._state), {"articles", "chats", "settings", "shared", "reads", "stats"})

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
        # _news_report 用的是真实时钟，夹具时间必须落在“昨天 00:00 起”的窗口里。
        recent = time.time() - 60
        rows = [
            article("https://www.ithome.com/1/035/338.htm", recent),
            article("https://www.ithome.com/1/035/339.htm", recent),
            article("https://sspai.com/post/119862", recent, source="少数派", title="派"),
        ]
        self.plugin._state["articles"] = {row["url"]: row for row in rows}
        self.plugin._mark_shared(rows[0]["url"], time.time())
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
        self.assertEqual(model.plugin.config_version, "1.7.4")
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


class CardTests(unittest.TestCase):
    """链接卡片只带展示字段，跳转地址放 qqdocurl/jumpUrl，字段名要和 QQ 卡片一致。"""

    def test_bilibili_uses_miniapp_card(self) -> None:
        card = plugin_module._link_card("B站热门", "标题" * 60, "简介", "https://www.bilibili.com/video/BV1xx411c7mD")
        self.assertEqual(card["app"], "com.tencent.miniapp_01")
        self.assertEqual(card["meta"]["detail_1"]["qqdocurl"], "https://www.bilibili.com/video/BV1xx411c7mD")
        self.assertLessEqual(len(card["meta"]["detail_1"]["title"]), 80)

    def test_other_sources_use_news_card(self) -> None:
        card = plugin_module._link_card("IT之家", "标题", "摘要", "https://www.ithome.com/0/755/125.htm")
        self.assertEqual(card["app"], "com.tencent.structmsg")
        self.assertEqual(card["meta"]["news"]["jumpUrl"], "https://www.ithome.com/0/755/125.htm")
        self.assertEqual(card["meta"]["news"]["tag"], "IT之家")

    def test_empty_title_falls_back(self) -> None:
        card = plugin_module._link_card("知乎热榜", "   ", "", "https://www.zhihu.com/question/1")
        self.assertEqual(card["meta"]["news"]["title"], "资讯")


class SharedScopeTests(StateTestCase):
    """已发链接按会话记账：A 群发过的，不该挡住 B 群。"""

    def test_share_only_blocks_the_same_chat(self) -> None:
        url = "https://www.ithome.com/1/035/338.htm"
        self.plugin._mark_shared(url, self.now, "stream-a")
        self.assertIn(url, self.plugin._shared_recent(self.now, "stream-a"))
        self.assertNotIn(url, self.plugin._shared_recent(self.now, "stream-b"))

    def test_legacy_global_entry_still_blocks_every_chat(self) -> None:
        url = "https://sspai.com/post/1"
        self.plugin._state["shared"][url] = self.now
        self.assertIn(url, self.plugin._shared_recent(self.now, "stream-a"))
        self.assertIn(url, self.plugin._shared_recent(self.now, "stream-b"))

    def test_report_counts_only_this_chat(self) -> None:
        now = time.time()
        rows = [article("https://www.ithome.com/1/035/338.htm", now - 60)]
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
            rows.append(article(f"https://www.ithome.com/1/035/{index:03d}.htm", self.now - index * 60))
        for index in range(6):
            rows.append(article(f"https://sspai.com/post/{index}", self.now - index * 60,
                                source="少数派", title="派"))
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
        self.assertEqual(entry["at"], self.now)
        self.assertEqual(entry["streams"], [])
        self.assertEqual(plugin._state["chats"]["stream-a"]["attempts"], 0)
        self.assertEqual(plugin._state["settings"]["state_version"], plugin_module._STATE_VERSION)
        self.assertIn(("stream-a", "https://sspai.com/post/1"), plugin._recent_reads)
        # 迁移结果要当场落盘，否则下次重载又从旧版本号迁一遍。
        saved = json.loads(self.path.read_text(encoding="utf-8"))
        self.assertEqual(saved["settings"]["state_version"], plugin_module._STATE_VERSION)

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
        import asyncio
        items = [self._item("一"), self._item("二")]
        result = asyncio.run(self.plugin.keep_latest_proactive(items=items, session_id="stream-a"))
        self.assertEqual(result["modified_kwargs"]["session_id"], "stream-a")
        self.assertEqual(len(result["modified_kwargs"]["items"]), 1)


if __name__ == "__main__":
    unittest.main()
