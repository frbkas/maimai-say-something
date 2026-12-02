"""插件状态与配置迁移测试：不联网、不依赖运行中的 MaiBot。"""
from __future__ import annotations

import json
import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

from tests import _support

plugin_module = _support.plugin_module()
ZONE = ZoneInfo("Asia/Shanghai")
HERE = Path(__file__).resolve().parent


def at(year: int, month: int, day: int, hour: int = 12) -> float:
    return datetime(year, month, day, hour, tzinfo=ZONE).timestamp()


def article(url: str, published: float, source: str = "IT之家", title: str = "标题") -> dict:
    return {"source": source, "title": title, "url": url, "published": published, "excerpt": ""}


def with_plugin(chat: dict) -> dict:
    """SDK 要求配置里必须带 [plugin].config_version，测试夹具统一补上。"""
    return {"plugin": {"config_version": "1.4.0"}, "chat": dict(chat)}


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

    def test_mark_and_read_shared_same_day(self) -> None:
        self.plugin._mark_shared("https://www.ithome.com/1/035/338.htm", self.now)
        self.assertEqual(self.plugin._shared_today(self.now), {"https://www.ithome.com/1/035/338.htm"})
        self.assertTrue(self.path.exists())

    def test_previous_day_is_ignored_and_pruned(self) -> None:
        self.plugin._mark_shared("https://www.ithome.com/1/035/338.htm", at(2026, 12, 1, 23))
        self.assertEqual(self.plugin._shared_today(self.now), set())
        self.plugin._mark_shared("https://www.ithome.com/1/035/339.htm", self.now)
        self.assertEqual(list(self.plugin._state["shared"]), ["https://www.ithome.com/1/035/339.htm"])

    def test_state_survives_reload(self) -> None:
        self.plugin._mark_shared("https://www.ithome.com/1/035/338.htm", self.now)
        reloaded = plugin_module.IdleReaderPlugin(state_path=self.path)
        reloaded._read_state()
        self.assertEqual(reloaded._shared_today(self.now), {"https://www.ithome.com/1/035/338.htm"})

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


class ReportTests(StateTestCase):
    def test_empty_report_has_header(self) -> None:
        report = self.plugin._news_report()
        self.assertIn("共 0 条", report)
        self.assertIn("今日已发 0 条", report)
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
        self.assertIn("今日已发 1 条", report)
        self.assertIn("—— IT之家 ——", report)
        self.assertIn("—— 少数派 ——", report)
        self.assertEqual(report.count(" · 已发"), 1)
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
        self.assertEqual(model.plugin.config_version, "1.4.0")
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
