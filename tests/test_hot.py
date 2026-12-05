"""多来源解析、链接规范化与配额分配：不联网，全部用内联夹具。"""
from __future__ import annotations

import unittest

from tests import _support

plugin = _support.plugin_module()
hot = plugin.hot
bilibili = plugin.bilibili


class ResolveTests(unittest.TestCase):
    def test_resolves_each_hot_source(self) -> None:
        cases = {
            "https://www.zhihu.com/question/123/answer/456": ("知乎热榜", "https://www.zhihu.com/question/123"),
            "https://www.douyin.com/hot/42": ("抖音热点", "https://www.douyin.com/hot/42"),
            "https://s.weibo.com/weibo?q=%23%E6%B5%8B%E8%AF%95%23": ("微博热搜", "https://s.weibo.com/weibo?q=%23%E6%B5%8B%E8%AF%95%23"),
            "https://www.toutiao.com/trending/77/": ("头条热榜", "https://www.toutiao.com/trending/77/"),
            "https://www.toutiao.com/article/88": ("头条热榜", "https://www.toutiao.com/article/88"),
            "https://www.v2ex.com/t/99": ("V2EX", "https://www.v2ex.com/t/99"),
        }
        for raw, expected in cases.items():
            with self.subTest(raw=raw):
                self.assertEqual(hot.resolve(raw), expected)

    def test_rejects_foreign_or_short_links(self) -> None:
        for raw in ("", "https://evil.example/hot/1", "https://www.douyin.com/", "https://www.zhihu.com/question/x"):
            self.assertEqual(hot.resolve(raw), ("", ""))

    def test_bilibili_resolve(self) -> None:
        self.assertEqual(bilibili.resolve("https://www.bilibili.com/video/BV1xx411c7mD/?p=2"),
                         "https://www.bilibili.com/video/BV1xx411c7mD")
        self.assertEqual(bilibili.resolve("https://www.bilibili.com/video/av123"), "")

    def test_resolve_covers_new_sources(self) -> None:
        self.assertEqual(hot.resolve("https://www.douyin.com/hot/42"),
                         ("抖音热点", "https://www.douyin.com/hot/42"))
        self.assertEqual(bilibili.resolve("https://www.bilibili.com/video/BV1xx411c7mD"),
                         "https://www.bilibili.com/video/BV1xx411c7mD")


class ParseTests(unittest.TestCase):
    now = 1_700_000_000.0

    def test_zhihu(self) -> None:
        rows = hot.HOT_SOURCES["知乎热榜"].parse(
            {"data": [{"target": {"id": 123, "title": " 标题 ", "excerpt": "<b>摘要</b>"}}]}, self.now)
        self.assertEqual((rows[0].source, rows[0].url, rows[0].excerpt), ("知乎热榜", "https://www.zhihu.com/question/123", "摘要"))

    def test_douyin(self) -> None:
        rows = hot.HOT_SOURCES["抖音热点"].parse(
            {"data": {"word_list": [{"word": "热点", "hot_value": 999, "sentence_id": 5}]}}, self.now)
        self.assertEqual((rows[0].title, rows[0].url, rows[0].excerpt), ("热点", "https://www.douyin.com/hot/5", "热度 999"))

    def test_weibo_skips_ads(self) -> None:
        rows = hot.HOT_SOURCES["微博热搜"].parse(
            {"data": {"realtime": [{"word": "热点", "num": 3}, {"word": "广告", "num": 1, "is_ad": True}]}}, self.now)
        self.assertEqual([row.title for row in rows], ["热点"])

    def test_toutiao(self) -> None:
        rows = hot.HOT_SOURCES["头条热榜"].parse(
            {"data": [{"Title": "标题", "Url": "https://www.toutiao.com/trending/7/", "HotValue": 1}]}, self.now)
        self.assertEqual(rows[0].url, "https://www.toutiao.com/trending/7/")

    def test_v2ex_uses_topic_id(self) -> None:
        rows = hot.HOT_SOURCES["V2EX"].parse(
            [{"id": 9, "title": "标题", "created": self.now, "content_rendered": "<p>正文</p>",
              "node": {"name": "tech"}}], self.now)
        self.assertEqual((rows[0].url, rows[0].excerpt), ("https://www.v2ex.com/t/9", "tech · 正文"))

    def test_empty_payload_raises(self) -> None:
        with self.assertRaises(ValueError):
            hot.HOT_SOURCES["知乎热榜"].parse({"data": []}, self.now)


class QuotaTests(unittest.TestCase):
    def rows(self, source: str, count: int, start: float = 1_000.0) -> list[dict]:
        return [{"source": source, "title": f"{source}-{index}", "url": f"u-{source}-{index}",
                 "published": start - index, "excerpt": ""} for index in range(count)]

    def test_every_source_gets_one_before_fill(self) -> None:
        rows = self.rows("IT之家", 5) + self.rows("抖音热点", 5) + self.rows("V2EX", 5)
        picked = plugin._quota_pick(rows, 6, 3, {"IT之家": 2, "V2EX": 2})
        self.assertEqual({row["source"] for row in picked}, {"IT之家", "抖音热点", "V2EX"})
        self.assertEqual(len(picked), 6)

    def test_cap_and_total(self) -> None:
        rows = self.rows("IT之家", 10) + self.rows("抖音热点", 10)
        picked = plugin._quota_pick(rows, 12, 3, {"IT之家": 2})
        counts = {source: sum(1 for row in picked if row["source"] == source) for source in ("IT之家", "抖音热点")}
        self.assertEqual(len(picked), 6)
        self.assertLessEqual(max(counts.values()), 3)

    def test_dedupes_same_title(self) -> None:
        rows = self.rows("微博热搜", 2) + self.rows("头条热榜", 2)
        for index, row in enumerate(rows):
            row["title"] = f"同一个事件{index // 2}"
            row["published"] = 1_000.0 - index
        picked = plugin._quota_pick(rows, 4, 3, {})
        titles = [row["title"] for row in picked]
        self.assertEqual(len(titles), len(set(titles)))

    def test_empty_rows(self) -> None:
        self.assertEqual(plugin._quota_pick([], 12, 3, {}), [])


class TitleFlowTests(unittest.TestCase):
    """编号进上下文、链接留在插件里：这两件事一旦串位，用户就会收到打不开的链接。"""

    def test_article_id_is_stable_and_short(self) -> None:
        first = plugin._article_id("https://www.ithome.com/1/035/001.htm")
        self.assertEqual(first, plugin._article_id("https://www.ithome.com/1/035/001.htm"))
        self.assertEqual(len(first), 8)
        self.assertNotEqual(first, plugin._article_id("https://www.ithome.com/1/035/002.htm"))

    def test_share_text_inlines_unopenable_sources(self) -> None:
        text = plugin._share_text("知乎热榜", "标题", "摘要", "https://www.zhihu.com/question/1", "吐槽")
        self.assertIn("吐槽", text)
        self.assertIn("【知乎热榜】标题", text)
        self.assertNotIn("https://", text)

    def test_share_text_keeps_link_for_openable_sources(self) -> None:
        self.assertEqual(
            plugin._share_text("IT之家", "标题", "", "https://www.ithome.com/1/035/001.htm", "吐槽"),
            "吐槽\nhttps://www.ithome.com/1/035/001.htm")


class SourceTestTextTests(unittest.TestCase):
    def test_keeps_title_and_real_link(self) -> None:
        text = plugin._source_test_text("微博热搜", {"title": "测试标题", "url": "https://s.weibo.com/weibo?q=x"})
        self.assertEqual(text, "【来源测试·微博热搜】测试标题\nhttps://s.weibo.com/weibo?q=x")

    def test_truncates_long_title(self) -> None:
        text = plugin._source_test_text("知乎热榜", {"title": "长" * 200, "url": "https://www.zhihu.com/question/1"})
        title = text.split("\n", 1)[0]
        self.assertLessEqual(len(title), len("【来源测试·知乎热榜】") + 80)

    def test_missing_fields_do_not_crash(self) -> None:
        self.assertEqual(plugin._source_test_text("V2EX", {}), "【来源测试·V2EX】\n")


class ZhihuMirrorTests(unittest.TestCase):
    def test_parses_tophub_rows(self) -> None:
        markup = (
            '<td class="al"><div><a href="https://www.zhihu.com/question/1" target="_blank">'
            '如何看待 &quot;小林制药&quot; 事件？</a></div></td>'
            '<td class="al"><div><a href="https://www.zhihu.com/question/2">第二<b>题</b></a></div></td>'
        )
        rows = hot._parse_zhihu_tophub(markup, 1.0)
        self.assertEqual(
            [(row.title, row.url) for row in rows],
            [('如何看待 "小林制药" 事件？', "https://www.zhihu.com/question/1"),
             ("第二 题", "https://www.zhihu.com/question/2")],
        )

    def test_empty_markup_raises(self) -> None:
        with self.assertRaises(ValueError):
            hot._parse_zhihu_tophub("<html></html>", 1.0)


if __name__ == "__main__":
    unittest.main()
