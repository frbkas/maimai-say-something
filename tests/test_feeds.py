"""feeds.py 的纯函数测试：不联网，全部用内联夹具。"""
from __future__ import annotations

import unittest
from datetime import datetime, timedelta
from email.utils import format_datetime
from zoneinfo import ZoneInfo

from tests import _support

feeds = _support.feeds()
ZONE = ZoneInfo("Asia/Shanghai")


def at(year: int, month: int, day: int, hour: int = 12, minute: int = 0) -> float:
    return datetime(year, month, day, hour, minute, tzinfo=ZONE).timestamp()


def rss(items: str) -> bytes:
    return f"""<?xml version="1.0" encoding="utf-8"?>
<rss version="2.0"><channel><title>t</title>{items}</channel></rss>""".encode()


def item(title: str, link: str, published: float, description: str = "摘要") -> str:
    stamp = format_datetime(datetime.fromtimestamp(published, ZONE))
    return (f"<item><title>{title}</title><link>{link}</link>"
            f"<pubDate>{stamp}</pubDate><description>{description}</description></item>")


class WindowTests(unittest.TestCase):
    def test_window_starts_yesterday_midnight(self) -> None:
        now = at(2026, 12, 2, 15)
        expected = at(2026, 12, 1, 0)
        self.assertAlmostEqual(feeds.window_start(now), expected, places=3)

    def test_window_at_midnight_excludes_whole_previous_day(self) -> None:
        now = at(2026, 12, 2, 0)
        self.assertAlmostEqual(feeds.window_start(now), at(2026, 12, 1, 0), places=3)
        self.assertLess(at(2026, 11, 30, 23, 59), now)
        self.assertLess(at(2026, 11, 30, 23, 59), feeds.window_start(now))


class ArticleUrlTests(unittest.TestCase):
    def test_accepts_known_hosts_and_paths(self) -> None:
        self.assertEqual(feeds.article_url("IT之家", "https://www.ithome.com/1/035/338.htm"),
                         "https://www.ithome.com/1/035/338.htm")
        self.assertEqual(feeds.article_url("IT之家", "http://ithome.com/1/035/338.htm"),
                         "https://www.ithome.com/1/035/338.htm")
        self.assertEqual(feeds.article_url("IT之家", "https://www.ithome.com/1/035/338.htm?from=rss"),
                         "https://www.ithome.com/1/035/338.htm")
        self.assertEqual(feeds.article_url("少数派", "https://sspai.com/post/119862"),
                         "https://sspai.com/post/119862")

    def test_rejects_foreign_hosts_and_paths(self) -> None:
        self.assertEqual(feeds.article_url("IT之家", "https://evil.example/1/035/338.htm"), "")
        self.assertEqual(feeds.article_url("IT之家", "https://www.ithome.com/"), "")
        self.assertEqual(feeds.article_url("少数派", "https://sspai.com/post/abc"), "")
        self.assertEqual(feeds.article_url("少数派", "ftp://sspai.com/post/1"), "")

    def test_resolve_article(self) -> None:
        self.assertEqual(feeds.resolve_article("https://www.ithome.com/1/035/338.htm"),
                         ("IT之家", "https://www.ithome.com/1/035/338.htm"))
        self.assertEqual(feeds.resolve_article("https://sspai.com/post/1"), ("少数派", "https://sspai.com/post/1"))
        self.assertEqual(feeds.resolve_article("   "), ("", ""))
        self.assertEqual(feeds.resolve_article(None), ("", ""))


class ParseFeedTests(unittest.TestCase):
    def setUp(self) -> None:
        self.now = at(2026, 12, 2, 15)

    def test_keeps_only_fresh_items(self) -> None:
        data = rss(
            item("新的", "https://www.ithome.com/1/035/338.htm", at(2026, 12, 2, 9))
            + item("昨天的", "https://www.ithome.com/1/035/339.htm", at(2026, 12, 1, 9))
            + item("更早", "https://www.ithome.com/1/035/340.htm", at(2026, 11, 30, 23))
        )
        rows = feeds.parse_feed("IT之家", data, self.now)
        self.assertEqual(list(rows), ["https://www.ithome.com/1/035/338.htm", "https://www.ithome.com/1/035/339.htm"])

    def test_skips_future_and_malformed_items(self) -> None:
        data = rss(
            item("未来", "https://www.ithome.com/1/035/341.htm", self.now + 3600)
            + "<item><title>无链接</title><pubDate>bad</pubDate></item>"
        )
        self.assertEqual(feeds.parse_feed("IT之家", data, self.now), {})

    def test_rejects_doctype_and_missing_channel(self) -> None:
        with self.assertRaises(ValueError):
            feeds.parse_feed("IT之家", b"<!DOCTYPE rss><rss/>", self.now)
        with self.assertRaises(ValueError):
            feeds.parse_feed("IT之家", b"<rss></rss>", self.now)
        with self.assertRaises(SyntaxError):
            feeds.parse_feed("IT之家", b"<rss><channel>", self.now)

    def test_ad_titles_are_filtered(self) -> None:
        ad = "【广告】领券立减"
        self.assertTrue(feeds._AD_TITLE.search(ad))
        self.assertTrue(feeds._AD_TITLE.search("好价汇总：显示器"))
        self.assertFalse(feeds._AD_TITLE.search("英伟达发布新卡"))


class BodyTests(unittest.TestCase):
    def test_ithome_selector_strips_scripts(self) -> None:
        html = b'<html><body><div class="post_content " id="paragraph"><p>\xe4\xb8\x80</p><script>x</script><p>\xe4\xba\x8c</p></div></body></html>'
        self.assertEqual(feeds.extract_body("IT之家", html), "一\n二")

    def test_sspai_selector(self) -> None:
        html = b'<div class="article__main__content"><p>para one</p><p>para two</p></div>'
        self.assertEqual(feeds.extract_body("少数派", html), "para one\npara two")
        self.assertEqual(feeds.extract_sspai(html), "para one\npara two")

    def test_missing_selector_returns_empty(self) -> None:
        self.assertEqual(feeds.extract_body("IT之家", b"<div>nope</div>"), "")


class QueueTests(unittest.TestCase):
    def setUp(self) -> None:
        self.now = at(2026, 12, 2, 15)
        self.fresh = feeds.Article("IT之家", "新", "https://www.ithome.com/1/035/338.htm", at(2026, 12, 2, 8), "")
        self.old = feeds.Article("IT之家", "旧", "https://www.ithome.com/1/035/300.htm", at(2026, 11, 30, 8), "")

    def test_remember_prunes_stale_rows(self) -> None:
        queue = {self.old.url: feeds.asdict(self.old)}
        feeds.remember(queue, [self.fresh], self.now)
        self.assertEqual(list(queue), [self.fresh.url])

    def test_select_candidates_orders_newest_first(self) -> None:
        queue = {row.url: feeds.asdict(row) for row in (self.old, self.fresh)}
        self.assertEqual([row["url"] for row in feeds.select_candidates(queue, self.now)], [self.fresh.url])


class FeedsConfigTests(unittest.TestCase):
    def test_both_sources_are_https(self) -> None:
        for url in feeds.FEEDS.values():
            self.assertTrue(url.startswith("https://"))

    def test_window_is_not_rolling_48h(self) -> None:
        # 昨天的条目必须保留，前天的必须丢弃：这是「自然两天」而非「滚动 48 小时」。
        now = at(2026, 12, 2, 23, 50)
        self.assertAlmostEqual(feeds.window_start(now), at(2026, 12, 1, 0), places=3)
        self.assertGreater(feeds.window_start(now), at(2026, 11, 30, 23, 59))
        self.assertTrue(at(2026, 12, 2, 23, 50) - feeds.window_start(now) > timedelta(hours=47).total_seconds())


if __name__ == "__main__":
    unittest.main()
