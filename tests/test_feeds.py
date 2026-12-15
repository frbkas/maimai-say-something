"""feeds.py 的纯函数测试：不联网，全部用内联夹具。"""
from __future__ import annotations

import asyncio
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
        self.assertEqual(feeds.article_url("爱范儿", "https://www.ifanr.com/1698533?utm_source=rss"),
                         "https://www.ifanr.com/1698533")

    def test_rejects_foreign_hosts_and_paths(self) -> None:
        self.assertEqual(feeds.article_url("IT之家", "https://evil.example/1/035/338.htm"), "")
        self.assertEqual(feeds.article_url("IT之家", "https://www.ithome.com/"), "")
        self.assertEqual(feeds.article_url("爱范儿", "ftp://www.ifanr.com/1698533"), "")
        self.assertEqual(feeds.article_url("爱范儿", "https://www.ifanr.com/"), "")

    def test_resolve_article(self) -> None:
        self.assertEqual(feeds.resolve_article("https://www.ithome.com/1/035/338.htm"),
                         ("IT之家", "https://www.ithome.com/1/035/338.htm"))
        self.assertEqual(feeds.resolve_article("https://www.ifanr.com/1698533?utm_source=rss"),
                         ("爱范儿", "https://www.ifanr.com/1698533"))
        self.assertEqual(feeds.resolve_article("   "), ("", ""))
        self.assertEqual(feeds.resolve_article(None), ("", ""))
        pkg_resolve = _support.plugin_module().resolve_article
        for removed in (
            "https://sspai.com/post/1",
            "https://www.appinn.com/s2arm/",
            "https://www.gcores.com/news/123",
            "https://www.chinanews.com.cn/life/2026/12-06/10743609.shtml",
            "https://www.solidot.org/story?sid=86091",
        ):
            self.assertEqual(pkg_resolve(removed), ("", ""))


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
        ads = (
            "【广告】领券立减",
            "好价汇总：显示器",
            "16+512G 7999 → 3899 元：华为 Pura 80 Pro+ 新低，配一英寸高动态主摄",
            "5499 → 3799 元：苹果 iPad mini 8 国补再降，可叠教育优惠 + 以旧换新",
            "16+512G 8499 → 5399 元补货：华为 Mate80 Pro Max 风驰版",
            "吉利星越 L PLUS 智混 SUV 上市：先享价 14.77 万元起",
            "东风本田 2027 款英仕派上市，现时权益价 12.98 万元起",
            "2027 款岚图泰山 12 月 8 日上市：预售 43.99 万元",
            "179 元起：安钛克 NOVA 120 风扇国行开售，支持 PWM 三段调速",
        )
        for title in ads:
            self.assertTrue(feeds.is_ad_title(title), title)
        legit = (
            "英伟达发布新卡",
            "2026 年国补政策公布",
            "某股股价创历史新低",
            "因收到合规通知，“B 站空降助手”开源浏览器扩展宣布下架",
        )
        for title in legit:
            self.assertFalse(feeds.is_ad_title(title), title)


class ITHomeRankTests(unittest.TestCase):
    def setUp(self) -> None:
        self.now = at(2026, 12, 2, 15)

    def test_parse_ithome_rank_reads_only_daily_tab_and_normalizes(self) -> None:
        html = """
        <ul class="bd order sel" id="d-1">
            <li><a title="日榜第一  新闻" href="https://www.ithome.com/1/037/596.htm?from=rank">ignored</a></li>
            <li><a href="http://ithome.com/1/037/597.htm">  无title属性用文本  </a></li>
            <li><a title="重复链接" href="https://www.ithome.com/1/037/596.htm">dup</a></li>
            <li><a title="外链忽略" href="https://evil.example/1/037/598.htm">evil</a></li>
        </ul>
        <ul class="bd order" id="d-2">
            <li><a title="周榜不要" href="https://www.ithome.com/1/035/390.htm">week</a></li>
        </ul>
        <ul class="bd order" id="d-3">
            <li><a title="月榜不要" href="https://www.ithome.com/1/034/800.htm">month</a></li>
        </ul>
        """.encode()
        self.assertEqual(
            feeds.parse_ithome_rank(html),
            [
                ("日榜第一 新闻", "https://www.ithome.com/1/037/596.htm"),
                ("无title属性用文本", "https://www.ithome.com/1/037/597.htm"),
            ],
        )

    def test_refresh_ithome_merges_rank_first_filters_ads_and_caps_at_20(self) -> None:
        overlap_url = "https://www.ithome.com/1/037/501.htm"
        older_rank_url = "https://www.ithome.com/1/037/100.htm"
        ad_rank_url = "https://www.ithome.com/1/037/999.htm"
        rss_items = [item("RSS 置顶大新闻", overlap_url, at(2026, 12, 2, 14), "RSS摘要")]
        for i in range(25):
            rss_items.append(item(f"普通快讯 {i}", f"https://www.ithome.com/1/037/{600 + i:03d}.htm", at(2026, 12, 2, 14, 59 - i)))
        rss_items.append(item("到手价 99 元：某鼠标", "https://www.ithome.com/1/037/888.htm", at(2026, 12, 2, 14, 59)))
        rss_bytes = rss("".join(rss_items))
        rank_bytes = f"""
        <ul class="bd order sel" id="d-1">
            <li><a title="16+512G 7999 → 3899 元：广告热榜" href="{ad_rank_url}">ad</a></li>
            <li><a title="热榜第一：老热点" href="{older_rank_url}">old</a></li>
            <li><a title="热榜第二：也在RSS" href="{overlap_url}">overlap</a></li>
        </ul>""".encode()

        class _Response:
            def __init__(self, status: int, body: bytes) -> None:
                self.status = status
                self._body = body

            async def __aenter__(self):
                return self

            async def __aexit__(self, *args):
                return False

            @property
            def content(self):
                body = self._body

                class _Stream:
                    async def iter_chunked(self, _size: int):
                        yield body

                return _Stream()

        class _Client:
            def get(self, url: str, allow_redirects: bool = False):
                if url == feeds._ITHOME_RANK_URL:
                    return _Response(200, rank_bytes)
                return _Response(200, rss_bytes)

        rows = asyncio.run(feeds.refresh(_Client(), "IT之家", self.now))
        self.assertEqual(len(rows), 20)
        self.assertEqual(rows[0].url, older_rank_url)
        self.assertEqual(rows[0].rank, 1)
        self.assertEqual(rows[1].url, overlap_url)
        self.assertEqual(rows[1].rank, 2)
        self.assertAlmostEqual(rows[1].published, at(2026, 12, 2, 14), places=3)
        self.assertEqual(rows[1].excerpt, "RSS摘要")
        self.assertTrue(all(row.rank == 0 for row in rows[2:]))
        urls = [row.url for row in rows]
        self.assertNotIn(ad_rank_url, urls)
        self.assertNotIn("https://www.ithome.com/1/037/888.htm", urls)

    def test_refresh_ithome_falls_back_to_rss_when_rank_fails(self) -> None:
        rss_bytes = rss("".join(
            item(f"新闻 {i}", f"https://www.ithome.com/1/037/{700 + i:03d}.htm", at(2026, 12, 2, 14, 59 - i))
            for i in range(25)
        ))

        class _Resp:
            def __init__(self, status: int, body: bytes) -> None:
                self.status = status
                self._body = body

            async def __aenter__(self):
                return self

            async def __aexit__(self, *args):
                return False

            @property
            def content(self):
                body = self._body

                class _Stream:
                    async def iter_chunked(self, _size: int):
                        yield body

                return _Stream()

        class _Client:
            def get(self, url: str, allow_redirects: bool = False):
                if url == feeds._ITHOME_RANK_URL:
                    return _Resp(503, b"")
                return _Resp(200, rss_bytes)

        rows = asyncio.run(feeds.refresh(_Client(), "IT之家", self.now))
        self.assertEqual(len(rows), 20)
        self.assertTrue(all(row.rank == 0 for row in rows))


class BodyTests(unittest.TestCase):
    def test_ithome_selector_strips_scripts(self) -> None:
        html = b'<html><body><div class="post_content " id="paragraph"><p>\xe4\xb8\x80</p><script>x</script><p>\xe4\xba\x8c</p></div></body></html>'
        self.assertEqual(feeds.extract_body("IT之家", html), "一\n二")

    def test_ifanr_selector_extracts_body(self) -> None:
        self.assertEqual(feeds.extract_body("爱范儿", '<article class="c-article-content"><p>爱范儿正文</p></article>'.encode()),
                         "爱范儿正文")

    def test_missing_selector_returns_empty(self) -> None:
        self.assertEqual(feeds.extract_body("IT之家", b"<div>nope</div>"), "")

    def test_unclosed_html5_tags_do_not_swallow_footer(self) -> None:
        html = (
            b'<div id="paragraph"><p>\xe7\xac\xac\xe4\xb8\x80\xe6\xae\xb5<p>\xe7\xac\xac\xe4\xba\x8c\xe6\xae\xb5'
            b'<ul><li>\xe5\x88\x97\xe8\xa1\xa8\xe4\xb8\x80<li>\xe5\x88\x97\xe8\xa1\xa8\xe4\xba\x8c</ul></div>'
            b'<footer>\xe9\xa1\xb5\xe8\x84\x9a\xe7\x89\x88\xe6\x9d\x83</footer>'
        )
        self.assertEqual(feeds.extract_body("IT之家", html), "第一段\n第二段\n列表一\n列表二")


class IthomeGradeTests(unittest.TestCase):
    URL = "https://www.ithome.com/1/041/764.htm"
    SCRIPT = (
        "var gradestr = '<div class=\"newsgrade0\"><div class=\"text\"><span class=\"sd\">"
        "文章价值 <span class=\"ss\">4.8</span>分</span><span class=\"star\"></span>"
        "<span class=\"m\">290人打分</span></div></div>';"
    )

    def test_newsid_from_canonical_url(self) -> None:
        self.assertEqual(feeds.ithome_newsid(self.URL), "1041764")
        self.assertEqual(feeds.ithome_newsid("https://www.ithome.com/0/243/261.htm"), "243261")
        self.assertEqual(feeds.ithome_newsid("https://evil.example/1/041/764.htm"), "")
        self.assertEqual(feeds.ithome_newsid(""), "")

    def test_parse_grade_score_and_raters(self) -> None:
        self.assertEqual(feeds.parse_ithome_grade(self.SCRIPT), "文章价值：4.8 分（290 人打分）")
        self.assertEqual(
            feeds.parse_ithome_grade('文章价值 <span class="ss">4.5</span>分'),
            "文章价值：4.5 分",
        )
        self.assertEqual(feeds.parse_ithome_grade(""), "")
        self.assertEqual(feeds.parse_ithome_grade("var gradestr = '';"), "")

    @staticmethod
    def _session(status: int, body: bytes, fail: BaseException | None = None):
        class _Resp:
            def __init__(self) -> None:
                self.status = status

            async def __aenter__(self):
                if fail is not None:
                    raise fail
                return self

            async def __aexit__(self, *args):
                return False

            @property
            def content(self):
                class _Stream:
                    async def iter_chunked(self, _size: int):
                        yield body

                return _Stream()

        class _Session:
            def __init__(self) -> None:
                self.urls: list[tuple[str, dict]] = []

            def get(self, url: str, **kwargs):
                self.urls.append((url, kwargs))
                return _Resp()

        return _Session()

    def test_grade_request_uses_newsid_without_cookie(self) -> None:
        session = self._session(200, self.SCRIPT.encode())
        self.assertEqual(
            asyncio.run(feeds.ithome_grade(session, self.URL)),
            "文章价值：4.8 分（290 人打分）",
        )
        url, kwargs = session.urls[0]
        self.assertEqual(url, "https://dyn.ithome.com/grade/1041764")
        self.assertNotIn("Cookie", kwargs.get("headers") or {})

    def test_grade_failure_and_timeout_return_empty(self) -> None:
        self.assertEqual(asyncio.run(feeds.ithome_grade(self._session(503, b""), self.URL)), "")
        self.assertEqual(
            asyncio.run(feeds.ithome_grade(self._session(200, b"", fail=TimeoutError()), self.URL)),
            "",
        )
        self.assertEqual(
            asyncio.run(feeds.ithome_grade(self._session(200, b""), "https://www.ifanr.com/1698533")),
            "",
        )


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

    def test_remember_resets_stale_ranks_and_select_prefers_ranked(self) -> None:
        stale_rank = feeds.Article("IT之家", "旧榜一", "https://www.ithome.com/1/035/301.htm", at(2026, 12, 2, 10), "", rank=1)
        new_rank_1 = feeds.Article("IT之家", "新榜一", "https://www.ithome.com/1/035/302.htm", at(2026, 12, 2, 8), "", rank=1)
        new_rank_2 = feeds.Article("IT之家", "新榜二", "https://www.ithome.com/1/035/303.htm", at(2026, 12, 2, 9), "", rank=2)
        unranked = feeds.Article("IT之家", "最新快讯", "https://www.ithome.com/1/035/304.htm", at(2026, 12, 2, 14), "", rank=0)
        queue: dict = {}
        feeds.remember(queue, [stale_rank], self.now)
        feeds.remember(queue, [new_rank_1, new_rank_2, unranked], self.now)
        self.assertEqual(queue[stale_rank.url]["rank"], 0)
        ordered = [row["url"] for row in feeds.select_candidates(queue, self.now)]
        self.assertEqual(ordered, [new_rank_1.url, new_rank_2.url, unranked.url, stale_rank.url])

    def test_remember_preserves_earliest_published(self) -> None:
        earlier = self.now - 3600
        first = feeds.Article("IT之家", "旧标题", self.fresh.url, earlier, "旧摘要")
        later = feeds.Article("IT之家", "新标题", self.fresh.url, self.now, "新摘要")
        queue = {first.url: feeds.asdict(first)}
        feeds.remember(queue, [later], self.now)
        self.assertEqual(queue[self.fresh.url]["published"], earlier)
        self.assertEqual(queue[self.fresh.url]["title"], "新标题")
        self.assertEqual(queue[self.fresh.url]["excerpt"], "新摘要")

    def test_read_bounded_rejects_oversized_response(self) -> None:
        class _Content:
            async def iter_chunked(self, size: int):
                yield b"a" * 60
                yield b"b" * 60

        class _Response:
            content = _Content()

        with self.assertRaises(ValueError):
            asyncio.run(feeds.read_bounded(_Response(), limit=100))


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
