"""多来源解析、链接规范化与回复拼接测试：不联网，全部用内联夹具。"""
from __future__ import annotations

import asyncio
import json
import unittest
import zlib

from tests import _support

plugin = _support.plugin_module()
hot = plugin.hot
bilibili = plugin.bilibili


class ResolveTests(unittest.TestCase):
    def test_hot_sources_removed_and_rejects_v2ex(self) -> None:
        self.assertEqual(hot.HOT_SOURCES, {})
        for raw in ("", "https://evil.example/hot/1", "https://www.zhihu.com/question/123", "https://www.v2ex.com/t/99"):
            self.assertEqual(hot.resolve(raw), ("", ""))

    def test_bilibili_resolve(self) -> None:
        self.assertEqual(bilibili.resolve("https://www.bilibili.com/video/BV1xx411c7mD/?p=2"),
                         "https://www.bilibili.com/video/BV1xx411c7mD")
        self.assertEqual(bilibili.resolve("https://www.bilibili.com/video/av123"), "")


class TitleFlowTests(unittest.TestCase):
    """编号进上下文、链接留在插件里：这两件事一旦串位，用户就会收到打不开的链接。"""

    def test_article_id_is_stable_and_short(self) -> None:
        first = plugin._article_id("https://www.ithome.com/1/035/001.htm")
        self.assertEqual(first, plugin._article_id("https://www.ithome.com/1/035/001.htm"))
        self.assertEqual(len(first), 8)
        self.assertNotEqual(first, plugin._article_id("https://www.ithome.com/1/035/002.htm"))

    def test_title_for_prompt_clips_long_titles(self) -> None:
        short = plugin._title_for_prompt("  普通   标题 ")
        self.assertEqual(short, "普通 标题")
        clipped = plugin._title_for_prompt("长" * 100)
        self.assertEqual(len(clipped), plugin._PROMPT_TITLE_CHARS + 1)
        self.assertTrue(clipped.endswith("…"))


class SourceTestTextTests(unittest.TestCase):
    def test_keeps_title_and_real_link(self) -> None:
        text = plugin._source_test_text("爱范儿", {"title": "测试标题", "url": "https://www.ifanr.com/1698533"})
        self.assertEqual(text, "【来源测试·爱范儿】测试标题\nhttps://www.ifanr.com/1698533")

    def test_truncates_long_title(self) -> None:
        text = plugin._source_test_text("IT之家", {"title": "长" * 200, "url": "https://www.ithome.com/1/035/001.htm"})
        title = text.split("\n", 1)[0]
        self.assertLessEqual(len(title), len("【来源测试·IT之家】") + 80)

    def test_missing_fields_do_not_crash(self) -> None:
        self.assertEqual(plugin._source_test_text("B站全站榜", {}), "【来源测试·B站全站榜】\n")


class SourceAliasTests(unittest.TestCase):
    def test_match_source_name_resolves_aliases_and_rejects_unknown(self) -> None:
        self.assertEqual(plugin._match_source_name("b站"), "B站热门")
        self.assertEqual(plugin._match_source_name("全站榜"), "B站全站榜")
        self.assertEqual(plugin._match_source_name("IT之家"), "IT之家")
        self.assertEqual(plugin._match_source_name("ithome"), "IT之家")
        self.assertEqual(plugin._match_source_name("ifanr"), "爱范儿")
        for removed in ("gcores", "小众", "中新网", "奇客", "v2ex", "知乎", "不存在的站"):
            self.assertEqual(plugin._match_source_name(removed), "")


class _FakeHeaders:
    def __init__(self, cookies: list[str] | None = None) -> None:
        self._cookies = cookies or []

    def getall(self, name: str, default: list[str] | None = None) -> list[str]:
        return list(self._cookies) if name.lower() == "set-cookie" else list(default or [])


class _FakeContent:
    def __init__(self, body: bytes) -> None:
        self._body = body

    async def iter_chunked(self, size: int):
        for offset in range(0, len(self._body), size):
            yield self._body[offset : offset + size]


class _FakeResponse:
    def __init__(self, status: int = 200, body: bytes = b"", cookies: list[str] | None = None) -> None:
        self.status = status
        self._body = body
        self.content = _FakeContent(body)
        self.headers = _FakeHeaders(cookies)

    async def __aenter__(self) -> _FakeResponse:
        return self

    async def __aexit__(self, *args) -> bool:
        return False


class _FakeSession:
    def __init__(self, handler) -> None:
        self._handler = handler

    def get(self, url: str, **kwargs):
        result = self._handler(url, kwargs)
        if isinstance(result, BaseException):
            raise result
        return result


def _raw_deflate(text: str) -> bytes:
    compressor = zlib.compressobj(zlib.Z_DEFAULT_COMPRESSION, zlib.DEFLATED, -15)
    return compressor.compress(text.encode("utf-8")) + compressor.flush()


class BilibiliTests(unittest.TestCase):
    def setUp(self) -> None:
        bilibili._buvid = None

    def tearDown(self) -> None:
        bilibili._buvid = None

    def test_read_parses_list_tags_and_danmaku(self) -> None:
        def handle(url: str, _kwargs: dict):
            if url == bilibili._HOME:
                return _FakeResponse(200, b"", cookies=["buvid3=abc; Path=/"])
            if "web-interface/view" in url:
                return _FakeResponse(200, json.dumps({"code": 0, "data": {"desc": "简介内容", "cid": 123}}).encode())
            if "tag/archive/tags" in url:
                return _FakeResponse(200, json.dumps({
                    "code": 0,
                    "data": [{"tag_name": "科技"}, {"tag_name": "评测"}],
                }).encode())
            if "comment.bilibili.com/123.xml" in url:
                return _FakeResponse(200, _raw_deflate('<i><d p="0">太强了</d></i>'))
            raise AssertionError(f"unexpected url: {url}")

        body = asyncio.run(bilibili.read(_FakeSession(handle), "https://www.bilibili.com/video/BV1xx411c7mD", {}))
        self.assertIn("简介内容", body)
        self.assertIn("标签：科技、评测", body)
        self.assertIn("弹幕节选：太强了", body)

    def test_read_survives_danmaku_timeout(self) -> None:
        def handle(url: str, _kwargs: dict):
            if url == bilibili._HOME:
                return _FakeResponse(200, b"", cookies=["buvid3=abc; Path=/"])
            if "web-interface/view" in url:
                return _FakeResponse(200, json.dumps({"code": 0, "data": {"desc": "视频简介", "cid": 456}}).encode())
            if "tag/archive/tags" in url:
                return _FakeResponse(200, json.dumps({"code": 0, "data": [{"tag_name": "科技"}]}).encode())
            if "comment.bilibili.com/456.xml" in url:
                raise TimeoutError("danmaku timeout")
            raise AssertionError(f"unexpected url: {url}")

        body = asyncio.run(bilibili.read(_FakeSession(handle), "https://www.bilibili.com/video/BV1xx411c7mD", {}))
        self.assertIn("视频简介", body)
        self.assertIn("标签：科技", body)

    def test_danmaku_filters_dedupes_and_caps_at_60(self) -> None:
        texts = (["好棒棒"] * 40 + ["？", "666", "!!!", "   ", "  多   空格  "]
                 + [f"第{idx:02d}条弹幕" for idx in range(70)])
        xml = "<i>" + "".join(f'<d p="0">{text}</d>' for text in texts) + "</i>"

        def handle(url: str, _kwargs: dict):
            self.assertEqual(url, "https://comment.bilibili.com/789.xml")
            return _FakeResponse(200, _raw_deflate(xml))

        lines = asyncio.run(bilibili._danmaku(_FakeSession(handle), 789))
        self.assertEqual(len(lines), bilibili._DANMAKU_LIMIT)
        self.assertEqual(lines[:3], ["好棒棒", "多 空格", "第00条弹幕"])
        self.assertEqual(len(set(lines)), len(lines))
        self.assertTrue(all(len(line) >= 3 for line in lines))

    def test_danmaku_returns_all_when_fewer_than_limit(self) -> None:
        xml = '<i><d p="0">好耶好耶</d><d p="0">好耶好耶</d><d p="0">  </d><d p="0">2333</d><d p="0">笑死</d></i>'

        def handle(url: str, _kwargs: dict):
            return _FakeResponse(200, _raw_deflate(xml))

        lines = asyncio.run(bilibili._danmaku(_FakeSession(handle), 790))
        self.assertEqual(lines, ["好耶好耶"])

    def test_read_orders_sections_with_comments(self) -> None:
        def handle(url: str, kwargs: dict):
            if url == bilibili._HOME:
                return _FakeResponse(200, b"", cookies=["buvid3=abc; Path=/"])
            if "web-interface/view" in url:
                return _FakeResponse(200, json.dumps({
                    "code": 0, "data": {"desc": "简介内容", "cid": 321, "aid": 999},
                }).encode())
            if "tag/archive/tags" in url:
                return _FakeResponse(200, json.dumps({
                    "code": 0, "data": [{"tag_name": "科技"}, {"tag_name": "评测"}],
                }).encode())
            if "comment.bilibili.com/321.xml" in url:
                return _FakeResponse(200, _raw_deflate('<i><d p="0">弹幕内容</d></i>'))
            if "x/v2/reply/main" in url:
                self.assertIn("oid=999", url)
                self.assertIn("mode=3", url)
                headers = kwargs.get("headers") or {}
                self.assertIn("Cookie", headers)
                self.assertIn("buvid3=abc", headers["Cookie"])
                return _FakeResponse(200, json.dumps({
                    "code": 0,
                    "data": {"replies": [
                        {"like": 10, "content": {"message": "这一条是较低赞的热评"}},
                        {"like": 100, "content": {"message": "这一条是最高赞的热评"}},
                    ]},
                }).encode())
            raise AssertionError(f"unexpected url: {url}")

        body = asyncio.run(bilibili.read(_FakeSession(handle), "https://www.bilibili.com/video/BV1xx411c7mD", {}))
        order = ("简介内容", "标签：科技、评测", "热评节选：", "弹幕节选：")
        positions = [body.index(token) for token in order]
        self.assertEqual(positions, sorted(positions))
        self.assertIn("这一条是最高赞的热评\n这一条是较低赞的热评", body)
        self.assertNotIn("赞：", body)

    def test_read_survives_comments_timeout(self) -> None:
        def handle(url: str, _kwargs: dict):
            if url == bilibili._HOME:
                return _FakeResponse(200, b"", cookies=["buvid3=abc; Path=/"])
            if "web-interface/view" in url:
                return _FakeResponse(200, json.dumps({
                    "code": 0, "data": {"desc": "视频简介", "cid": 456, "aid": 888},
                }).encode())
            if "tag/archive/tags" in url:
                return _FakeResponse(200, json.dumps({"code": 0, "data": [{"tag_name": "科技"}]}).encode())
            if "comment.bilibili.com/456.xml" in url:
                return _FakeResponse(200, _raw_deflate('<i><d p="0">弹幕还在</d></i>'))
            if "x/v2/reply/main" in url:
                raise TimeoutError("comments timeout")
            raise AssertionError(f"unexpected url: {url}")

        body = asyncio.run(bilibili.read(_FakeSession(handle), "https://www.bilibili.com/video/BV1xx411c7mD", {}))
        self.assertIn("视频简介", body)
        self.assertIn("标签：科技", body)
        self.assertIn("弹幕节选：弹幕还在", body)
        self.assertNotIn("热评节选", body)

    def test_read_survives_comments_error(self) -> None:
        def handle(url: str, _kwargs: dict):
            if url == bilibili._HOME:
                return _FakeResponse(200, b"", cookies=["buvid3=abc; Path=/"])
            if "web-interface/view" in url:
                return _FakeResponse(200, json.dumps({
                    "code": 0, "data": {"desc": "视频简介", "cid": 456, "aid": 888},
                }).encode())
            if "tag/archive/tags" in url:
                return _FakeResponse(200, json.dumps({"code": 0, "data": []}).encode())
            if "comment.bilibili.com/456.xml" in url:
                return _FakeResponse(404)
            if "x/v2/reply/main" in url:
                return _FakeResponse(200, json.dumps({"code": -403, "message": "bad"}).encode())
            raise AssertionError(f"unexpected url: {url}")

        body = asyncio.run(bilibili.read(_FakeSession(handle), "https://www.bilibili.com/video/BV1xx411c7mD", {}))
        self.assertIn("视频简介", body)
        self.assertNotIn("热评节选", body)

    def test_read_skips_comments_without_aid(self) -> None:
        requested: list[str] = []

        def handle(url: str, _kwargs: dict):
            if url == bilibili._HOME:
                return _FakeResponse(200, b"", cookies=["buvid3=abc; Path=/"])
            if "web-interface/view" in url:
                return _FakeResponse(200, json.dumps({"code": 0, "data": {"desc": "简介", "cid": 123}}).encode())
            if "tag/archive/tags" in url:
                return _FakeResponse(200, json.dumps({"code": 0, "data": []}).encode())
            if "comment.bilibili.com/123.xml" in url:
                return _FakeResponse(200, _raw_deflate('<i><d p="0">弹幕内容</d></i>'))
            if "x/v2/reply/main" in url:
                requested.append(url)
                return _FakeResponse(200, json.dumps({"code": 0, "data": {"replies": []}}).encode())
            raise AssertionError(f"unexpected url: {url}")

        body = asyncio.run(bilibili.read(_FakeSession(handle), "https://www.bilibili.com/video/BV1xx411c7mD", {}))
        self.assertIn("简介", body)
        self.assertEqual(requested, [])

    def test_comments_sort_filter_clip_and_cap(self) -> None:
        replies = [
            {"like": 10, "content": {"message": "低赞但足够长的评论"}},
            {"like": 300, "content": {"message": "重复文本要保留最高赞"}},
            {"like": 900, "content": {"message": "重复文本要保留最高赞"}},
            {"like": 500, "content": {"message": "长" * 100}},
            {"like": 700, "content": {"message": "这是另一条高赞评论"}},
            {"like": 999, "content": {"message": "南庭的钥匙"}},
            {"like": 888, "content": {"message": "[doge][doge]"}},
            {"like": "999", "content": {"message": "非法点赞字段也按零处理"}},
        ]

        def handle(url: str, kwargs: dict):
            if url == bilibili._HOME:
                return _FakeResponse(200, b"", cookies=["buvid3=abc; Path=/"])
            if "x/v2/reply/main" in url:
                self.assertIn("oid=999", url)
                self.assertIn("Cookie", kwargs.get("headers") or {})
                return _FakeResponse(200, json.dumps({"code": 0, "data": {"replies": replies}}).encode())
            raise AssertionError(f"unexpected url: {url}")

        lines = asyncio.run(bilibili._comments(_FakeSession(handle), 999))
        self.assertEqual(lines, [
            "重复文本要保留最高赞",
            "这是另一条高赞评论",
            "长" * 80 + "…",
        ])
        self.assertEqual(len(lines), bilibili._COMMENT_LIMIT)

    def test_comments_skip_bad_aid_missing_cookie_or_replies(self) -> None:
        def unexpected(url: str, _kwargs: dict):
            raise AssertionError(f"unexpected url: {url}")

        self.assertEqual(asyncio.run(bilibili._comments(_FakeSession(unexpected), 0)), [])
        self.assertEqual(asyncio.run(bilibili._comments(_FakeSession(unexpected), True)), [])

        def no_cookie(url: str, _kwargs: dict):
            if url == bilibili._HOME:
                return _FakeResponse(200, b"")
            raise AssertionError(f"unexpected url: {url}")

        self.assertEqual(asyncio.run(bilibili._comments(_FakeSession(no_cookie), 999)), [])

        def empty_replies(url: str, _kwargs: dict):
            if url == bilibili._HOME:
                return _FakeResponse(200, b"", cookies=["buvid3=abc; Path=/"])
            if "x/v2/reply/main" in url:
                return _FakeResponse(200, json.dumps({"code": 0, "data": {"replies": None}}).encode())
            raise AssertionError(f"unexpected url: {url}")

        self.assertEqual(asyncio.run(bilibili._comments(_FakeSession(empty_replies), 999)), [])

    def test_fetch_hot_assigns_descending_published(self) -> None:
        def handle(url: str, _kwargs: dict):
            if url == bilibili._HOME:
                return _FakeResponse(200, b"", cookies=["buvid3=abc; Path=/"])
            return _FakeResponse(200, json.dumps({
                "code": 0,
                "data": {"list": [
                    {"bvid": "BV1xx411c7mD", "title": "第一条", "owner": {"name": "up1"}, "stat": {"view": 100}},
                    {"bvid": "BV1xx411c7mE", "title": "第二条", "owner": {"name": "up2"}, "stat": {"view": 50}},
                ]},
            }).encode())

        rows = asyncio.run(bilibili.fetch_hot(_FakeSession(handle), 1_700_000_000.0))
        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[0].published, 1_700_000_000.0)
        self.assertGreater(rows[0].published, rows[1].published)

    def test_fetch_rank_caps_at_20_and_assigns_source(self) -> None:
        items = [
            {"bvid": f"BV1xx411c{idx:03d}", "title": f"榜{idx}", "owner": {"name": "up"}, "stat": {"view": 100}}
            for idx in range(30)
        ]

        def handle(url: str, _kwargs: dict):
            if url == bilibili._HOME:
                return _FakeResponse(200, b"", cookies=["buvid3=abc; Path=/"])
            self.assertEqual(url, bilibili._RANK)
            return _FakeResponse(200, json.dumps({"code": 0, "data": {"list": items}}).encode())

        rows = asyncio.run(bilibili.fetch(_FakeSession(handle), bilibili.RANK, 1_700_000_000.0))
        self.assertEqual(len(rows), 20)
        self.assertTrue(all(row.source == bilibili.RANK for row in rows))
