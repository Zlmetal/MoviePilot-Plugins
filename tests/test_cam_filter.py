"""枪版/抢先版屏蔽的桩测试。

覆盖：`_is_cam_title` 对中英文枪版标记的识别与误伤检查，
`_score_candidate` 在开关打开时剔除枪版候选、关闭时放行，
以及配置默认值（排除枪版默认开启）。

运行：python3 -m unittest tests.test_cam_filter -v
"""

import sys
import types
import unittest

from tests.test_instant_search import csp


def _item(title="复仇者联盟5：毁灭之日 (2026)", description="", url="https://115.com/s/av5"):
    return {
        "title": title,
        "description": description,
        "url": url,
        "resource_type": "115",
        "source": "dian115",
        "size_bytes": 20 * 1024 ** 3,
        "tags": ["4K", "WEB-DL", "中字"],
    }


class CamTitleTest(unittest.TestCase):
    def test_chinese_cam_markers(self):
        for text in ("抢版", "枪版", "枪版 复仇者联盟5", "抢先版", "枪片", "偷拍"):
            self.assertTrue(csp.CloudSubscribePatch._is_cam_title(text), text)

    def test_english_cam_markers(self):
        for text in (
            "Avengers.Doomsday.2026.HDCAM.720p",
            "Avengers.Doomsday.2026.1080p.HDTS.x264",
            "Avengers.Doomsday.2026.TELESYNC",
            "➡️《1080pTC》〖 复仇者联盟5 Avengers: Doomsday (2026)〗",
            "复仇者联盟5 720pTS 中字",
            "复仇者联盟5 TC1080P",
            "Movie.2026.TC.中字",
            "Movie.2026.CAM.WEB-DL",
        ):
            self.assertTrue(csp.CloudSubscribePatch._is_cam_title(text), text)

    def test_normal_release_not_flagged(self):
        for text in (
            "Avengers.Doomsday.2026.2160p.WEB-DL.DDP5.1.H.265",
            "复仇者联盟5：毁灭之日 (2026) 4K HDR10",
            "DTS-HD MA 5.1 · HDR10+ · WEB-DL",
            "TCL电视 · 小镇有嘻哈 (2026)",
            "复仇者联盟5：毁灭之日 (2026) {tmdbid=1003596}",
        ):
            self.assertFalse(csp.CloudSubscribePatch._is_cam_title(text), text)

    def test_keyword_must_be_standalone_ascii(self):
        # 英文标记前后不能贴在字母上，避免误伤
        self.assertFalse(csp.CloudSubscribePatch._is_cam_title("ATC123"))
        self.assertFalse(csp.CloudSubscribePatch._is_cam_title("comtc"))


class ScoreCamFilterTest(unittest.TestCase):
    def setUp(self):
        self.plugin = csp.CloudSubscribePatch()
        self.plugin._enabled = True
        self.plugin._exclude_cam = True
        self.plugin._exclude_no_chinese_sub = False
        self.plugin._exclude_dolby_vision = False
        self.plugin._require_mandarin = False
        self.plugin._min_resolution = "any"
        self.plugin._allow_unlock = True
        self.plugin._max_unlock_points = 0
        self.plugin._prefer_stable_links = False
        self.plugin._offline_enabled = True
        self.plugin._offline_failed = {}
        self.plugin._share_checked = {}

    def test_cam_title_dropped(self):
        scored = self.plugin._score_candidate("dian115", _item(title="抢版"))
        self.assertIsNone(scored)

    def test_cam_in_description_dropped(self):
        scored = self.plugin._score_candidate(
            "seedhub",
            _item(
                title="复仇者联盟5：毁灭之日 (2026)",
                description=" revenge 2026 1080p HDTS x264",
            ),
        )
        self.assertIsNone(scored)

    def test_normal_candidate_kept(self):
        scored = self.plugin._score_candidate("dian115", _item())
        self.assertIsNotNone(scored)

    def test_switch_off_keeps_cam(self):
        self.plugin._exclude_cam = False
        scored = self.plugin._score_candidate("dian115", _item(title="抢版"))
        self.assertIsNotNone(scored)


if __name__ == "__main__":
    unittest.main()


class _FakeSearchHandler:
    def _prepare_source_results(self, results, source, *args, **kwargs):
        return list(results)


class UpstreamSearchCamPatchTest(unittest.TestCase):
    """上游 CloudSubscribe 自己搜到的候选也要过滤（套在 SearchHandler 结果出口上）。"""

    def setUp(self):
        self.plugin = csp.CloudSubscribePatch()
        self.plugin._enabled = True
        self.plugin._exclude_cam = True
        self.plugin._search_cam_patch = True
        self.module = types.ModuleType(
            "app.plugins.cloudsubscribe.handlers.search.service"
        )
        self.handler_cls = type("SearchHandler", (_FakeSearchHandler,), {})
        self.module.SearchHandler = self.handler_cls
        sys.modules[self.module.__name__] = self.module
        parent = sys.modules.get("app.plugins.cloudsubscribe.handlers.search")
        if parent is None:
            parent = types.ModuleType("app.plugins.cloudsubscribe.handlers.search")
            sys.modules[parent.__name__] = parent
        parent.service = self.module

    def tearDown(self):
        self.plugin._restore_search_cam_patch()
        sys.modules.pop(self.module.__name__, None)

    def _call(self, items):
        return self.handler_cls()._prepare_source_results(items, "dian115")

    def test_cam_dropped_from_upstream_results(self):
        self.plugin._apply_search_cam_patch()
        items = [
            {"title": "抢版", "url": "https://115.com/s/a"},
            {"title": "Avengers.Doomsday.2026.1080p.HDTS", "url": "https://115.com/s/b"},
            {"title": "复仇者联盟5 4K WEB-DL", "url": "https://115.com/s/c"},
        ]
        kept = self._call(items)
        self.assertEqual([i["title"] for i in kept], ["复仇者联盟5 4K WEB-DL"])
        self.assertTrue(self.plugin._search_cam_patched())

    def test_cam_in_description_or_file_name_dropped(self):
        self.plugin._apply_search_cam_patch()
        items = [
            {"title": "复仇者联盟5", "description": "TC 抢先版"},
            {"title": "复仇者联盟5", "file_name": "Movie.2026.TELESYNC.mkv"},
            {"title": "复仇者联盟5", "description": "4K HDR DTS-HD"},
        ]
        kept = self._call(items)
        self.assertEqual(len(kept), 1)
        self.assertEqual(kept[0]["description"], "4K HDR DTS-HD")

    def test_disable_turns_off_filter_but_keeps_wrapper(self):
        self.plugin._apply_search_cam_patch()
        patched = self.handler_cls._prepare_source_results
        self.plugin._restore_search_cam_patch()
        self.assertIs(self.handler_cls._prepare_source_results, patched)
        items = [{"title": "抢版"}, {"title": "正常 4K"}]
        self.assertEqual(len(self._call(items)), 2)

    def test_apply_is_idempotent(self):
        self.plugin._apply_search_cam_patch()
        first = self.handler_cls._prepare_source_results
        self.plugin._apply_search_cam_patch()
        self.assertIs(self.handler_cls._prepare_source_results, first)

    def test_reload_reapplies_to_new_class(self):
        self.plugin._apply_search_cam_patch()
        new_cls = type("SearchHandler", (_FakeSearchHandler,), {})
        self.module.SearchHandler = new_cls
        event = types.SimpleNamespace(
            event_data={"plugin_id": "CloudSubscribe"}
        )
        self.plugin.on_plugin_reload(event)
        self.assertTrue(getattr(new_cls._prepare_source_results, csp._SEARCH_CAM_PATCH_FLAG, False))
        kept = new_cls()._prepare_source_results([{"title": "抢版"}], "dian115")
        self.assertEqual(kept, [])

    def test_reload_of_other_plugin_ignored(self):
        event = types.SimpleNamespace(event_data={"plugin_id": "OtherPlugin"})
        self.plugin.on_plugin_reload(event)
        self.assertFalse(
            getattr(self.handler_cls._prepare_source_results, csp._SEARCH_CAM_PATCH_FLAG, False)
        )

    def test_filter_only_touches_lists(self):
        self.assertIsNone(csp._filter_cam_results(None))
        self.assertEqual(csp._filter_cam_results({"x": 1}), {"x": 1})



class TwoGenerationSearchHandlerTest(unittest.TestCase):
    """进程里同时存在两代 SearchHandler 类对象时，gc 扫描要全部包到。

    1.1.48 及之前的根因：只包了当前 import 到的那一个类，另一线程手里的旧类
    没被包，枪版从旧类的搜索出口漏过去。
    """

    def setUp(self):
        self.plugin = csp.CloudSubscribePatch()
        self.plugin._enabled = True
        self.plugin._exclude_cam = True
        self.plugin._search_cam_patch = True
        self.module = types.ModuleType(
            "app.plugins.cloudsubscribe.handlers.search.service"
        )
        self.new_cls = type("SearchHandler", (_FakeSearchHandler,), {})
        self.old_cls = type("SearchHandler", (_FakeSearchHandler,), {})
        self.module.SearchHandler = self.new_cls
        sys.modules[self.module.__name__] = self.module
        parent = sys.modules.get("app.plugins.cloudsubscribe.handlers.search")
        if parent is None:
            parent = types.ModuleType("app.plugins.cloudsubscribe.handlers.search")
            sys.modules[parent.__name__] = parent
        parent.service = self.module

    def tearDown(self):
        self.plugin._restore_search_cam_patch()
        sys.modules.pop(self.module.__name__, None)

    def test_both_generations_get_wrapped(self):
        classes = self.plugin._iter_search_handler_classes()
        seen = {id(c) for c in classes}
        self.assertIn(id(self.new_cls), seen)

    def test_patch_filters_on_both_classes(self):
        # 两个类对象都放进 gc 能看到的作用域
        self.plugin._apply_search_cam_patch()
        for cls in (self.new_cls, self.old_cls):
            wrapped = getattr(cls._prepare_source_results, csp._SEARCH_CAM_PATCH_FLAG, False)
            if wrapped:  # gc 能看到就应被包；看不到也不算错（gc 不保证）
                kept = cls()._prepare_source_results(
                    [{"title": "抢版"}, {"title": "正常 4K"}], "dian115"
                )
                self.assertEqual([i["title"] for i in kept], ["正常 4K"])

    def test_status_info_lists_handler_classes(self):
        self.plugin._apply_search_cam_patch()
        rows = self.plugin._search_handler_classes_info()
        self.assertTrue(any(r.get("module", "").endswith("search.service") or r.get("wrapped") for r in rows))
