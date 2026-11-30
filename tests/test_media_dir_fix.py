"""媒体库目录修正的桩测试。

背景：MP 的目录配置里若「本地下载目录」排在「网盘媒体库」前面，上游
网盘订阅助手调 DirectoryHelper().get_dir() 拿到的是前者，
library_type_folder / library_category_folder 都是 False。上游随后把
library_path 改成网盘媒体库根，分类层（电视剧/综艺）就被吞掉，季目录
算成 /库根/<剧名 (年) {tmdbid=…}/Season 1，每轮扫 0 集、订阅进度被清空。

补丁的做法：给 get_dir 包一层，只在网盘订阅助手自己的调用链上，把
「没有分类开关」的结果按另一条开了分类的配置补回两个开关。

运行：python3 -m unittest tests.test_media_dir_fix -v
"""

import sys
import types
import unittest

from tests.test_instant_search import csp


class _Conf:
    """模拟 schemas.TransferDirectoryConf 的最小实现。"""

    def __init__(self, name, library_path, type_folder, category_folder):
        self.name = name
        self.library_path = library_path
        self.library_type_folder = type_folder
        self.library_category_folder = category_folder

    def model_copy(self, update=None):
        clone = _Conf(
            self.name, self.library_path,
            self.library_type_folder, self.library_category_folder,
        )
        for key, value in (update or {}).items():
            setattr(clone, key, value)
        return clone


class CategoryFolderTest(unittest.TestCase):
    def setUp(self):
        self.qb = _Conf("QB下载", "/vol3/1000/pt3/115上传/", False, False)
        self.lib = _Conf("115", "/新影视库/", True, True)

    def tearDown(self):
        csp._MEDIA_DIR_CATEGORY_CONF = None

    def test_fills_folders_from_category_conf(self):
        csp._MEDIA_DIR_CATEGORY_CONF = self.lib
        patched = csp._with_category_folders(self.qb)
        self.assertTrue(patched.library_category_folder)
        self.assertTrue(patched.library_type_folder)
        # 原对象不能被改动
        self.assertFalse(self.qb.library_category_folder)

    def test_keeps_conf_that_already_has_folders(self):
        csp._MEDIA_DIR_CATEGORY_CONF = self.lib
        same = csp._with_category_folders(self.lib)
        self.assertIs(same, self.lib)

    def test_returns_conf_without_target(self):
        csp._MEDIA_DIR_CATEGORY_CONF = None
        self.assertIs(csp._with_category_folders(self.qb), self.qb)

    def test_returns_conf_when_target_has_no_folders(self):
        csp._MEDIA_DIR_CATEGORY_CONF = self.qb
        self.assertIs(csp._with_category_folders(self.qb), self.qb)

    def test_none_passes_through(self):
        self.assertIsNone(csp._with_category_folders(None))


class PickCategoryConfTest(unittest.TestCase):
    def setUp(self):
        self.qb = _Conf("QB下载", "/vol3/1000/pt3/115上传/", False, False)
        self.lib = _Conf("115", "/新影视库/", True, True)
        self.plugin = csp.CloudSubscribePatch()
        directory_module = types.ModuleType("app.helper.directory")

        class _Helper:
            def get_dirs(self):
                return [self_outer.qb, self_outer.lib]

        self_outer = self
        directory_module.DirectoryHelper = _Helper
        sys.modules["app.helper.directory"] = directory_module
        package = sys.modules.get("app.helper") or types.ModuleType("app.helper")
        package.directory = directory_module
        sys.modules["app.helper"] = package
        app_module = sys.modules.get("app") or types.ModuleType("app")
        app_module.helper = package
        sys.modules["app"] = app_module

    def test_picks_conf_matching_media_root(self):
        cloud = types.SimpleNamespace(
            _sync_handler=types.SimpleNamespace(_CLOUD_MEDIA_ROOT="/新影视库")
        )
        picked = self.plugin._media_dir_category_conf(cloud)
        self.assertIs(picked, self.lib)

    def test_falls_back_when_root_unknown(self):
        picked = self.plugin._media_dir_category_conf(None)
        self.assertIs(picked, self.lib)


class StubCallSiteTest(unittest.TestCase):
    """确认补丁只在网盘订阅助手的调用链上生效。"""

    def test_outside_callchain_not_patched(self):
        self.assertFalse(csp._called_from_cloudsubscribe())


class ApplyRestoreTest(unittest.TestCase):
    def setUp(self):
        self.qb = _Conf("QB下载", "/vol3/1000/pt3/115上传/", False, False)
        self.lib = _Conf("115", "/新影视库/", True, True)
        self.plugin = csp.CloudSubscribePatch()
        self.calls = []

        outer = self

        class _Helper:
            def get_dirs(self):
                return [outer.qb, outer.lib]

            def get_dir(self, media=None, **kwargs):
                outer.calls.append("original")
                return outer.qb

        self.helper_cls = _Helper
        module = types.ModuleType("app.helper.directory")
        module.DirectoryHelper = _Helper
        sys.modules["app.helper.directory"] = module
        package = sys.modules.get("app.helper") or types.ModuleType("app.helper")
        package.directory = module
        sys.modules["app.helper"] = package
        app_module = sys.modules.get("app") or types.ModuleType("app")
        app_module.helper = package
        sys.modules["app"] = app_module

    def tearDown(self):
        self.plugin._restore_media_dir_patch()
        csp._MEDIA_DIR_CATEGORY_CONF = None

    def test_apply_wraps_and_restore_puts_back(self):
        original = self.helper_cls.get_dir
        self.plugin._apply_media_dir_patch(None)
        self.assertIsNot(self.helper_cls.get_dir, original)
        self.assertTrue(csp._GET_DIR_PATCHED)
        self.assertIs(csp._MEDIA_DIR_CATEGORY_CONF, self.lib)
        # 测试进程不在上游调用链里，返回值应保持原样
        self.assertIs(self.helper_cls().get_dir(media=None), self.qb)
        self.assertEqual(self.calls, ["original"])

        self.plugin._restore_media_dir_patch()
        self.assertIs(self.helper_cls.get_dir, original)
        self.assertFalse(csp._GET_DIR_PATCHED)

    def test_apply_twice_only_wraps_once(self):
        self.plugin._apply_media_dir_patch(None)
        first = self.helper_cls.get_dir
        self.plugin._apply_media_dir_patch(None)
        self.assertIs(self.helper_cls.get_dir, first)
        self.helper_cls().get_dir(media=None)
        self.assertEqual(self.calls, ["original"])


if __name__ == "__main__":
    unittest.main()
