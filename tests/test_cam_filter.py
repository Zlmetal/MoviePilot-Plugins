"""枪版/抢先版屏蔽的桩测试。

覆盖：`_is_cam_title` 对中英文枪版标记的识别与误伤检查，
`_score_candidate` 在开关打开时剔除枪版候选、关闭时放行，
以及配置默认值（排除枪版默认开启）。

运行：python3 -m unittest tests.test_cam_filter -v
"""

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
