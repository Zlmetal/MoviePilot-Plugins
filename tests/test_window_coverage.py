"""1.1.22 的三个回归点。

1. 等待窗口巡检也要做缺集覆盖过滤——以前只有「订阅新增即时检索」有，
   窗口里只到 E10 的整季分享永远排第一，等到期放行 PT，缺集一直缺；
2. 覆盖过滤后旧候选掉出存活列表时，不能因为「排序键没变好」就判 improved=False，
   否则真正的缺集资源永远上不了位；
3. 缺集只能靠解锁/领取才拿得到链接时，窗口内直接提交，不必傻等满 24 小时。

运行：python3 -m unittest tests.test_window_coverage -v
"""

import threading
import types
import unittest
from unittest.mock import MagicMock

from tests.test_instant_search import csp, make_candidate


class WindowCoverageTest(unittest.TestCase):
    """窗口巡检的缺集覆盖过滤。"""

    def setUp(self):
        self.plugin = csp.CloudSubscribePatch()
        self.plugin._enabled = True
        self.plugin._notify = False
        self.plugin._dry_run = False
        self.plugin._instant_search = True
        self.plugin._auto_unlock_missing = True
        self.plugin._submit_policy = "best_at_expiry"
        self.plugin._share_budget = 5
        self.plugin._share_checked = {}
        self.plugin._windows = {}
        self.plugin._released = {}
        self.plugin._offline_tasks = {}
        self.plugin._lock = threading.RLock()
        self.plugin._persist = lambda: None
        self.plugin._trace = lambda *a, **k: None

        self.subscribe = types.SimpleNamespace(
            id=66, name="后会友期", type="电视剧", season=1, state="R",
        )
        self.cloud = MagicMock()
        self.plugin._get_subscribe = lambda sid: self.subscribe
        self.plugin._media_type = lambda _type: csp.MediaType.TV
        self.plugin._missing = [11, 12]
        self.plugin._instant_missing_episodes = lambda _c, _s: list(self.plugin._missing)
        self.plugin._verify_candidates = lambda _c, items: list(items)
        self.submitted = []
        self.plugin._submit_best = (
            lambda window, cloud: self.submitted.append(dict(window)) or True
        )
        self.window = {
            "sid": 66, "name": "后会友期", "type": "电视剧", "season": 1,
            "episodes": [11, 12], "start_at": 0.0, "expire_at": 9_999_999_999.0,
            "opened_by": "PT 种子", "best": None, "ranked": [], "searches": 0,
        }

    def _coverage(self, items, season, missing):
        """假覆盖计算：标题带「全」的算覆盖，其余算明确不覆盖。"""
        kept = [i for i in items if "全" in i["title"]]
        return sorted(kept, key=lambda i: (-i["score"],))

    def test_uncovered_share_dropped(self):
        """只到 E10 的整季分享不能占住 best。"""
        self.plugin._search_cloud = lambda *a, **k: [
            make_candidate("整季 1-10 集", 135),
        ]
        self.plugin._order_by_episode_coverage = self._coverage
        self.plugin._scan_candidates(self.window, self.cloud)

        window = self.plugin._windows["66"]
        self.assertIsNone(window["best"], "不覆盖缺集的分享不该被记成 best")
        self.assertEqual(window["ranked"], [])
        self.assertEqual(window["missing"], [11, 12])
        self.assertEqual(self.submitted, [])

    def test_covering_share_wins(self):
        """能补缺集的资源要上位，哪怕评分更低、层级更高。"""
        self.plugin._search_cloud = lambda *a, **k: [
            make_candidate("整季 1-10 集", 135),
            make_candidate("11-12 集全", 45, tier=1.5, url="ed2k://|file|x"),
        ]
        self.plugin._order_by_episode_coverage = self._coverage
        self.plugin._scan_candidates(self.window, self.cloud)

        window = self.plugin._windows["66"]
        self.assertEqual(window["best"]["title"], "11-12 集全")

    def test_old_best_no_longer_alive_is_improved(self):
        """旧 best 被覆盖过滤剔除后要判 improved，别让排序键卡住不动。"""
        self.plugin._search_cloud = lambda *a, **k: [
            make_candidate("11-12 集全", 45, tier=1.5, url="ed2k://|file|x"),
        ]
        self.plugin._order_by_episode_coverage = self._coverage
        self.window["best"] = make_candidate("整季 1-10 集", 135)
        self.plugin._scan_candidates(self.window, self.cloud)

        window = self.plugin._windows["66"]
        self.assertEqual(window["best"]["title"], "11-12 集全",
                         "旧 best 已不在存活列表，应判为改进")

    def test_no_missing_releases_pt(self):
        """已经一集不缺就别继续拦 PT。"""
        self.plugin._missing = []
        self.plugin._search_cloud = lambda *a, **k: [make_candidate("整季", 135)]
        self.plugin._order_by_episode_coverage = self._coverage
        self.plugin._scan_candidates(self.window, self.cloud)

        self.assertNotIn("66", self.plugin._windows)
        self.assertIn("66", self.plugin._released)

    def test_movie_skips_coverage(self):
        """电影没有「集」的概念，覆盖过滤整段跳过。"""
        self.window["type"] = "电影"
        self.plugin._media_type = lambda _type: csp.MediaType.MOVIE
        self.plugin._search_cloud = lambda *a, **k: [make_candidate("电影 4K", 90)]
        called = []
        self.plugin._order_by_episode_coverage = (
            lambda items, season, missing: called.append(1) or items
        )
        self.plugin._scan_candidates(self.window, self.cloud)

        self.assertEqual(called, [], "电影不该走缺集覆盖过滤")
        self.assertEqual(self.plugin._windows["66"]["best"]["title"], "电影 4K")


class AutoUnlockMissingTest(unittest.TestCase):
    """缺集资源只能解锁/领取时，窗口内直接提交。"""

    def setUp(self):
        self.plugin = csp.CloudSubscribePatch()
        self.plugin._enabled = True
        self.plugin._notify = False
        self.plugin._dry_run = False
        self.plugin._instant_search = True
        self.plugin._auto_unlock_missing = True
        self.plugin._submit_policy = "best_at_expiry"
        self.plugin._share_budget = 5
        self.plugin._share_checked = {}
        self.plugin._windows = {}
        self.plugin._released = {}
        self.plugin._offline_tasks = {}
        self.plugin._lock = threading.RLock()
        self.plugin._persist = lambda: None
        self.plugin._trace = lambda *a, **k: None

        self.subscribe = types.SimpleNamespace(
            id=66, name="后会友期", type="电视剧", season=1, state="R",
        )
        self.cloud = MagicMock()
        self.plugin._get_subscribe = lambda sid: self.subscribe
        self.plugin._media_type = lambda _type: csp.MediaType.TV
        self.plugin._instant_missing_episodes = lambda _c, _s: [11, 12]
        self.plugin._verify_candidates = lambda _c, items: list(items)
        self.plugin._order_by_episode_coverage = lambda items, season, missing: items
        self.submitted = []
        self.plugin._submit_best = (
            lambda window, cloud: self.submitted.append(dict(window)) or True
        )
        self.window = {
            "sid": 66, "name": "后会友期", "type": "电视剧", "season": 1,
            "episodes": [11, 12], "start_at": 0.0, "expire_at": 9_999_999_999.0,
            "opened_by": "PT 种子", "best": None, "ranked": [], "searches": 0,
        }

    def _candidate(self, **kwargs):
        candidate = make_candidate(
            "11-12 集 ed2k", 45, tier=1.5, url="",
            **{k: v for k, v in kwargs.items() if k != "url"},
        )
        if "url" in kwargs:
            candidate["resource"]["url"] = kwargs["url"]
        return candidate

    def test_unlock_candidate_submits_even_before_expiry(self):
        """要花积分的缺集资源不该等到窗口到期。"""
        candidate = self._candidate()
        candidate["need_unlock"] = True
        candidate["unlock_points"] = 1
        self.plugin._search_cloud = lambda *a, **k: [candidate]

        self.plugin._scan_candidates(self.window, self.cloud)

        self.assertEqual(len(self.submitted), 1, "缺集资源应立刻提交")
        self.assertIn("66", self.plugin._windows, "提前提交不该关窗口")

    def test_plain_share_still_waits(self):
        """普通直链分享不加塞，仍按 submit_policy 走。"""
        self.plugin._search_cloud = lambda *a, **k: [make_candidate("11-12 集全", 80)]
        self.plugin._scan_candidates(self.window, self.cloud)

        self.assertEqual(self.submitted, [], "直链分享不该被提前提交")
        self.assertEqual(self.plugin._windows["66"]["best"]["title"], "11-12 集全")

    def test_switch_off_keeps_waiting(self):
        """开关关掉就退回原来的「等到期」行为。"""
        self.plugin._auto_unlock_missing = False
        candidate = self._candidate()
        candidate["need_unlock"] = True
        candidate["unlock_points"] = 1
        self.plugin._search_cloud = lambda *a, **k: [candidate]

        self.plugin._scan_candidates(self.window, self.cloud)

        self.assertEqual(self.submitted, [])

    def test_no_missing_does_not_unlock(self):
        """算不出缺集（电影/无集数）时不许乱花积分。"""
        self.plugin._media_type = lambda _type: csp.MediaType.MOVIE
        candidate = self._candidate()
        candidate["need_unlock"] = True
        candidate["unlock_points"] = 1
        self.plugin._search_cloud = lambda *a, **k: [candidate]

        self.plugin._scan_candidates(self.window, self.cloud)

        self.assertEqual(self.submitted, [], "不知道缺什么就不要解锁")

    def test_immediate_policy_still_works(self):
        """原本「立即提交」策略不能被新分支吃掉。"""
        self.plugin._submit_policy = "immediate"
        self.plugin._search_cloud = lambda *a, **k: [make_candidate("11-12 集全", 80)]

        self.plugin._scan_candidates(self.window, self.cloud)

        self.assertEqual(len(self.submitted), 1)


if __name__ == "__main__":
    unittest.main()


class ReadyOfflineAutoSubmitTest(unittest.TestCase):
    """已有离线链接（磁力/电驴）且确实有缺集时，不等等待窗口，直接提交。"""

    def setUp(self):
        self.plugin = csp.CloudSubscribePatch()
        self.plugin._enabled = True
        self.plugin._notify = False
        self.plugin._dry_run = False
        self.plugin._instant_search = True
        self.plugin._auto_unlock_missing = True
        self.plugin._offline_enabled = True
        self.plugin._submit_policy = "best_at_expiry"
        self.plugin._share_budget = 5
        self.plugin._share_checked = {}
        self.plugin._windows = {}
        self.plugin._released = {}
        self.plugin._offline_tasks = {}
        self.plugin._lock = __import__("threading").RLock()
        self.plugin._persist = lambda: None
        self.plugin._trace = lambda *a, **k: None
        subscribe = MagicMock()
        subscribe.state = "R"
        self.plugin._get_subscribe = lambda _sid: subscribe
        self.plugin._media_type = lambda _t: csp.MediaType.TV
        self.plugin._instant_missing_episodes = lambda _c, _s: [11, 12]
        self.plugin._verify_candidates = lambda _c, items: items
        self.plugin._submit_best = MagicMock(return_value=True)
        self.ed2k = ("ed2k://|file|缺集 11.mkv|100|"
                     + "03E23E72BA6C6AFFFD16E102D47A100F" + "|/")

    def _window(self):
        return {"sid": 66, "name": "测试剧", "type": "电视剧", "season": 1,
                "episodes": [11, 12], "start_at": 0.0,
                "expire_at": 9_999_999_999.0, "searches": 0}

    def test_ready_offline_submits_before_expiry(self):
        candidate = make_candidate("缺集 11", 85, tier=1.5, url=self.ed2k)
        self.plugin._search_cloud = lambda _c, _s, _w: [candidate]
        self.plugin._scan_candidates(self._window(), MagicMock())
        self.plugin._submit_best.assert_called_once()

    def test_share_candidate_still_waits(self):
        candidate = make_candidate("整季", 50, tier=0, url="https://115.com/s/x")
        self.plugin._search_cloud = lambda _c, _s, _w: [candidate]
        self.plugin._scan_candidates(self._window(), MagicMock())
        self.plugin._submit_best.assert_not_called()

    def test_switch_off_keeps_waiting(self):
        self.plugin._auto_unlock_missing = False
        candidate = make_candidate("缺集 11", 85, tier=1.5, url=self.ed2k)
        self.plugin._search_cloud = lambda _c, _s, _w: [candidate]
        self.plugin._scan_candidates(self._window(), MagicMock())
        self.plugin._submit_best.assert_not_called()

    def test_ready_offline_submits_even_when_unchanged(self):
        """best 一直是同一条（improved=False）也必须提交，不能永远干等。"""
        candidate = make_candidate("缺集 11", 85, tier=1.5, url=self.ed2k)
        window = self._window()
        window["best"] = candidate
        window["ranked"] = [candidate]
        self.plugin._search_cloud = lambda _c, _s, _w: [candidate]
        self.plugin._scan_candidates(window, MagicMock())
        self.plugin._submit_best.assert_called_once()
