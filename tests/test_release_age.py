"""上映时间闸门：老片即时转存、新片转等待窗口的单元测试。"""
import sys
import types
import unittest
from datetime import datetime, timedelta
from unittest.mock import MagicMock

from tests.test_instant_search import csp, make_candidate


def _days_ago(n):
    return (datetime.now() - timedelta(days=n)).strftime("%Y-%m-%d")


class ReleaseAgeTest(unittest.TestCase):
    def setUp(self):
        self.plugin = csp.CloudSubscribePatch()
        self.plugin._release_age_gate = True
        self.plugin._new_release_days = 90
        self.plugin._wait_hours = 24.0
        self.plugin._notify = False
        self.plugin._windows = {}
        self.plugin._released = {}
        self.plugin._instant_tasks = {}
        self.plugin._lock = __import__("threading").RLock()
        self.plugin._persist = lambda: None
        self.plugin._trace = lambda *a, **k: None
        self.subscribe = types.SimpleNamespace(
            id=12, name="测试片", type="电影", release_date="",
        )

    def test_old_movie_not_new(self):
        """上映超过阈值的老片 → 不是新片。"""
        is_new, age = self.plugin._is_new_release(
            self.subscribe, _days_ago(200)
        )
        self.assertFalse(is_new)
        self.assertGreaterEqual(age, 199)

    def test_new_movie_is_new(self):
        """上映未到阈值的新片 → 是新片。"""
        is_new, age = self.plugin._is_new_release(
            self.subscribe, _days_ago(10)
        )
        self.assertTrue(is_new)
        self.assertLessEqual(age, 10)

    def test_gate_off_never_new(self):
        """闸门关掉后，什么都不拦，一律立即转存。"""
        self.plugin._release_age_gate = False
        is_new, age = self.plugin._is_new_release(
            self.subscribe, _days_ago(1)
        )
        self.assertFalse(is_new)

    def test_no_date_treated_as_old(self):
        """拿不到上映日期 → 按老片处理，避免把补片卡进等待窗口。"""
        is_new, age = self.plugin._is_new_release(self.subscribe, "")
        self.assertFalse(is_new)
        self.assertIsNone(age)

    def test_release_date_from_subscribe_fallback(self):
        """事件 payload 没给日期时，退回订阅卡自身的 release_date。"""
        self.subscribe.release_date = _days_ago(5)
        is_new, age = self.plugin._is_new_release(self.subscribe, "")
        self.assertTrue(is_new)

    def test_partial_date_formats(self):
        """YYYY-MM / YYYY 两种残缺格式也能解析。"""
        now = datetime.now()
        # YYYY-MM 解析成当月 1 号，距今应是很新的
        is_new, age = self.plugin._is_new_release(
            self.subscribe, now.strftime("%Y-%m")
        )
        self.assertTrue(is_new)
        self.assertIsNotNone(age)
        # YYYY 解析成当年 1 月 1 号 —— 只要能算出天数即可，是否新片取决于当前月份
        is_new, age = self.plugin._is_new_release(
            self.subscribe, now.strftime("%Y")
        )
        self.assertIsNotNone(age, "YYYY 也应能解析出天数")

    def test_invalid_date_treated_as_old(self):
        """乱日期按老片处理，不抛异常。"""
        is_new, age = self.plugin._is_new_release(self.subscribe, "not-a-date")
        self.assertFalse(is_new)
        self.assertIsNone(age)


class NewReleaseToWindowTest(unittest.TestCase):
    """新片即时命中后转成等待窗口，而不是立即提交。"""

    def setUp(self):
        self.plugin = csp.CloudSubscribePatch()
        self.plugin._enabled = True
        self.plugin._dry_run = False
        self.plugin._instant_search = True
        self.plugin._notify = False
        self.plugin._release_age_gate = True
        self.plugin._new_release_days = 90
        self.plugin._wait_hours = 24.0
        self.plugin._share_budget = 5
        self.plugin._share_checked = {}
        self.plugin._windows = {}
        self.plugin._released = {}
        self.plugin._instant_tasks = {}
        self.plugin._offline_tasks = {}
        import threading
        self.plugin._lock = threading.RLock()
        self.plugin._persist = lambda: None
        self.plugin._trace = lambda *a, **k: None
        self.subscribe = types.SimpleNamespace(
            id=12, name="新片", type="电影", season=1, state="N",
            release_date="",
        )
        self.cloud = MagicMock()
        self.cloud.get_state.return_value = True
        self.plugin._cloud_plugin = lambda: self.cloud
        self.plugin._get_subscribe = lambda sid: self.subscribe
        self.plugin._media_type = lambda _t: csp.MediaType.MOVIE
        self.plugin._instant_missing_episodes = lambda _c, _s: None
        self.plugin._is_new_release = lambda _s, _d: (True, 10)
        self.plugin._verify_candidates = lambda _c, items: list(items)
        self.plugin._search_cloud = lambda *a, **k: [
            make_candidate("新片 4K WEB-DL", 100, url="https://115.com/s/new"),
        ]
        self.submitted = []
        self.plugin._submit_worker = (
            lambda window, cloud, ranked, name, sid:
            self.submitted.append(sid)
        )

    def test_new_goes_to_window_not_submit(self):
        self.plugin._instant_worker(12, _days_ago(10))
        self.assertEqual(self.submitted, [], "新片不应立即提交")
        self.assertIn("12", self.plugin._windows)
        window = self.plugin._windows["12"]
        self.assertEqual(window["best"]["title"], "新片 4K WEB-DL")
        self.assertGreater(window["expire_at"], window["start_at"])

    def test_old_submits_immediately(self):
        self.plugin._is_new_release = lambda _s, _d: (False, 200)
        self.plugin._instant_worker(12, _days_ago(200))
        self.assertEqual(self.submitted, [12], "老片应立即提交")
        self.assertEqual(self.plugin._windows, {}, "老片不应开窗口")

    def test_existing_window_not_overwritten(self):
        self.plugin._windows["12"] = {
            "sid": 12, "expire_at": 9_999_999_999.0, "best": None,
        }
        self.plugin._instant_worker(12, _days_ago(10))
        self.assertIsNone(self.plugin._windows["12"]["best"], "不该覆盖已有窗口")


if __name__ == "__main__":
    unittest.main()
