"""离线卡死/失败黑名单的桩测试。

覆盖：离线失败或卡死在 0% 的链接进黑名单（按 info_hash 持久化），
之后不再被选为候选、不再重复提交；`_submit_offline` 遇到 115 上已有的
老任务直接判卡死并拉黑删除，不再吃「任务已存在」的假成功。

运行：python3 -m unittest tests.test_offline_blacklist -v
"""

import time
import unittest
from unittest.mock import MagicMock

from tests.test_instant_search import csp, make_candidate

MAGNET = "magnet:?xt=urn:btih:" + "C" * 40
HASH = "C" * 40


def offline_candidate(url=MAGNET, score=80):
    item = make_candidate("磁力 4K", score, tier=1.5, url=url)
    item["tier_text"] = "磁力/电驴离线"
    return item


class BlacklistBase(unittest.TestCase):
    def setUp(self):
        self.plugin = csp.CloudSubscribePatch()
        self.plugin._enabled = True
        self.plugin._notify = False
        self.plugin._dry_run = False
        self.plugin._offline_enabled = True
        self.plugin._offline_staging_path = "/离线中转"
        self.plugin._offline_tasks = {}
        self.plugin._offline_failed = {}
        self.plugin._windows = {}
        self.plugin._released = {}
        self.plugin._event_trace = []
        self.plugin._persist = lambda: None


class BlockedReasonTest(BlacklistBase):
    def test_block_and_lookup(self):
        self.plugin._block_offline(MAGNET, "测试片", "卡在 0%")
        reason = self.plugin._offline_blocked_reason(MAGNET)
        self.assertIn("卡在 0%", reason)
        self.assertIsNotNone(self.plugin._offline_failed.get(HASH))

    def test_different_magnet_not_blocked(self):
        self.plugin._block_offline(MAGNET, "测试片", "卡在 0%")
        other = "magnet:?xt=urn:btih:" + "D" * 40
        self.assertEqual(self.plugin._offline_blocked_reason(other), "")

    def test_expired_entry_is_cleared(self):
        self.plugin._offline_failed[HASH] = {
            "hash": HASH, "title": "测试片", "reason": "卡在 0%",
            "until": time.time() - 10,
        }
        self.assertEqual(self.plugin._offline_blocked_reason(MAGNET), "")
        self.assertNotIn(HASH, self.plugin._offline_failed)

    def test_block_writes_upstream_blacklist(self):
        cloud = MagicMock()
        self.plugin._block_offline(MAGNET, "测试片", "卡在 0%", cloud)
        cloud._sync_handler._add_offline_blacklist.assert_called_once()
        args, _kwargs = cloud._sync_handler._add_offline_blacklist.call_args
        self.assertEqual(args[0], MAGNET)
        self.assertIn("卡在 0%", args[1])


class ScoreSkipsBlockedTest(BlacklistBase):
    def test_blocked_offline_candidate_dropped(self):
        self.plugin._block_offline(MAGNET, "测试片", "卡在 0%")
        scored = self.plugin._score_candidate(
            "juying", {"title": "磁力 4K", "url": MAGNET, "resource_type": "magnet"}
        )
        self.assertIsNone(scored)

    def test_unblocked_offline_candidate_kept(self):
        scored = self.plugin._score_candidate(
            "juying", {"title": "磁力 4K", "url": MAGNET, "resource_type": "magnet"}
        )
        self.assertIsNotNone(scored)

    def test_deferred_candidate_without_url_still_scored(self):
        """待解锁/延迟解析的候选此刻没有 url，黑名单查不到它，应正常保留。"""
        item = {
            "title": "磁力 4K", "url": "",
            "resource_type": "magnet",
            "provider_data": {"resource_id": "123"},
        }
        self.assertIsNotNone(self.plugin._score_candidate("juying", item))


class SubmitOfflineBlacklistTest(BlacklistBase):
    def setUp(self):
        super().setUp()
        self.offline = MagicMock()
        self.offline.add_offline_download.return_value = True
        self.tasks = MagicMock()
        self.tasks.get_offline_task_list_snapshot.return_value = {"tasks": []}
        self.cloud = MagicMock()
        self.cloud._sync_handler._offline_download = self.offline
        self.cloud._sync_handler._offline_tasks = self.tasks
        self.cloud._sync_handler._cloud_transfer_path = "/待整理"

    def test_blocked_link_not_resubmitted(self):
        self.plugin._block_offline(MAGNET, "测试片", "卡在 0%")
        ok, detail = self.plugin._submit_offline(
            self.cloud, 12, {}, offline_candidate(), {"url": MAGNET}, "测试片",
        )
        self.assertFalse(ok)
        self.assertIn("此前离线失败过", detail)
        self.offline.add_offline_download.assert_not_called()
        self.assertEqual(self.plugin._offline_tasks, {})

    def test_existing_stalled_task_is_blacklisted_and_deleted(self):
        """115 上已有同 hash 的 0% 老任务：判卡死、拉黑、删任务，不再提交。"""
        self.tasks.get_offline_task_list_snapshot.return_value = {"tasks": [{
            "id": HASH, "name": "How to rob a bank", "percent": 0,
            "completed": False, "failed": False,
            "add_time": time.time() - 3 * 3600,
            "status_text": "处理中",
        }]}
        ok, detail = self.plugin._submit_offline(
            self.cloud, 12, {}, offline_candidate(), {"url": MAGNET}, "测试片",
        )
        self.assertFalse(ok)
        self.assertIn("卡死", detail)
        self.offline.add_offline_download.assert_not_called()
        self.assertIn(HASH, self.plugin._offline_failed)
        self.tasks.delete_offline_task.assert_called_once_with(HASH)
        self.assertEqual(self.plugin._offline_tasks, {})

    def test_recent_existing_task_is_not_blacklisted(self):
        """刚提交不久（在宽限期内）的已有任务不算卡死，正常重复提交由上游去重。"""
        self.tasks.get_offline_task_list_snapshot.return_value = {"tasks": [{
            "id": HASH, "name": "How to rob a bank", "percent": 0,
            "completed": False, "failed": False,
            "add_time": time.time() - 60,
        }]}
        ok, detail = self.plugin._submit_offline(
            self.cloud, 12, {}, offline_candidate(), {"url": MAGNET}, "测试片",
        )
        self.assertTrue(ok, detail)
        self.assertNotIn(HASH, self.plugin._offline_failed)
        self.tasks.delete_offline_task.assert_not_called()

    def test_completed_existing_task_not_blacklisted(self):
        self.tasks.get_offline_task_list_snapshot.return_value = {"tasks": [{
            "id": HASH, "name": "How to rob a bank", "percent": 100,
            "completed": True, "failed": False,
            "add_time": time.time() - 3 * 3600,
        }]}
        ok, detail = self.plugin._submit_offline(
            self.cloud, 12, {}, offline_candidate(), {"url": MAGNET}, "测试片",
        )
        self.assertTrue(ok, detail)
        self.assertNotIn(HASH, self.plugin._offline_failed)


class CheckOfflineStallTest(BlacklistBase):
    def _make_cloud(self, snapshot):
        tasks = MagicMock()
        tasks.get_offline_task_list_snapshot.return_value = snapshot
        cloud = MagicMock()
        cloud._sync_handler._offline_tasks = tasks
        return cloud, tasks

    def test_stalled_zero_percent_blacklisted_and_deleted(self):
        cloud, tasks = self._make_cloud({"tasks": [{
            "id": HASH, "name": "磁力 4K", "percent": 0.0,
            "completed": False, "failed": False,
            "add_time": time.time() - 2 * 3600,
            "status_text": "处理中",
        }]})
        dropped = []
        self.plugin._drop_offline = lambda key, notify_text="": dropped.append((key, notify_text))
        key = "offline:" + HASH + ":12"
        record = {"sid": 12, "name": "测试片", "title": "磁力 4K", "url": MAGNET,
                  "hash": HASH, "upstream": "/待整理"}
        self.plugin._check_offline_task(cloud, key, record)
        self.assertIn(HASH, self.plugin._offline_failed)
        tasks.delete_offline_task.assert_called_once_with(HASH)
        self.assertEqual(len(dropped), 1)
        self.assertIn("0%", dropped[0][1])

    def test_fresh_zero_percent_keeps_waiting(self):
        cloud, tasks = self._make_cloud({"tasks": [{
            "id": HASH, "name": "磁力 4K", "percent": 0.0,
            "completed": False, "failed": False,
            "add_time": time.time() - 60,
        }]})
        rescheduled = []
        self.plugin._reschedule_offline = lambda key, record, now=None: rescheduled.append(key)
        self.plugin._drop_offline = lambda *a, **k: self.fail("不该放弃")
        key = "offline:" + HASH + ":12"
        record = {"sid": 12, "name": "测试片", "title": "磁力 4K", "url": MAGNET,
                  "hash": HASH, "upstream": "/待整理"}
        self.plugin._check_offline_task(cloud, key, record)
        self.assertNotIn(HASH, self.plugin._offline_failed)
        tasks.delete_offline_task.assert_not_called()
        self.assertEqual(rescheduled, [key])


if __name__ == "__main__":
    unittest.main()
