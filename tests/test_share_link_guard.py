"""离线分支拿到网盘分享链接时的分流护栏。

真机踩过的坑：dian115 的「离线型分享」标成 magnet/ed2k，免费领取后
吐出的却是 `https://115.com/s/xxxx` 这种分享页链接；补丁照老类型把它
丢进 `add_offline_download`，上游 `drive/p115/offline.py` 判
「ED2K/Magnet 链接格式无效」，白烧一次接口、缺集还是补不上。

运行：python3 -m unittest tests.test_share_link_guard -v
"""

import unittest
from unittest.mock import MagicMock

from tests.test_instant_search import csp, make_candidate

SHARE_URL = "https://115.com/s/sw1abc?password=abcd"


class LinkTypeTest(unittest.TestCase):
    def test_ed2k_detected(self):
        url = "ed2k://|file|x.mkv|1024|" + "B" * 32 + "|/"
        self.assertEqual(csp.CloudSubscribePatch._link_resource_type(url), "ed2k")

    def test_magnet_detected(self):
        url = "magnet:?xt=urn:btih:" + "A" * 40
        self.assertEqual(csp.CloudSubscribePatch._link_resource_type(url), "magnet")

    def test_115_share_detected(self):
        self.assertEqual(csp.CloudSubscribePatch._link_resource_type(SHARE_URL), "115")
        self.assertEqual(
            csp.CloudSubscribePatch._link_resource_type(
                "https://115cdn.com/s/sw1abc?password=abcd"),
            "115",
        )

    def test_unknown_host(self):
        self.assertEqual(csp.CloudSubscribePatch._link_resource_type(
            "https://example.com/a.mkv"), "")

    def test_is_offline_link(self):
        plugin = csp.CloudSubscribePatch
        self.assertTrue(plugin._is_offline_link("magnet:?xt=urn:btih:" + "A" * 40))
        self.assertTrue(plugin._is_offline_link(
            "ed2k://|file|x.mkv|1024|" + "B" * 32 + "|/"))
        self.assertFalse(plugin._is_offline_link(SHARE_URL))


class RetagTest(unittest.TestCase):
    def test_share_url_overrides_declared_magnet(self):
        """候选声明是 magnet，解锁拿到 115 分享链接时必须改回 115。"""
        plugin = csp.CloudSubscribePatch()
        resource = {"url": SHARE_URL, "resource_type": "magnet", "tier": 1.5}
        plugin._retag_resource(resource, SHARE_URL)
        self.assertEqual(resource["resource_type"], "115")
        self.assertNotIn("tier", resource, "档位缓存要清掉，交给 _candidate_tier 重算")
        self.assertEqual(plugin._candidate_tier(resource), 0.0,
                         "分享直链该落回 0 档，不再占离线档")

    def test_unknown_link_keeps_original_type(self):
        plugin = csp.CloudSubscribePatch()
        resource = {"resource_type": "magnet"}
        plugin._retag_resource(resource, "https://example.com/x")
        self.assertEqual(resource["resource_type"], "magnet")

    def test_unlock_retags_result(self):
        """`_unlock_resource` 拿到分享链接就该当场改类型。"""
        plugin = csp.CloudSubscribePatch()
        plugin._trace = lambda *a, **k: None
        handler = MagicMock()
        handler.can_unlock.return_value = True
        handler.unlock_resource.return_value = {"url": SHARE_URL}
        cloud = MagicMock()
        cloud._search_handler = handler
        best = make_candidate("缺集 11", 85, tier=1.5,
                              url="", episodes=[11])
        best["resource"]["resource_type"] = "magnet"
        best["need_unlock"] = True

        result = plugin._unlock_resource(cloud, best, "测试剧", free=False)

        self.assertIsNotNone(result)
        self.assertEqual(result["resource_type"], "115")
        self.assertEqual(result["url"], SHARE_URL)


class SubmitOfflineGuardTest(unittest.TestCase):
    def setUp(self):
        self.plugin = csp.CloudSubscribePatch()
        self.plugin._offline_tasks = {}
        self.plugin._persist = lambda: None
        self.offline = MagicMock()
        self.offline.add_offline_download.return_value = True
        self.cloud = MagicMock()
        self.cloud._sync_handler._offline_download = self.offline

    def test_share_link_rejected(self):
        ok, detail = self.plugin._submit_offline(
            self.cloud, 12, {}, make_candidate("缺集 11", 85),
            {"url": SHARE_URL}, "测试剧",
        )
        self.assertFalse(ok)
        self.assertIn("分享链接", detail)
        self.offline.add_offline_download.assert_not_called()
        self.assertEqual(self.plugin._offline_tasks, {})


class OfflineBranchFallsBackToTransferTest(unittest.TestCase):
    def setUp(self):
        self.plugin = csp.CloudSubscribePatch()
        self.plugin._enabled = True
        self.plugin._notify = False
        self.plugin._offline_enabled = True
        self.plugin._windows = {"12": {"sid": 12, "name": "测试剧",
                                       "expire_at": 9_999_999_999.0}}
        self.plugin._released = {}
        self.plugin._persist = lambda: None
        self.plugin._trace = lambda *a, **k: None
        self.plugin._acquire_gate = lambda _k: True
        self.plugin._release_gate = lambda _k: None
        self.plugin._share_transfer_service = lambda _c: None
        self.plugin._upstream_handles_new_subscribes = lambda _c: False
        self.plugin._submit_offline = MagicMock(return_value=(False, "不该走到这里"))
        self.transferred = []
        self.plugin._transfer_and_confirm = (
            lambda cloud, sid, resource, name:
            self.transferred.append(dict(resource)) or (True, "已转存 1 个文件")
        )
        self.cloud = MagicMock()

    def _candidate(self):
        item = make_candidate("缺集 11", 85, tier=1.5, url="", episodes=[11])
        item["need_access"] = True
        item["resource"]["resource_type"] = "magnet"
        return item

    def _claim(self, *_a, **_k):
        resource = dict(self._candidate()["resource"])
        resource.update(url=SHARE_URL, need_access=False, need_unlock=False,
                        is_unlocked=True)
        self.plugin._retag_resource(resource, SHARE_URL)
        return resource

    def test_share_link_from_claim_goes_to_transfer(self):
        """离线分支领取到分享链接时，当场改走转存而不是丢给离线下载。"""
        self.plugin._claim_free_resource = self._claim
        self.plugin._submit_worker(
            {"sid": 12, "name": "测试剧", "expire_at": 9_999_999_999.0},
            self.cloud, [self._candidate()], "测试剧", 12,
        )
        self.plugin._submit_offline.assert_not_called()
        self.assertEqual(len(self.transferred), 1)
        self.assertEqual(self.transferred[0]["url"], SHARE_URL)
        self.assertIn("12", self.plugin._released, "成功转存后必须记放行期")
        self.assertEqual(self.plugin._windows, {}, "窗口该关掉")

    def test_failed_transfer_keeps_window(self):
        self.plugin._claim_free_resource = self._claim
        self.plugin._transfer_and_confirm = (
            lambda *a, **k: (False, "分享链接已失效"))
        self.plugin._submit_worker(
            {"sid": 12, "name": "测试剧", "expire_at": 9_999_999_999.0},
            self.cloud, [self._candidate()], "测试剧", 12,
        )
        self.plugin._submit_offline.assert_not_called()
        self.assertIn("12", self.plugin._windows, "没成就继续等，窗口不能关")
        self.assertNotIn("12", self.plugin._released)


if __name__ == "__main__":
    unittest.main()


class OfflineLinkNotCheckedTest(unittest.TestCase):
    """磁力/电驴不能拿去查分享状态：115 只回「无效的 ED2K 或 Magnet 链接」。"""

    def setUp(self):
        self.plugin = csp.CloudSubscribePatch()
        self.plugin._share_budget = 5
        self.service = MagicMock()
        self.service.check_share_status.return_value = MagicMock(
            is_valid=False, status_text="无效的 ED2K 或 Magnet 链接")
        self.cloud = MagicMock()
        self.plugin._share_transfer_service = lambda _c: self.service

    def _ed2k(self):
        return ("ed2k://|file|后会友期 S01E11.mkv|1351800998|"
                + "03E23E72BA6C6AFFFD16E102D47A100F" + "|/")

    def test_verify_candidates_keeps_ed2k(self):
        alive = self.plugin._verify_candidates(
            self.cloud, [make_candidate("缺集 11", 85, tier=1.5, url=self._ed2k())])
        self.assertEqual(len(alive), 1, "电驴候选不该被分享状态接口判死")
        self.service.check_share_status.assert_not_called()

    def test_verify_candidates_still_checks_share(self):
        """真分享链接照旧校验，别把该查的也放过了。"""
        self.service.check_share_status.return_value = MagicMock(
            is_valid=True, status_text="")
        self.plugin._verify_candidates(
            self.cloud, [make_candidate("整季", 50, tier=0, url=SHARE_URL)])
        self.service.check_share_status.assert_called_once()

    def test_best_dead_skips_ed2k(self):
        best = make_candidate("缺集 11", 85, tier=1.5, url=self._ed2k())
        self.assertFalse(self.plugin._is_best_dead(self.cloud, best))
        self.service.check_share_status.assert_not_called()

    def test_submit_worker_does_not_check_offline_link(self):
        self.plugin._notify = False
        self.plugin._acquire_gate = lambda _k: True
        self.plugin._release_gate = lambda _k: None
        self.plugin._mark_released = MagicMock()
        self.plugin._submit_offline = MagicMock(return_value=(True, "已提交"))
        candidate = make_candidate("缺集 11", 85, tier=1.5, url=self._ed2k())
        self.plugin._submit_worker(
            {"sid": 12, "name": "测试剧", "expire_at": 9_999_999_999.0},
            self.cloud, [candidate], "测试剧", 12,
        )
        self.service.check_share_status.assert_not_called()
        self.plugin._submit_offline.assert_called_once()


class MultiOfflineLinksTest(unittest.TestCase):
    """一条候选带一串 ed2k（dian115 离线型分享）要逐条提交，不能整块塞。"""

    ED2K_A = ("ed2k://|file|后会友期 S01E11.mkv|1351800998|"
              + "03E23E72BA6C6AFFFD16E102D47A100F" + "|/")
    ED2K_B = ("ed2k://|file|后会友期 S01E12.mkv|1075366006|"
              + "381219A9BFFB86C8188A58DC125ABF98" + "|/")

    def setUp(self):
        self.plugin = csp.CloudSubscribePatch()
        self.plugin._offline_staging_path = "/离线中转"
        self.plugin._offline_tasks = {}
        self.plugin._lock = __import__("threading").RLock()
        self.plugin._persist = lambda: None
        self.service = MagicMock()
        self.service.add_offline_download.return_value = True
        self.cloud = MagicMock()
        self.cloud._sync_handler._offline_download = self.service
        self.window = {"sid": 9, "name": "测试剧", "season": 1,
                       "episodes": [11, 12], "type": "电视剧"}

    def test_split_links(self):
        blob = self.ED2K_A + "\n" + self.ED2K_B + "\n"
        self.assertEqual(
            csp.CloudSubscribePatch._split_offline_links(blob),
            [self.ED2K_A, self.ED2K_B],
        )
        self.assertEqual(csp.CloudSubscribePatch._split_offline_links(""), [])
        self.assertEqual(
            csp.CloudSubscribePatch._split_offline_links("https://115.com/s/x"), [])

    def test_each_link_submitted_separately(self):
        blob = self.ED2K_A + "\n" + self.ED2K_B
        ok, detail = self.plugin._submit_offline(
            self.cloud, 9, self.window,
            {"title": "后会友期 S01"}, {"url": blob}, "测试剧",
        )
        self.assertTrue(ok, detail)
        assert self.service.add_offline_download.call_count == 2
        calls = [c.args[0] for c in self.service.add_offline_download.call_args_list]
        self.assertEqual(calls, [self.ED2K_A, self.ED2K_B])
        assert len(self.plugin._offline_tasks) == 2
        assert "2 条" in detail

    def test_partial_accept_reports(self):
        self.service.add_offline_download.side_effect = [True, False]
        ok, _ = self.plugin._submit_offline(
            self.cloud, 9, self.window, {"title": "x"},
            {"url": self.ED2K_A + "\n" + self.ED2K_B}, "测试剧",
        )
        self.assertTrue(ok)
        assert len(self.plugin._offline_tasks) == 1


class OfflineFileOwnershipTest(unittest.TestCase):
    """多任务共用中转目录时，只搬自己的文件。"""

    ED2K_A = ("ed2k://|file|后会友期 S01E11.mkv|1351800998|"
              + "03E23E72BA6C6AFFFD16E102D47A100F" + "|/")
    ED2K_B = ("ed2k://|file|后会友期 S01E12.mkv|1075366006|"
              + "381219A9BFFB86C8188A58DC125ABF98" + "|/")

    def test_link_name_parsed(self):
        self.assertEqual(
            csp.CloudSubscribePatch._offline_link_name(self.ED2K_A),
            "后会友期 S01E11.mkv",
        )
        self.assertEqual(csp.CloudSubscribePatch._offline_link_name(""), "")
        magnet = "magnet:?xt=urn:btih:" + "A" * 40 + "&dn=%E6%B5%8B%E8%AF%95.mkv"
        self.assertEqual(
            csp.CloudSubscribePatch._offline_link_name(magnet), "测试.mkv")

    def test_only_own_file_moved(self):
        plugin = csp.CloudSubscribePatch()
        plugin._offline_tasks = {
            "offline:AAA:9": {"pending_key": "offline:AAA:9",
                              "file_name": "后会友期 S01E11.mkv"},
            "offline:BBB:9": {"pending_key": "offline:BBB:9",
                              "file_name": "后会友期 S01E12.mkv"},
        }
        record = plugin._offline_tasks["offline:BBB:9"]

        def fake(name):
            item = MagicMock()
            item.name = name
            item.is_directory = False
            return item

        files = [fake("后会友期 S01E11.mkv"), fake("后会友期 S01E12.mkv")]
        videos = plugin._offline_videos(files)
        own = str(record.get("file_name") or "").strip()
        own_stem = own.rsplit(".", 1)[0].lower()
        videos = [
            item for item in videos
            if str(item.name).lower() == own.lower()
            or str(item.name).rsplit(".", 1)[0].lower() == own_stem
        ]
        videos = [i for i in videos if not plugin._offline_claimed(record, i.name)]
        self.assertEqual([i.name for i in videos], ["后会友期 S01E12.mkv"])


class EpisodeFromNameTest(unittest.TestCase):
    def test_patterns(self):
        P = csp.CloudSubscribePatch
        cases = {
            "后会友期 (2026) - S01E11 - 1080P.WEB-DL.mp4": 11,
            "后会友期.S01E12.mkv": 12,
            "第13集.mp4": 13,
            "EP14.mkv": 14,
            "E15.mp4": 15,
            "S01E16": 16,
            "后会友期.mp4": 0,
            "": 0,
        }
        for name, expected in cases.items():
            self.assertEqual(P._episode_from_name(name), expected, name)


class OfflineLibraryFallbackTest(unittest.TestCase):
    """文件被整理进媒体库后，离线任务要能收尾，不能一直报「还没有视频文件」。"""

    def setUp(self):
        self.plugin = csp.CloudSubscribePatch()
        self.plugin._offline_tasks = {}
        self.plugin._lock = __import__("threading").RLock()
        self.plugin._persist = lambda: None
        self.plugin._dry_run = False
        self.plugin._notify = False
        self.plugin._get_subscribe = lambda sid: MagicMock(name="sub", season=1)
        self.plugin._confirm_subscribe_progress = MagicMock()
        self.cloud = MagicMock()
        self.cloud._sync_handler._subscribe_mediainfo = MagicMock(return_value=MagicMock())
        self.cloud._library_episodes = MagicMock(return_value=[1, 2, 11])
        self.cloud._sync_handler._cloud_query = MagicMock()
        self.cloud._sync_handler._cloud_query.list_offline_task_files.return_value = []
        self.cloud._sync_handler._cloud_query.list_files_recursive.return_value = []
        self.cloud._sync_handler._cloud_mutations = MagicMock()

    def test_episode_in_library_counts_done(self):
        record = {"sid": 66, "file_name": "后会友期 S01E11.mkv", "episode": 11,
                  "season": 1, "title": "后会友期 S01E11", "staging": "/离线中转",
                  "upstream": "/待整理", "media_type": "电视剧"}
        self.assertTrue(self.plugin._offline_episode_in_library(self.cloud, record))
        moved, detail = self.plugin._relocate_offline(
            self.cloud, record, {"completed": True})
        self.assertTrue(moved, detail)
        assert "媒体库" in detail

    def test_episode_not_in_library_keeps_waiting(self):
        record = {"sid": 66, "file_name": "后会友期 S01E12.mkv", "episode": 12,
                  "season": 1, "title": "后会友期 S01E12", "staging": "/离线中转",
                  "upstream": "/待整理", "media_type": "电视剧"}
        self.assertFalse(self.plugin._offline_episode_in_library(self.cloud, record))
        moved, detail = self.plugin._relocate_offline(
            self.cloud, record, {"completed": True})
        self.assertFalse(moved)
        self.assertIn("还没有视频文件", detail)


class OfflineMediaDirFallbackTest(unittest.TestCase):
    """媒体服务器还没扫到，但文件已经在网盘媒体库目录里，也要按入库处理。"""

    def setUp(self):
        self.plugin = csp.CloudSubscribePatch()
        self.plugin._offline_tasks = {}
        self.plugin._lock = __import__("threading").RLock()
        self.plugin._persist = lambda: None
        self.plugin._get_subscribe = lambda sid: MagicMock(name="sub", season=1)
        self.cloud = MagicMock()
        handler = self.cloud._sync_handler
        handler._subscribe_mediainfo = MagicMock(return_value=MagicMock())
        handler._CLOUD_MEDIA_ROOT = "/新影视库"
        handler._platform_target = MagicMock(
            return_value=("/新影视库/电视剧/综艺/后会友期 (2026)/Season 1", "x.mp4")
        )
        self.cloud._library_episodes = MagicMock(return_value=[1, 2, 3])

    def test_episode_on_disk_counts_done(self):
        item = MagicMock()
        item.name = "后会友期.2026.S01E11.1080p.mp4"
        self.cloud._sync_handler._cloud_query.list_files_recursive.return_value = [item]
        record = {"sid": 66, "file_name": "后会友期 (2026) - S01E11.mp4",
                  "episode": 11, "season": 1, "title": "后会友期 S01E11"}
        self.assertTrue(self.plugin._offline_episode_in_library(self.cloud, record))

    def test_other_episode_on_disk_not_counted(self):
        item = MagicMock()
        item.name = "后会友期.2026.S01E10.1080p.mp4"
        self.cloud._sync_handler._cloud_query.list_files_recursive.return_value = [item]
        record = {"sid": 66, "file_name": "后会友期 (2026) - S01E12.mp4",
                  "episode": 12, "season": 1, "title": "后会友期 S01E12"}
        self.assertFalse(self.plugin._offline_episode_in_library(self.cloud, record))

    def test_episode_name_beats_stale_record(self):
        """老记录把 episode 记成窗口缺集，文件名能认出集数时以文件名为准。"""
        record = {"sid": 66, "file_name": "后会友期 (2026) - S01E11.mp4",
                  "episode": 12, "season": 1, "title": "后会友期 S01E11"}
        self.assertEqual(
            self.plugin._episode_from_name(str(record["file_name"])), 11
        )


class TransferHistoryFallbackTest(unittest.TestCase):
    """整理历史里已有该集时按入库处理（媒体库根配错也能收尾）。"""

    def test_history_hit_counts_done(self):
        plugin = csp.CloudSubscribePatch()
        plugin._get_subscribe = lambda sid: MagicMock(name="后会友期", season=1)
        row = MagicMock(status=True, episodes="E11", dest="/新影视库/x/S01E11.mp4", src="")
        with unittest.mock.patch.object(
                plugin, "_offline_episode_in_history", return_value=True):
            cloud = MagicMock()
            cloud._sync_handler._subscribe_mediainfo = MagicMock(return_value=MagicMock())
            cloud._library_episodes = MagicMock(return_value=[1, 2])
            record = {"sid": 66, "file_name": "后会友期 S01E11.mp4", "episode": 11,
                      "season": 1, "title": "后会友期 S01E11", "name": "后会友期"}
            self.assertTrue(plugin._offline_episode_in_library(cloud, record))


class OrganizedEpisodesTest(unittest.TestCase):
    """整理历史里 move 过的集要算进已有集数，别再当缺集。"""

    def test_move_records_counted(self):
        plugin = csp.CloudSubscribePatch()
        row = MagicMock(status=True, mode="move", seasons="S01",
                        dest="/新影视库/x/后会友期 S01E11.mp4")
        row2 = MagicMock(status=True, mode="copy", seasons="S01",
                         dest="/待整理/后会友期 S01E12.mp4")
        sub = MagicMock(name="后会友期")
        with unittest.mock.patch.dict("sys.modules", {"app.db.transferhistory_oper": MagicMock(
                TransferHistoryOper=MagicMock(return_value=MagicMock(
                    get_by_title=MagicMock(return_value=[row, row2]))))}):
            got = plugin._organized_episodes(sub, 1)
        self.assertEqual(got, [11])


class ReconcileNotesTest(unittest.TestCase):
    """订阅进度校正：只补不退，只认这一季的集。"""

    def _run(self, note, organized, library, total=12):
        plugin = csp.CloudSubscribePatch()
        plugin._enabled = True
        plugin._dry_run = False
        plugin._reconcile_notes = True
        sub = MagicMock(name="后会友期", id=66, type="电视剧", season=1,
                        total_episode=total, start_episode=1, note=list(note))
        oper = MagicMock()
        oper.list = MagicMock(return_value=[sub])
        handler = MagicMock()
        handler._subscribe_mediainfo = MagicMock(return_value=MagicMock())
        cloud = MagicMock(_sync_handler=handler)
        cloud._library_episodes = MagicMock(return_value=list(library))
        module = MagicMock(SubscribeOper=MagicMock(return_value=oper))
        patches = [
            unittest.mock.patch.dict("sys.modules", {"app.db.subscribe_oper": module}),
            unittest.mock.patch.object(plugin, "_cloud_plugin", return_value=cloud),
            unittest.mock.patch.object(plugin, "_organized_episodes",
                                       return_value=list(organized)),
            unittest.mock.patch.object(plugin, "_media_type",
                                       return_value=csp.MediaType.TV),
        ]
        for patch in patches:
            patch.start()
            self.addCleanup(patch.stop)
        plugin._reconcile_subscribe_notes()
        return oper

    def test_missing_episode_filled(self):
        oper = self._run([1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 12], organized=[11, 12],
                         library=[1, 2, 3, 4, 5, 6, 7, 8, 9, 10])
        oper.update.assert_called_once()
        args = oper.update.call_args[0]
        self.assertEqual(args[0], 66)
        self.assertEqual(args[1]["note"], list(range(1, 13)))

    def test_never_shrinks(self):
        oper = self._run([1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12], organized=[],
                         library=[1, 2, 3])
        oper.update.assert_not_called()

    def test_out_of_range_dropped(self):
        oper = self._run([1, 2], organized=[13], library=[], total=12)
        oper.update.assert_not_called()

    def test_switch_off_does_nothing(self):
        plugin = csp.CloudSubscribePatch()
        plugin._enabled = True
        plugin._dry_run = False
        plugin._reconcile_notes = False
        with unittest.mock.patch.dict("sys.modules", {"app.db.subscribe_oper": MagicMock()}):
            plugin._reconcile_subscribe_notes()
