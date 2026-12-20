"""网盘订阅助手 · 智能下载策略补丁。

背景
----
PT 站的新片首发资源质量普遍一般（多为 1080P WEB-DL 甚至 HDTV），
几小时后网盘渠道往往会出现 4K / REMUX / 原盘之类更好的版本。
原版「网盘订阅助手」只有 allow / cloud / block 三种平台下载策略，
`allow` 只在插件自己已经建了网盘离线任务时才拦 PT，
没法表达「先等网盘一段时间，等不到再走 PT」这种需求。

本插件补上的能力
----------------
1. PT 资源即将下载时先拦下（不建种、不占下载器），并为该订阅开一个等待窗口；
2. 等待窗口内定时搜索网盘渠道，按画质/来源/音轨等打分，记录最优候选；
   需积分解锁的资源（如 Dian115）也按标题/描述参与打分，
   但只有排到第一时才交给同步链去解锁，不会为了比价白花积分；
   Dian115 上「免费但需要点一次领取」的资源同样进候选（见下文层级 1）；
3. 窗口到期时：
   - 找到了合格网盘资源 → 交给「网盘订阅助手」提交转存；
   - 没找到 → 放行并重新触发该订阅的 PT 搜索；
4. 全程不修改原插件任何文件，只挂事件与独立定时服务。

候选优先级
----------
同一轮里按「无需解锁的网盘资源 > 需解锁的网盘资源 > 磁力/电驴离线 >
PT 资源」排序：候选先比这一层级，再比画质评分；只要窗口内有任何网盘
或离线候选，就不会放行 PT。层级：网盘分享直链＝0，
需积分解锁（need_unlock）或免费待领取（need_access）＝1，
磁力/ed2k/种子这类交给 115 离线下载的＝1.5，纯 PT＝2。
评分仍按画质/来源/中字/音轨累积。

网盘转存与离线下载的区别
------------------------
* 分享转存：直接交给「网盘订阅助手」的同步链，落到它配置的网盘转存路径
  （本插件不碰路径）；
* 磁力/电驴离线：先提交到本插件自己设置的「离线中转目录」（留空则沿用
  上游保存路径），由本插件自己轮询离线任务；确认下载完成后把文件移动到
  上游保存路径，并补写一条 MP 下载历史，好让 MoviePilot 照常整理入库。

分享链接有效性
--------------
pansou 这类聚合源给的都是别人的第三方分享，等待期内经常被取消或删除，
等到窗口到期才提交，同步链只会记一句「分享链接无效」然后整批失败。
所以巡检时会向网盘端查一次链接状态，失效的直接剔除、不再占 best/ranked
名额；提交前还会再确认一遍，死链就顺位到下一个候选。
同一链接 6 小时内只查一次，单轮最多查 5 个（115 有 QPS 限制）。

只对「网盘订阅助手」纳管的订阅生效（沿用它的 include/exclude 名单），
两个插件任一未启用时本插件自动放行，不做任何拦截。
"""

import base64
import hashlib
import re
import sys
import threading
import time
from datetime import datetime
from urllib.parse import urlparse
from typing import Any, Dict, List, Optional, Tuple

import pytz
from apscheduler.triggers.interval import IntervalTrigger

from app.chain.subscribe import SubscribeChain
from app.core.config import settings
from app.core.event import Event, eventmanager
from app.core.plugin import PluginManager
from app.db.subscribe_oper import SubscribeOper
from app.log import logger
from app.plugins import _PluginBase
from app.schemas.types import ChainEventType, EventType, MediaType

# 本插件等待窗口的持久化 key
_DATA_KEY = "windows"
# 「已经放弃网盘、交回 PT」的订阅：持久化 key 与放行时长
_RELEASED_KEY = "pt_released"
_PT_RELEASE_HOLD = 6 * 60 * 60   # 交回 PT 后 6 小时内不再重开窗口拦它

# 拦 PT 用的事件优先级：必须小于「网盘订阅助手」的默认值 10，才能先跑
_CHAIN_PRIORITY = 1

# 分享链接有效性校验：pansou 这类聚合源上的第三方分享常在等待期内被取消，
# 到期才提交会白发一次请求，所以巡检与提交前都要先问一次网盘端。
_SHARE_CHECK_TTL = 6 * 60 * 60   # 同一链接 6 小时内不重复校验
_SHARE_CHECK_BUDGET = 5          # 单次巡检最多校验 5 个链接（115 有 QPS 限制）

# 提交 + 等同步链回结果可能要几十秒到几分钟；这段时间用 submitting_at
# 压住重复提交，超时视为线程已死，允许重来。
_SUBMIT_STALE_SECONDS = 2 * 60 * 60

# 订阅刚添加时的一次性即时检索（不等 PT 首发、也不占等待窗口）。
# 事件里可能同时收到同步与异步两次广播，用这个窗口做幂等。
_INSTANT_DEDUP_SECONDS = 10 * 60

# 批量订阅闸：一次加十几部片时，每次「取链接 + 转存」都是 115 的写请求，
# 几秒内连发十几条会直接踩风控冷却（整个账号一小时不能用）。
# 所以同一时刻只放行 N 条转存，其余排队，两条之间再间隔 M 秒。
_INSTANT_GATE_RETRY_SECONDS = 30   # 没轮到槽位时，多久后再试一次
_GATE_MAX_WAIT_SECONDS = 30 * 60   # 排队最多等这么久，超时放弃（不影响订阅本身）

# 链接寿命：pansou 这类聚合源给的都是别人转发的第三方分享，24 小时内
# 常被取消；dian115 解锁出来的链接、平台自有链接要持久得多。
# 排序时把「短效直链」压到「需解锁网盘」后面——宁可花一次积分等个稳的，
# 也别好不容等到期才发现链接早被人删了。
_FRAGILE_SOURCES = frozenset({"pansou"})
_FRAGILE_RANK = 1.9              # 落在「需解锁网盘(1)」与「PT(2)」之间的档位

# 磁力/电驴：交给网盘的离线下载去拖，比 PT 稳（有源就能下完、不占下载器），
# 但比直链慢（要等下载完成），所以单独占一档，排在需解锁网盘之后、PT 之前。
_OFFLINE_TIER = 1.5
#: 115 系分享域名（与上游 `search/types.py` 的 TYPE_HOSTS 对齐）。
_SHARE_HOSTS_115 = ("115.com", "115cdn.com", "anxia.com")
# 上游算网盘季目录时用 DirectoryHelper().get_dir() 挑「媒体库目录配置」，
# 而 MP 是按 priority 顺序返回第一条匹配项。配置里若排在前面的是一条本地下载目录
# （library_category_folder=False、library_type_folder=False），上游就会把
# 「电视剧/综艺」这类二级分类层丢掉，季目录算成 /库根/<剧名 (年) {tmdbid=…}/Season 1，
# 于是每轮扫 0 集、把订阅进度清空。这里记下上游原始方法，按需换成
# 「挑一条真正带分类开关的目录配置」。
# 记下「真正带分类开关」的那条目录配置，等 get_dir 返回缺开关的结果时补上
_DW_MEDIA_DIR_PATCH_FLAG = "__csp_media_dir_patched__"
_MEDIA_DIR_CATEGORY_CONF: Any = None
_ORIGINAL_GET_DIR: Any = None
_GET_DIR_PATCHED: bool = False

# 上游 CloudSubscribe 自己搜到的候选（它自己的定时同步、读缓存、转存直连）
# 不经过本插件 _score_candidate，枪版过滤必须也套在上游的结果出口上。
# 这里给 SearchHandler._prepare_source_results 包一层，在返回前剔除枪版。
_SEARCH_CAM_PATCH_FLAG = "__csp_search_cam_patched__"
_SEARCH_CAM_PATCH_ORIGINAL = "__csp_search_cam_original__"
_SEARCH_CAM_PATCH_ENABLED = "__csp_search_cam_enabled__"
_SEARCH_CAM_PATCH_FILTER = "__csp_search_cam_filter__"
# 离线任务轮询：前 30 分钟每 2 分钟看一次，之后每 10 分钟，
# 超过上限就放弃（默认 6 小时），免得一条死链占着中转目录不放。
_OFFLINE_POLL_FAST_SECONDS = 2 * 60
_OFFLINE_POLL_FAST_UNTIL = 30 * 60
_OFFLINE_POLL_SLOW_SECONDS = 10 * 60
# 单条离线任务的等待上限。上游 postprocess 里默认只等 30 分钟，
# 磁力冷门资源常常要拖很久，这里放宽到 6 小时，超时才放弃。
_OFFLINE_GIVE_UP_SECONDS = 6 * 60 * 60
# 离线任务的持久化 key（重启后继续等，不重复提交）
_OFFLINE_TASKS_KEY = "offline_tasks"
# 离线失败黑名单：按 info_hash 记住「这条链 115 拉不动/提交过但卡死」的
# 候选。没有它的话，6 小时超时放弃后下一轮搜索又选回同一候选，死循环。
_OFFLINE_FAILED_KEY = "offline_failed"
_OFFLINE_BLACKLIST_TTL = 24 * 60 * 60
# 115 离线任务超过这么久还是 0%，判定卡死（冷门磁力没源时一直卡着）
_OFFLINE_STALL_SECONDS = 60 * 60
# 提交时任务列表里已存在同 hash 任务：只有创建时间在这么久以内的才算
# 「刚提交、正在下」，更早的旧任务视为卡死，不再重复提交。
_OFFLINE_EXISTING_GRACE_SECONDS = 30 * 60

# 提交后确认：网盘订阅助手的 start_selected_resources 只是把候选塞进队列就
# 返回 success，真正的转存失败（分享在提交瞬间被人取消）发生在几十秒之后。
# 所以提交改走 sync_subscribes 同步跑完，用真实转存数判断成败；
# 全失败时窗口还有时间就留着等下一轮，没时间就真把订阅交回 PT。
# 注意：交回 PT 之后必须留一段「放行期」，否则 PT 刚下就被自己重新开窗拦回去。

# 画质/来源排序权重（数值越大越好）
_RESOLUTION_SCORE = {"4K": 40, "1080P": 25, "720P": 10}
_SOURCE_SCORE = {
    "原盘ISO": 100,
    "REMUX": 90,
    "BluRay": 70,
    "WEB-DL": 60,
    "WebRip": 50,
    "HDTV": 30,
}

# 多数字幕/音轨信息靠标题识别，这里保留最小可用的一组正则；
# 若「网盘订阅助手」在线，会优先复用它的 extract_resource_tags。
_RE_4K = re.compile(r"(?:^|[\s\[\.\(])(?:4K|2160P|UHD)(?:$|[\s\]\.\)])", re.I)
_RE_1080P = re.compile(r"(?:^|[\s\[\.\(])(?:1080P|1080I|FHD)(?:$|[\s\]\.\)])", re.I)
_RE_720P = re.compile(r"(?:^|[\s\[\.\(])720P(?:$|[\s\]\.\)])", re.I)
_RE_NO_SUB = re.compile(r"无(?:中文字幕|中字|字幕)|RAW|生肉", re.I)
_RE_CHS = re.compile(r"中字|内嵌|简繁|双语|中英|\bCHS\b|\bCHT\b", re.I)
_RE_MANDARIN = re.compile(r"国语|国配|国粤", re.I)
_RE_DV = re.compile(r"\bDV\b|DOLBY\s*VISION|杜比视界", re.I)
_RE_REMUX = re.compile(r"REMUX", re.I)
_RE_ISO = re.compile(r"\.ISO\b", re.I)
_RE_BLURAY = re.compile(r"(?:^|[\s\[\.\(])(?:BDMV|BLURAY|BLU-RAY)(?:$|[\s\]\.\)])", re.I)
_RE_WEB = re.compile(r"WEB-?DL|WEBRIP", re.I)
# 枪版/抢先版：中文常见写法 + 影院偷录的英文标记。
# 「枪」要带「版/片」才匹配，避免误伤「枪战」这类片名；
# TS 单独出现太容易误伤（T/S 字母），只认 HDTS/TELESYNC 这类明确写法。
_RE_CAM = re.compile(
    r"枪版|抢版|枪片|抢先版|抢先体验|偷拍|盗摄|影院版|院线版"
    r"|(?<![A-Za-z])("
    r"CAM|CAMRIP|HDCAM|HDTS|HDTC|TELESYNC|TELECINE|DVDSCR|TC|TS"
    r")(?![A-Za-z])"
    r"|\b(?:1080|720|2160|480)[pi]?(?:TC|TS)\b",
    re.I,
)


def _local_tags(title: str) -> List[str]:
    """兜底标签提取，结构对齐 cloudsubscribe 的 extract_resource_tags。"""
    text = str(title or "")
    tags: List[str] = []
    if _RE_4K.search(text):
        tags.append("4K")
    elif _RE_1080P.search(text):
        tags.append("1080P")
    elif _RE_720P.search(text):
        tags.append("720P")
    if _RE_ISO.search(text):
        tags.append("原盘ISO")
    elif _RE_REMUX.search(text):
        tags.append("REMUX")
    elif _RE_BLURAY.search(text):
        tags.append("BluRay")
    elif _RE_WEB.search(text):
        tags.append("WEB-DL" if re.search(r"WEB-?DL", text, re.I) else "WebRip")
    if _RE_DV.search(text):
        tags.append("杜比视界")
    if _RE_NO_SUB.search(text):
        tags.append("无中字")
    elif _RE_CHS.search(text):
        tags.append("中字")
    if _RE_MANDARIN.search(text):
        tags.append("国语")
    return tags


def _extract_tags(title: str) -> List[str]:
    """优先复用网盘订阅助手的标签提取，失败则用本地兜底。"""
    try:
        from app.plugins.cloudsubscribe.search.matching import (
            extract_resource_tags,
        )

        tags = extract_resource_tags(title)
        if tags:
            return list(tags)
    except Exception:
        pass
    return _local_tags(title)


def _called_from_cloudsubscribe(max_depth: int = 30) -> bool:
    """当前调用栈里是否有上游网盘订阅助手的代码。"""
    try:
        frame = sys._getframe(1)
    except Exception:  # noqa: BLE001
        return False
    depth = 0
    while frame is not None and depth < max_depth:
        name = str(frame.f_code.co_filename or "").replace("\\", "/")
        if "/plugins/cloudsubscribe/" in name and "cloudsubscribepatch" not in name:
            return True
        frame = frame.f_back
        depth += 1
    return False


def _with_category_folders(conf: Any) -> Any:
    """给「没有分类开关」的目录配置补上分类层。

    上游会把返回结果的 library_path 改写成网盘媒体库根目录，但分类开关
    仍是那条本地目录的 False，于是「电视剧/综艺」两层被吞掉。这里换一条
    开了分类、根路径对得上的配置，只交出两个开关，其余字段保持原样。
    """
    if conf is None:
        return conf
    try:
        if getattr(conf, "library_category_folder", False):
            return conf
        target = _MEDIA_DIR_CATEGORY_CONF
        if target is None or not getattr(target, "library_category_folder", False):
            return conf
        return conf.model_copy(
            update={
                "library_type_folder": bool(
                    getattr(target, "library_type_folder", False)
                ),
                "library_category_folder": True,
            }
        )
    except Exception:  # noqa: BLE001
        return conf


def _search_cam_fields(result: Any) -> str:
    """把候选里可能带枪版标记的文字拼起来（标题 / 描述 / 文件名）。"""
    if not isinstance(result, dict):
        return ""
    parts: List[str] = []
    for key in ("title", "name", "description", "file_name", "filename"):
        value = result.get(key)
        if value:
            parts.append(str(value))
    provider = result.get("provider_data")
    if isinstance(provider, dict):
        for key in ("title", "description", "file_name", "name"):
            value = provider.get(key)
            if value:
                parts.append(str(value))
    return " ".join(parts)


def _filter_cam_results(results: Any) -> Any:
    """剔除标题/描述命中枪版正则的候选；非列表原样返回。"""
    if not isinstance(results, list):
        return results
    kept: List[Any] = []
    dropped: List[str] = []
    for item in results:
        text = _search_cam_fields(item)
        if text and _is_cam_title_text(text):
            title = str((item or {}).get("title") or (item or {}).get("name") or "") if isinstance(item, dict) else ""
            dropped.append(title or text[:60])
            continue
        kept.append(item)
    if dropped:
        logger.info(
            "【网盘订阅智能下载补丁】上游搜索结果剔除 %d 条枪版/抢先版候选：%s",
            len(dropped),
            "；".join(dropped[:5]),
        )
    return kept


def _is_cam_title_text(text: Any) -> bool:
    return bool(_RE_CAM.search(str(text or "")))



class CloudSubscribePatch(_PluginBase):
    """网盘订阅助手 · 智能下载策略补丁。"""

    # 插件名称
    plugin_name = "网盘订阅智能下载补丁"
    # 插件描述
    plugin_desc = (
        "给「网盘订阅助手」补一层智能下载策略：PT 资源先拦下，"
        "在设定时间内监控网盘渠道并按画质择优，超时未找到再放行走 PT。"
    )
    # 插件图标
    plugin_icon = "https://raw.githubusercontent.com/jxxghp/MoviePilot-Plugins/main/icons/cloud.png"
    # 插件版本
    plugin_version = "1.1.49"
    # 插件作者
    plugin_author = "Zlmetal"
    # 作者主页
    author_url = "https://github.com/Zlmetal"
    # 插件配置项ID前缀
    plugin_config_prefix = "cloudsubscribepatch_"
    # 加载顺序（晚于网盘订阅助手的 21，保证能拿到它的实例）
    plugin_order = 30
    # 可使用的用户级别
    auth_level = 1

    # ---- 运行时状态 ----
    _enabled: bool = False
    _wait_hours: float = 24.0
    _check_interval_minutes: int = 60
    _submit_policy: str = "best_at_expiry"
    _exclude_no_chinese_sub: bool = True
    _exclude_dolby_vision: bool = False
    _exclude_cam: bool = True
    _require_mandarin: bool = False
    _min_resolution: str = "any"
    _notify: bool = True
    _dry_run: bool = False
    _prefer_stable_links: bool = True
    _instant_search: bool = True
    # 上映时间闸门：新片（上映未超过 N 天）即时检索命中后不立即转存，
    # 转成等待窗口继续对比择优；老片照旧立即转存。N=None 表示拿不到上映日期。
    _release_age_gate: bool = True
    _new_release_days: int = 90
    # 缺集自动解锁：网盘里能补上缺集的只有需积分解锁的资源时，
    # 窗口内直接花一次积分解锁＋转存，不必傻等 PT 首发（PT 往往没有新集）
    _auto_unlock_missing: bool = True
    _reconcile_notes: bool = True
    # 批量订阅闸：同一时刻最多几条即时转存在跑，两条之间隔几秒
    _instant_max_concurrent: int = 1
    _instant_gate_interval: int = 20
    # 磁力/电驴离线：离线任务先落到自建中转目录，下完再由本插件搬到上游保存目录
    _offline_enabled: bool = True
    _offline_staging_path: str = ""
    # 修正上游挑媒体库目录的方式：排在前面的本地目录会把分类层弄丢
    _fix_media_dir: bool = True
    _search_cam_patch: bool = True

    def __init__(self):
        super().__init__()
        self._windows: Dict[str, Dict[str, Any]] = {}
        self._lock = threading.RLock()
        # 分享链接校验缓存：url -> (校验时间, 是否有效)
        self._share_checked: Dict[str, Tuple[float, bool]] = {}
        self._share_budget = _SHARE_CHECK_BUDGET
        # 已交回 PT 的订阅：sid -> 放行截止时间戳
        self._released: Dict[str, float] = {}
        # 刚添加订阅的即时检索任务：sid -> {sid, started_at, finished_at}
        # 只存内存，重启丢失无妨（重启后 MP 的自动搜索会走常规等待流程）
        # 最近收到的订阅新增事件（只存内存，用于诊断事件链路是否通）
        self._event_trace: List[Dict[str, Any]] = []
        self._instant_tasks: Dict[str, Dict[str, Any]] = {}
        # 在等的离线任务：pending_key -> 任务上下文（重启后从持久化恢复）
        self._offline_tasks: Dict[str, Dict[str, Any]] = {}
        # 离线失败黑名单：info_hash -> {reason, until, ...}
        self._offline_failed: Dict[str, Dict[str, Any]] = {}
        # 批量订阅闸的运行时状态（只存内存）：
        # _gate_holders 是当前占着槽位的订阅，_gate_last_finish 是最近一条释放的时刻
        self._gate_condition = threading.Condition()
        self._gate_holders: Dict[str, float] = {}
        self._gate_last_finish: float = 0.0
        self._gate_stopped: bool = False

    # ------------------------------------------------------------------
    # 生命周期
    # ------------------------------------------------------------------
    def init_plugin(self, config: Optional[dict] = None):
        config = config or {}
        self._enabled = bool(config.get("enabled"))
        self._wait_hours = self._as_float(config.get("wait_hours"), 24.0)
        self._check_interval_minutes = max(
            5, self._as_int(config.get("check_interval_minutes"), 60)
        )
        self._submit_policy = str(
            config.get("submit_policy") or "best_at_expiry"
        ).strip()
        if self._submit_policy not in {"immediate", "best_at_expiry"}:
            self._submit_policy = "best_at_expiry"
        self._exclude_no_chinese_sub = bool(
            config.get("exclude_no_chinese_sub", True)
        )
        self._exclude_dolby_vision = bool(config.get("exclude_dolby_vision"))
        self._exclude_cam = bool(config.get("exclude_cam", True))
        self._require_mandarin = bool(config.get("require_mandarin"))
        self._min_resolution = str(config.get("min_resolution") or "any").strip()
        if self._min_resolution not in {"any", "1080P", "4K"}:
            self._min_resolution = "any"
        self._allow_unlock = bool(config.get("allow_unlock", True))
        self._max_unlock_points = max(
            0, self._as_int(config.get("max_unlock_points"), 0)
        )
        self._prefer_stable_links = bool(config.get("prefer_stable_links", True))
        self._instant_search = bool(config.get("instant_search", True))
        self._release_age_gate = bool(config.get("release_age_gate", True))
        self._new_release_days = max(
            0, self._as_int(config.get("new_release_days"), 90)
        )
        if self._new_release_days not in {30, 60, 90, 120}:
            self._new_release_days = 90
        self._auto_unlock_missing = bool(config.get("auto_unlock_missing", True))
        self._reconcile_notes = bool(config.get("reconcile_notes", True))
        # 重载插件时把闸复位，别把上一轮的停止标记留着
        self._gate_stopped = False
        self._gate_holders.clear()
        self._gate_last_finish = 0.0
        self._instant_max_concurrent = max(
            1, min(5, self._as_int(config.get("instant_max_concurrent"), 1))
        )
        self._instant_gate_interval = max(
            0, min(600, self._as_int(config.get("instant_gate_interval"), 20))
        )
        self._fix_media_dir = bool(config.get("fix_media_dir", True))
        self._offline_enabled = bool(config.get("offline_enabled", True))
        self._offline_staging_path = str(
            config.get("offline_staging_path") or ""
        ).strip().rstrip("/")
        self._notify = bool(config.get("notify", True))
        self._dry_run = bool(config.get("dry_run"))

        # 载入持久化的等待窗口
        saved = self.get_data(_DATA_KEY)
        released = self.get_data(_RELEASED_KEY)
        pending_offline = self.get_data(_OFFLINE_TASKS_KEY)
        failed_offline = self.get_data(_OFFLINE_FAILED_KEY)
        if isinstance(failed_offline, dict):
            _now_failed = time.time()
            failed_offline = {
                str(k).upper(): v for k, v in failed_offline.items()
                if isinstance(v, dict) and float(v.get("until") or 0) > _now_failed
            }
        if isinstance(pending_offline, dict):
            for item in pending_offline.values():
                if isinstance(item, dict) and not item.get("file_name"):
                    item["file_name"] = self._offline_link_name(
                        str(item.get("url") or "")
                    )
                if isinstance(item, dict):
                    # 1.1.29 之前的老记录把窗口里那份缺集清单写进了 episode
                    # （下完 E11 却记成 E12），只要文件名能认出集数就以文件名为准
                    named = self._episode_from_name(
                        str(item.get("file_name") or item.get("title") or "")
                    )
                    if named > 0:
                        item["episode"] = named
                    elif not item.get("episode"):
                        item["episode"] = 0
        with self._lock:
            self._windows = dict(saved) if isinstance(saved, dict) else {}
            self._offline_tasks = (
                dict(pending_offline) if isinstance(pending_offline, dict) else {}
            )
            self._offline_failed = (
                dict(failed_offline) if isinstance(failed_offline, dict) else {}
            )
            self._released = (
                {str(k): float(v) for k, v in released.items() if v}
                if isinstance(released, dict) else {}
            )
            # 放行期早过了的就没必要再记着
            now = time.time()
            self._released = {
                key: until for key, until in self._released.items() if until > now
            }
        if self._enabled:
            logger.info(
                f"【网盘订阅智能下载补丁】已启用：等待 {self._wait_hours} 小时，"
                f"每 {self._check_interval_minutes} 分钟巡检，"
                f"策略 {self._submit_policy}，"
                f"当前等待窗口 {len(self._windows)} 个"
                + (
                    f"，离线中转目录 {self._offline_staging_path}（待轮询 {len(self._offline_tasks)} 个）"
                    if self._offline_enabled else "，离线下载已关闭"
                )
                + ("，干跑模式" if self._dry_run else "")
            )
        else:
            logger.info("【网盘订阅智能下载补丁】未启用")

        # 媒体库目录修正：开就挂上，关就还原（重载插件时也要能摘掉）
        if self._fix_media_dir:
            try:
                self._apply_media_dir_patch(self._cloud_plugin())
            except Exception as error:  # noqa: BLE001
                logger.debug(f"【网盘订阅智能下载补丁】挂目录修正失败：{error}")
        else:
            self._restore_media_dir_patch()

        # 上游搜索结果出口的枪版过滤：开关打开就挂上，否则还原
        self._search_cam_patch = bool(config.get("search_cam_patch", True))
        if self._enabled and self._exclude_cam and self._search_cam_patch:
            try:
                self._apply_search_cam_patch()
            except Exception as error:  # noqa: BLE001
                logger.debug(f"【网盘订阅智能下载补丁】挂上游枪版过滤失败：{error}")
        else:
            self._restore_search_cam_patch()

    def get_state(self) -> bool:
        return bool(self._enabled)

    def stop_service(self):
        """插件停用/重载时由框架调用。"""
        # 叫醒还在等批量闸槽位的线程，让它们尽快退出而不是干等 30 分钟
        with self._gate_condition:
            self._gate_stopped = True
            self._gate_condition.notify_all()
        # 插件停用就摘掉目录补丁，别把改动留给别的插件
        self._restore_media_dir_patch()
        self._restore_search_cam_patch()
        logger.debug("【网盘订阅智能下载补丁】服务停止")

    # ------------------------------------------------------------------
    # 配置表单
    # ------------------------------------------------------------------
    def get_form(self) -> Tuple[List[dict], Dict[str, Any]]:
        wait_options = [
            {"title": "2 小时", "value": 2},
            {"title": "6 小时", "value": 6},
            {"title": "12 小时", "value": 12},
            {"title": "24 小时（推荐）", "value": 24},
            {"title": "36 小时", "value": 36},
            {"title": "48 小时", "value": 48},
            {"title": "72 小时", "value": 72},
        ]
        interval_options = [
            {"title": "15 分钟", "value": 15},
            {"title": "30 分钟", "value": 30},
            {"title": "60 分钟（推荐）", "value": 60},
            {"title": "120 分钟", "value": 120},
            {"title": "180 分钟", "value": 180},
        ]
        policy_options = [
            {"title": "窗口结束时取最优", "value": "best_at_expiry"},
            {"title": "找到即提交（更快）", "value": "immediate"},
        ]
        resolution_options = [
            {"title": "不限", "value": "any"},
            {"title": "至少 1080P", "value": "1080P"},
            {"title": "只要 4K", "value": "4K"},
        ]
        points_options = [
            {"title": "不限", "value": 0},
            {"title": "10 积分以内", "value": 10},
            {"title": "30 积分以内", "value": 30},
            {"title": "50 积分以内", "value": 50},
            {"title": "100 积分以内", "value": 100},
        ]
        new_release_day_options = [
            {"title": "30 天", "value": 30},
            {"title": "60 天", "value": 60},
            {"title": "90 天（三个月）", "value": 90},
            {"title": "120 天", "value": 120},
        ]
        return [
            {
                "component": "VForm",
                "content": [
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "enabled",
                                            "label": "启用插件",
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "notify",
                                            "label": "发送通知",
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "dry_run",
                                            "label": "干跑模式",
                                            "hint": "只记录决策、不真正拦 PT 也不提交转存，用来先观察判断是否准确",
                                            "persistent-hint": True,
                                        },
                                    }
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VSelect",
                                        "props": {
                                            "model": "wait_hours",
                                            "label": "等待时长",
                                            "items": wait_options,
                                            "hint": "PT 资源被拦下后，最多等这么久再决定",
                                            "persistent-hint": True,
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VSelect",
                                        "props": {
                                            "model": "check_interval_minutes",
                                            "label": "巡检间隔",
                                            "items": interval_options,
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VSelect",
                                        "props": {
                                            "model": "submit_policy",
                                            "label": "择优策略",
                                            "items": policy_options,
                                            "hint": "窗口结束时取最优＝整段窗口都等满；找到即提交＝一旦有合格资源马上转存",
                                            "persistent-hint": True,
                                        },
                                    }
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "exclude_no_chinese_sub",
                                            "label": "排除无中文字幕",
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "exclude_dolby_vision",
                                            "label": "排除杜比视界",
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "require_mandarin",
                                            "label": "必须有国语配音",
                                            "hint": "开启后只选带「国语 / 国配 / 国粤」字样的资源，条件较严",
                                            "persistent-hint": True,
                                        },
                                    }
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "exclude_cam",
                                            "label": "排除枪版/抢先版",
                                            "hint": "标题或描述里带枪版、抢版、抢先版、CAM、TC、HDTS、TELESYNC 等字样的资源直接跳过",
                                            "persistent-hint": True,
                                        },
                                    }
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VSelect",
                                        "props": {
                                            "model": "min_resolution",
                                            "label": "最低分辨率",
                                            "items": resolution_options,
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "allow_unlock",
                                            "label": "允许花积分解锁候选",
                                            "hint": "关闭后未解锁资源只参与比价、永远不会被选；开启则只有排到第一时才解锁",
                                            "persistent-hint": True,
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VSelect",
                                        "props": {
                                            "model": "max_unlock_points",
                                            "label": "单次解锁积分上限",
                                            "items": points_options,
                                            "hint": "超过这个积分数的需解锁资源直接跳过，避免为了一部片花太多积分",
                                            "persistent-hint": True,
                                        },
                                    }
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "prefer_stable_links",
                                            "label": "优先稳定链接（第三方短效分享排到需解锁网盘之后）",
                                            "hint": "pansou 这类聚合源给的第三方分享常在等待期内被取消；开启后它们排在需解锁网盘之后，宁可花一次积分解锁个稳的",
                                            "persistent-hint": True,
                                        },
                                    }
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "instant_search",
                                            "label": "订阅新增时立即检索网盘",
                                            "hint": "添加订阅后马上搜一次网盘：已有资源就按评分直接转存最优候选、不再等 PT 首发也不用等满等待窗口；"
                                                    "没搜到才回到上面的等待对比流程。剧集按集处理，已入库的集不重复追",
                                            "persistent-hint": True,
                                        },
                                    }
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 6},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "release_age_gate",
                                            "label": "新片走等待对比（按上映时间）",
                                            "hint": "开启后：上映未超过下面天数的新片，即使即时检索命中网盘资源也不立即转存，"
                                                    "而是转成等待窗口继续对比择优、到期转最优；超过天数的老片照旧立即转存。"
                                                    "拿不到上映日期时按老片处理（立即转存）",
                                            "persistent-hint": True,
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 6},
                                "content": [
                                    {
                                        "component": "VSelect",
                                        "props": {
                                            "model": "new_release_days",
                                            "label": "新片判定天数",
                                            "items": new_release_day_options,
                                            "hint": "上映距今不足这个天数算新片，走等待对比；超过算老片，立即转存",
                                            "persistent-hint": True,
                                        },
                                    }
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "auto_unlock_missing",
                                            "label": "缺集资源可解锁时立刻拿下",
                                            "hint": "剧集还有缺集、而网盘里能补上这些缺集的只有需解锁/需领取的资源时，"
                                                    "不等满等待窗口，找到就直接解锁并转存（仍受上面的积分上限约束）。"
                                                    "PT 常常压根没有新集，干等到期只会空手回归。",
                                            "persistent-hint": True,
                                        },
                                    },
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "reconcile_notes",
                                            "label": "订阅进度不准时自动校正",
                                            "hint": "MP 判订阅完不完成只看订阅里的集数记录。集数被记错、或媒体服务器"
                                                    "扫库慢导致少记一集时，文件全在库里也永远判不完整。开启后按整理"
                                                    "历史把缺的集补回去（只补不退）。",
                                            "persistent-hint": True,
                                        },
                                    },
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "fix_media_dir",
                                            "label": "修正媒体库目录选择",
                                            "hint": "目录配置里排在前面的本地下载目录会把「电视剧/综艺」这层分类"
                                                    "开关带成关闭，网盘订阅助手就按没有分类层的路径去找季目录，"
                                                    "永远扫不到文件、还会把订阅进度清空。开启后只在本插件进程里"
                                                    "纠正这个选择，不改你的目录配置。",
                                            "persistent-hint": True,
                                        },
                                    }
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12},
                                "content": [
                                    {
                                        "component": "VAlert",
                                        "props": {
                                            "type": "info",
                                            "variant": "tonal",
                                            "text": "批量订阅闸：一次加十几部片时，每部片都要「取链接 + 转存」，"
                                                    "几秒内连发十几条写请求会直接把 115 账号打进一小时冷却。"
                                                    "这两个值决定同一时刻最多放行几条、两条之间隔多久，其余按到达顺序排队。",
                                        },
                                    }
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {
                                            "model": "instant_max_concurrent",
                                            "label": "同时转存条数",
                                            "placeholder": "1",
                                            "type": "number",
                                            "hint": "同一时刻最多几条在转存。默认 1 最稳；"
                                                    "想快一点可以调到 2，再高就容易踩风控",
                                            "persistent-hint": True,
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {
                                            "model": "instant_gate_interval",
                                            "label": "两条之间间隔（秒）",
                                            "placeholder": "20",
                                            "type": "number",
                                            "hint": "上一条转存结束到下一次开始至少隔这么多秒。默认 20 秒，"
                                                    "批量订阅时能明显减少瞬时请求数",
                                            "persistent-hint": True,
                                        },
                                    }
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "offline_enabled",
                                            "label": "把磁力/电驴纳入网盘渠道",
                                            "hint": "开启后磁力、电驴、种子链接交给 115 离线下载去拖，"
                                                    "排在「需解锁网盘」之后、PT 之前；分享转存不受影响，仍走原保存目录",
                                            "persistent-hint": True,
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 8},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {
                                            "model": "offline_staging_path",
                                            "label": "离线中转目录",
                                            "placeholder": "/离线中转",
                                            "hint": "离线任务先下载到这里，确认完成后本插件再搬到上面「网盘订阅助手」设置的保存目录。"
                                                    "留空则直接下到保存目录（等同原行为）。注意要填 115 网盘里的绝对路径",
                                            "persistent-hint": True,
                                        },
                                    }
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12},
                                "content": [
                                    {
                                        "component": "VAlert",
                                        "props": {
                                            "type": "info",
                                            "variant": "tonal",
                                            "text": (
                                                "本插件只对「网盘订阅助手」纳管的订阅生效，"
                                                "不改动原插件任何文件。等待期间该订阅的 PT 下载会被取消，"
                                                "订阅状态保持追更。\n"
                                                "候选按「无需解锁网盘 > 需解锁网盘 > 短效第三方分享 > PT」排序，"
                                                "需解锁资源先按标题/描述参与比价，排到第一才解锁；"
                                                "Dian115 上免费待领取的资源也算中间层候选。\n"
                                                "开启「订阅新增时立即检索网盘」后，新加的订阅会先即时搜一次："
                                                "已有网盘资源就按评分直接转存最优候选，不必等 PT 首发；"
                                                "没搜到才进入上面的等待对比流程。剧集按集粒度处理，"
                                                "已入库的集不重复追，后续新集仍走等待对比。\n"
                                                "开启「把磁力/电驴纳入网盘渠道」后，磁力、电驴、种子链接"
                                                "会交给 115 离线下载，排在需解锁网盘之后、PT 之前；"
                                                "离线任务先下到「离线中转目录」，确认下完再由本插件搬到"
                                                "「网盘订阅助手」的保存目录，并补一条下载历史。"
                                            ),
                                        },
                                    }
                                ],
                            }
                        ],
                    },
                ],
            }
        ], {
            "enabled": False,
            "notify": True,
            "dry_run": False,
            "wait_hours": 24,
            "check_interval_minutes": 60,
            "submit_policy": "best_at_expiry",
            "exclude_no_chinese_sub": True,
            "exclude_dolby_vision": False,
            "exclude_cam": True,
            "require_mandarin": False,
            "min_resolution": "any",
            "allow_unlock": True,
            "max_unlock_points": 0,
            "prefer_stable_links": True,
            "instant_search": True,
            "release_age_gate": True,
            "new_release_days": 90,
            "auto_unlock_missing": True,
            "reconcile_notes": True,
            "fix_media_dir": True,
            "instant_max_concurrent": 1,
            "instant_gate_interval": 20,
            "offline_enabled": True,
            "offline_staging_path": "",
        }

    def get_page(self) -> Optional[List[dict]]:
        """详情页：列出当前等待窗口与已选中的最优候选。"""
        rows = []
        now = time.time()
        with self._lock:
            for item in list(self._windows.values()):
                expire_at = float(item.get("expire_at") or 0)
                remain = max(0.0, expire_at - now)
                best = item.get("best") or {}
                rows.append(
                    str(item.get("name") or item.get("sid"))
                    + f"：剩余 {remain / 3600:.1f} 小时，"
                    + (
                        f"最优候选「{best.get('title')}」"
                        f"（{best.get('tier_text') or '网盘'}，评分 {best.get('score')}）"
                        if best
                        else "尚未找到网盘候选"
                    )
                )
        text = "\n".join(rows) if rows else "当前没有等待中的订阅"
        return [
            {
                "component": "VCard",
                "props": {"variant": "tonal"},
                "content": [
                    {
                        "component": "VCardText",
                        "props": {"class": "text-body-2"},
                        "text": text,
                    }
                ],
            }
        ]

    def get_api(self) -> List[dict]:
        return [
            {
                "path": "/status",
                "endpoint": self._api_status,
                "methods": ["GET"],
                "auth": "bear",
                "summary": "查看等待窗口",
                "description": "返回当前所有等待网盘资源的订阅与最优候选",
            },
            {
                "path": "/check_now",
                "endpoint": self._api_check_now,
                "methods": ["GET"],
                "auth": "bear",
                "summary": "立即巡检一次",
                "description": "手动触发一次网盘资源巡检",
            },
            {
                "path": "/probe",
                "endpoint": self._api_probe_event,
                "methods": ["GET"],
                "auth": "bear",
                "summary": "自测订阅新增事件链路",
                "description": "由本插件自己发一次 subscribe.added 事件，验证注册、派发与实例解析是否通畅",
            },
            {
                "path": "/selftest",
                "endpoint": self._api_selftest,
                "methods": ["GET"],
                "auth": "bear",
            },
            {
                "path": "/offline_probe",
                "endpoint": self._api_offline_probe,
                "methods": ["GET"],
                "auth": "bear",
                "summary": "自测离线能力接线",
                "description": "检查上游离线下载/任务/查询/移动能力是否都拿得到，并回显中转与保存目录",
            },
            {
                "path": "/handlers",
                "endpoint": self._api_handlers,
                "methods": ["GET"],
                "auth": "bear",
                "summary": "查看事件订阅状态",
                "description": "返回本插件关注的广播事件在事件总线里的注册与启停状态",
            },
            {
                "path": "/offline_check",
                "endpoint": self._api_offline_check,
                "methods": ["GET"],
                "auth": "bear",
                "summary": "立即检查一次离线任务",
                "description": "不等巡检周期，马上核对在等的离线任务并尝试搬运已完成的文件",
            },
            {
                "path": "/media_probe",
                "endpoint": self._api_media_probe,
                "methods": ["GET"],
                "auth": "bear",
                "summary": "查看上游扫的是哪个媒体目录",
                "description": "逐个订阅打印上游同步助手算出的媒体库根目录、季目录、目录里实际能扫到的集数，用来排查「媒体库与网盘均不存在」",
            },
        ]

    def _api_status(self) -> dict:
        with self._lock:
            return {
                "success": True,
                "data": {
                    "enabled": self._enabled,
                    "dry_run": self._dry_run,
                    "wait_hours": self._wait_hours,
                    "prefer_stable_links": self._prefer_stable_links,
                    "instant_search": self._instant_search,
                    "release_age_gate": self._release_age_gate,
                    "new_release_days": self._new_release_days,
                    "exclude_cam": self._exclude_cam,
                    "search_cam_patch": {
                        "enabled": bool(self._search_cam_patch),
                        "patched": bool(self._search_cam_patched()),
                        "handler_classes": self._search_handler_classes_info(),
                    },
                    "instant_max_concurrent": self._instant_max_concurrent,
                    "instant_gate_interval": self._instant_gate_interval,
                    "gate_holders": sorted(self._gate_holders),
                    "upstream": self._upstream_state(),
                    "offline_enabled": self._offline_enabled,
                    "offline_staging_path": self._offline_staging_path,
                    "offline_tasks": list(self._offline_tasks.values()),
                    "offline_failed": list(self._offline_failed.values()),
                    "event_trace": list(self._event_trace),
                    "windows": list(self._windows.values()),
                },
            }

    def _api_offline_check(self) -> dict:
        """立刻跑一轮离线任务检查，便于下完当场验证搬运是否成功。"""
        cloud = self._cloud_plugin()
        if not cloud:
            return {"success": False, "message": "网盘订阅助手未运行"}
        with self._lock:
            pending = [
                (key, dict(value))
                for key, value in self._offline_tasks.items()
            ]
        results: List[Dict[str, Any]] = []
        for key, record in pending:
            before = dict(record)
            try:
                self._check_offline_task(cloud, key, record)
            except Exception as error:
                results.append({
                    "key": key,
                    "title": before.get("title"),
                    "error": str(error)[:200],
                })
                continue
            with self._lock:
                after = self._offline_tasks.get(key)
            results.append({
                "key": key,
                "title": before.get("title"),
                "hash": before.get("hash"),
                "still_pending": after is not None,
                "checks_after": (after or {}).get("checks"),
            })
        return {
            "success": True,
            "data": {"checked": len(pending), "results": results},
        }

    def _api_media_probe(self) -> dict:
        """
        把上游同步助手自己算出来的媒体目录、季目录、能扫到的集数全打印出来。

        上游 `_reconcile_subscribe_physical_episodes` 会按 `_CLOUD_MEDIA_ROOT`
        扫季目录，扫不到就把订阅进度清空。扫错目录时补丁侧完全看不出来，
        所以这里直接把上游的眼睛借过来用。
        """
        cloud = self._cloud_plugin()
        if not cloud:
            return {"success": False, "message": "未找到「网盘订阅助手」实例"}
        handler = getattr(cloud, "_sync_handler", None)
        if not handler:
            return {"success": False, "message": "网盘订阅助手没有同步处理器"}

        rows: List[Dict[str, Any]] = []
        try:
            from app.db.subscribe_oper import SubscribeOper
            subscribes = list(SubscribeOper().list("R") or [])
        except Exception as error:  # noqa: BLE001
            return {"success": False, "message": f"读取订阅失败：{error}"}

        for subscribe in subscribes:
            row: Dict[str, Any] = {
                "sid": getattr(subscribe, "id", None),
                "name": getattr(subscribe, "name", None),
                "season": getattr(subscribe, "season", None),
                "note": list(getattr(subscribe, "note", None) or []),
            }
            try:
                media_type = self._media_type(getattr(subscribe, "type", None)) or MediaType.TV
                mediainfo = handler._subscribe_mediainfo(subscribe, media_type)
            except Exception as error:  # noqa: BLE001
                row["mediainfo_error"] = str(error)[:200]
                rows.append(row)
                continue
            root = str(getattr(handler, "_CLOUD_MEDIA_ROOT", "") or "")
            row["media_root"] = root
            try:
                from app.helper.directory import DirectoryHelper
                picked = DirectoryHelper().get_dir(media=mediainfo, include_unsorted=False)
                if picked:
                    row["directory"] = {
                        "name": getattr(picked, "name", None),
                        "storage": getattr(picked, "storage", None),
                        "library_path": getattr(picked, "library_path", None),
                        "library_type_folder": getattr(picked, "library_type_folder", None),
                        "library_category_folder": getattr(picked, "library_category_folder", None),
                        "media_type": getattr(picked, "media_type", None),
                        "media_category": getattr(picked, "media_category", None),
                    }
                else:
                    row["directory"] = None
            except Exception as error:  # noqa: BLE001
                row["directory_error"] = str(error)[:200]
            season = int(getattr(subscribe, "season", 1) or 1)
            total = int(getattr(subscribe, "total_episode", 0) or 0)
            start = int(getattr(subscribe, "start_episode", 1) or 1)
            try:
                if media_type == MediaType.TV:
                    resolved = handler._resolve_resource_season_dir(root, subscribe, mediainfo, season)
                    row["season_dir"] = str(resolved) if resolved else ""
                    valid, episodes, label = handler._scan_cloud_resource_episodes(
                        subscribe=subscribe,
                        mediainfo=mediainfo,
                        season=season,
                        start_episode=start,
                        total_episode=total,
                    )
                    row["scan_valid"] = bool(valid)
                    row["scan_label"] = label
                    row["scanned_episodes"] = sorted(int(e) for e in (episodes or set()))
                else:
                    found = handler._find_cloud_movie_file(subscribe, mediainfo)
                    row["movie_found"] = bool(found)
            except Exception as error:  # noqa: BLE001
                row["scan_error"] = str(error)[:300]
            try:
                row["library_episodes"] = sorted(
                    {int(v) for v in (cloud._library_episodes(mediainfo, season) or []) if int(v) > 0}
                )
            except Exception as error:  # noqa: BLE001
                row["library_error"] = str(error)[:200]
            rows.append(row)

        return {
            "success": True,
            "data": {
                "media_root": str(getattr(handler, "_CLOUD_MEDIA_ROOT", "") or ""),
                "transfer_path": str(getattr(handler, "_cloud_transfer_path", "") or ""),
                "subscribes": rows,
                "fix_media_dir": {
                    "enabled": bool(self._fix_media_dir),
                    "patched": bool(_GET_DIR_PATCHED),
                    "category_conf": (
                        {
                            "name": getattr(_MEDIA_DIR_CATEGORY_CONF, "name", None),
                            "library_path": getattr(_MEDIA_DIR_CATEGORY_CONF, "library_path", None),
                            "library_type_folder": getattr(_MEDIA_DIR_CATEGORY_CONF, "library_type_folder", None),
                            "library_category_folder": getattr(_MEDIA_DIR_CATEGORY_CONF, "library_category_folder", None),
                        }
                        if _MEDIA_DIR_CATEGORY_CONF is not None else None
                    ),
                },
            },
        }

    def _api_offline_probe(self) -> dict:
        """自测离线链路接线：四个能力对象是否都拿得到、路径对不对。"""
        cloud = self._cloud_plugin()
        if not cloud:
            return {"success": False, "message": "未找到「网盘订阅助手」实例"}
        handler = getattr(cloud, "_sync_handler", None)
        download = self._offline_download_service(cloud)
        tasks = getattr(handler, "_offline_tasks", None) if handler else None
        query = getattr(handler, "_cloud_query", None) if handler else None
        mutations = getattr(handler, "_cloud_mutations", None) if handler else None
        upstream = self._offline_upstream_path(cloud)
        return {
            "success": True,
            "data": {
                "offline_enabled": self._offline_enabled,
                "staging_path": self._offline_staging_path or upstream,
                "staging_configured": bool(self._offline_staging_path),
                "upstream_path": upstream,
                "capabilities": {
                    "offline_download": bool(download),
                    "offline_tasks": bool(
                        tasks and callable(getattr(tasks, "get_offline_task_list_snapshot", None))
                    ),
                    "file_query": bool(
                        query and callable(getattr(query, "list_offline_task_files", None))
                    ),
                    "file_mutation": bool(
                        mutations and callable(getattr(mutations, "move_file", None))
                    ),
                    "history_record": bool(
                        callable(getattr(handler, "_record_download_history", None))
                    ),
                },
                "pending_tasks": len(self._offline_tasks),
            },
        }

    def _api_check_now(self) -> dict:
        self._monitor_once()
        return {"success": True, "message": "巡检已执行"}

    def _api_probe_event(self) -> dict:
        """
        自测事件链路：自己发一次 broadcast 事件，看处理器是否被调用。
        """
        try:
            eventmanager.send_event(
                EventType.SubscribeAdded,
                {"subscribe_id": 0, "probe": True},
            )
        except Exception as err:  # noqa: BLE001
            return {"success": False, "message": f"发送失败：{err}"}
        return {
            "success": True,
            "data": {"sent": True},
        }

    def _api_selftest(self) -> dict:
        """
        直接调用事件处理函数，绕过事件总线：区分「事件没派发」和「派发了但没写日志」。
        """
        try:
            self.on_subscribe_added(
                Event(
                    event_type=EventType.SubscribeAdded,
                    event_data={"subscribe_id": 0, "probe": True},
                )
            )
        except Exception as err:  # noqa: BLE001
            return {"success": False, "message": f"调用异常：{err}"}
        return {"success": True, "data": {"called": True}}

    def _api_handlers(self) -> dict:
        """
        回显事件总线里本插件相关 handler 的注册状态，用于排查事件不触发。
        """
        try:
            items = eventmanager.visualize_handlers()
            try:
                unresolved = list(eventmanager.unresolved_handler_bindings())
            except AttributeError:
                unresolved = []
        except Exception as err:  # noqa: BLE001
            return {"success": False, "message": f"取事件订阅失败：{err}"}
        wanted = {
            "subscribe.added",
            "resource.download",
        }
        rows = [
            item
            for item in items
            if item.get("event_type") in wanted
        ]
        return {
            "success": True,
            "data": {
                "instant_search": self._instant_search,
                "event_trace": list(self._event_trace),
                "handlers": rows,
            },
        }

    # ------------------------------------------------------------------
    # 定时服务
    # ------------------------------------------------------------------
    def get_service(self) -> List[Dict[str, Any]]:
        if not self._enabled:
            return []
        return [
            {
                "id": "CloudSubscribePatch_Monitor",
                "name": "网盘等待窗口巡检",
                "trigger": IntervalTrigger(minutes=self._check_interval_minutes),
                "func": self._monitor_once,
                "kwargs": {},
            },
            {
                # 离线任务要盯得勤一点：等待窗口按小时巡检，
                # 但离线任务下完就该马上搬走，不能等一小时
                "id": "CloudSubscribePatch_Offline",
                "name": "网盘离线任务巡检",
                "trigger": IntervalTrigger(minutes=2),
                "func": self._offline_tick,
                "kwargs": {},
            },
        ]

    def _offline_tick(self):
        """只轮询离线任务的轻量巡检（每 2 分钟）。"""
        if not self._enabled or not self._offline_tasks:
            return
        cloud = self._cloud_plugin()
        if not cloud:
            return
        try:
            self._poll_offline_tasks(cloud)
        except Exception as error:
            logger.error(f"【网盘订阅智能下载补丁】离线任务巡检失败：{error}")

    # ------------------------------------------------------------------
    # 事件：拦下 PT 下载
    # ------------------------------------------------------------------
    @eventmanager.register(ChainEventType.ResourceDownload, priority=_CHAIN_PRIORITY)
    def on_resource_download(self, event: Event):
        if not self._enabled or self._dry_run:
            return
        event_data = getattr(event, "event_data", None)
        if not event_data or getattr(event_data, "cancel", False):
            return
        try:
            self._handle_resource_download(event_data)
        except Exception as error:
            logger.error(f"【网盘订阅智能下载补丁】处理下载事件异常：{error}")

    # ------------------------------------------------------------------
    # 事件：新订阅一加进来就先搜一次网盘
    # ------------------------------------------------------------------
    @eventmanager.register(EventType.SubscribeAdded)
    def on_subscribe_added(self, event: Event):
        """订阅新增即刻检索：有货就直接转存，没货才等 PT 首发走等待对比。

        老片/补片这类订阅往往一加就命中网盘，没必要先等 PT 首发再等满整个
        等待窗口；而真正还没资源的，这里搜不到就什么都不做，等 PT 首次命中时
        照旧开等待窗口比对。
        """
        logger.info(
            f"【网盘订阅智能下载补丁】收到订阅新增事件：enabled={self._enabled} "
            f"dry_run={self._dry_run} instant={self._instant_search}"
        )
        event_data = getattr(event, "event_data", None) or {}
        # 上映日期从事件的 mediainfo 里取（订阅新增那一刻的识别结果最全），
        # 传给即时检索线程判断老片/新片
        release_date = ""
        mediainfo_payload = event_data.get("mediainfo")
        if isinstance(mediainfo_payload, dict):
            release_date = str(mediainfo_payload.get("release_date") or "").strip()
        self._trace(
            "event",
            subscribe_id=event_data.get("subscribe_id"),
            username=event_data.get("username"),
            release_date=release_date,
        )
        if not self._enabled or self._dry_run or not self._instant_search:
            return
        sid = 0
        try:
            raw = event_data.get("subscribe_id") or event_data.get("id")
            if not raw and isinstance(event_data.get("subscribe"), dict):
                raw = event_data["subscribe"].get("id")
            sid = int(raw) if raw is not None else 0
        except (TypeError, ValueError):
            sid = 0
        if sid <= 0:
            return
        try:
            self._handle_subscribe_added(sid, release_date)
        except Exception as error:
            logger.error(f"【网盘订阅智能下载补丁】处理新增订阅事件异常：{error}")

    @eventmanager.register(EventType.PluginReload)
    def on_plugin_reload(self, event: Event) -> None:
        """上游插件被重载时，它的模块/类会被重新导入，枪版过滤要重新挂。"""
        try:
            data = getattr(event, "event_data", None) or {}
            pid = str(data.get("plugin_id") or "").strip().lower()
            if pid and pid not in {"cloudsubscribe", "cloudsubscribepatch"}:
                return
            if pid == "cloudsubscribepatch":
                return
            if self._enabled and self._exclude_cam and self._search_cam_patch:
                # 上游模块重载后可能换成新类，这里按新类重新套一层（幂等）
                self._restore_search_cam_patch()
                self._apply_search_cam_patch()
        except Exception as error:  # noqa: BLE001
            logger.debug(f"【网盘订阅智能下载补丁】处理插件重载事件失败：{error}")

    def _trace(self, stage: str, **extra: Any) -> None:
        """记录一条诊断轨迹（只存内存，最多 40 条），/status 可回读。"""
        row = {
            "at": datetime.now(pytz.timezone(settings.TZ)).strftime("%m-%d %H:%M:%S"),
            "stage": stage,
        }
        row.update(extra)
        with self._lock:
            self._event_trace.append(row)
            if len(self._event_trace) > 40:
                del self._event_trace[: len(self._event_trace) - 40]

    # ------------------------------------------------------------------
    # 批量订阅闸
    # ------------------------------------------------------------------
    def _acquire_gate(self, key: str) -> bool:
        """向批量闸要一个转存槽位；等不到（超时）返回 False。

        115 的写请求有 QPS 与冷却限制，一次加十几部片同时「取链接 + 转存」
        会直接把整个账号打进一小时冷却。这里把转存串起来：同一时刻最多
        `_instant_max_concurrent` 条在跑，两条之间至少隔 `_instant_gate_interval` 秒，
        其余的按到达顺序排队，最多等 `_GATE_MAX_WAIT_SECONDS`。
        """
        deadline = time.time() + _GATE_MAX_WAIT_SECONDS
        with self._gate_condition:
            while True:
                if self._gate_stopped:
                    return False
                now = time.time()
                limit = max(1, int(self._instant_max_concurrent or 1))
                gap = max(0, int(self._instant_gate_interval or 0))
                idle = (not self._gate_last_finish) or (
                    now - self._gate_last_finish >= gap
                )
                if len(self._gate_holders) < limit and idle:
                    self._gate_holders[key] = now
                    return True
                if now >= deadline:
                    return False
                wait = min(
                    float(_INSTANT_GATE_RETRY_SECONDS),
                    max(0.5, deadline - now),
                )
                self._gate_condition.wait(timeout=wait)

    def _release_gate(self, key: str) -> None:
        """交还槽位并唤醒排队中的订阅。"""
        with self._gate_condition:
            if self._gate_holders.pop(key, None) is not None:
                self._gate_last_finish = time.time()
            self._gate_condition.notify_all()

    def _upstream_state(self) -> Dict[str, Any]:
        """上游接管状态快照，供 /status 回读。

        让位分支到底为什么走或没走，光看日志很难分辨：是上游没开
        `takeover_new_subscribes`，还是接管时段没命中，抑或上游根本没运行。
        把判断的原料整个吐出来，一次就能对上。
        """
        cloud = self._cloud_plugin()
        if not cloud:
            return {"running": False}
        takes = bool(getattr(cloud, "_takeover_new_subscribes", False))
        take_over = getattr(cloud, "_is_takeover_active", None)
        active: Any = None
        if callable(take_over):
            try:
                active = bool(take_over())
            except Exception as error:
                active = f"error:{error}"
        return {
            "running": True,
            "takeover_new_subscribes": takes,
            "takeover_active": active,
            "block_system_subscribe": bool(
                getattr(cloud, "_block_system_subscribe", False)
            ),
            "block_window": (
                f"{getattr(cloud, '_block_start_time', '')}"
                f"-{getattr(cloud, '_block_end_time', '')}"
            ),
        }

    def _upstream_handles_new_subscribes(self, cloud: Any) -> bool:
        """上游助手会不会自己搜这条新订阅（会搜就别让本插件再转一份）。

        「网盘订阅助手」收到订阅新增事件后自己也会入队一次即时搜索
        （`on_subscribe_added` → `queue_subscribe_search`），两条链路互不知情，
        同一条订阅就会被转存两份——这正是聚影与 Dian115 各转一个的成因。
        上游开着 `takeover_new_subscribes` 且接管生效时，把分享类候选
        让给它，本插件只独占它做得不好的磁力/电驴离线。
        """
        takes = bool(getattr(cloud, "_takeover_new_subscribes", False))
        active: Any = None
        take_over = getattr(cloud, "_is_takeover_active", None)
        if callable(take_over):
            try:
                active = bool(take_over())
            except Exception as error:
                active = f"error:{error}"
        result = bool(takes and (active is True if active is not None else True))
        # 让位与否直接影响会不会重复转存，把这个判断的原料一起记下来，
        # 出问题时 /status 一眼能看出是上游没开接管还是接管时段没命中。
        self._trace("upstream_check", takes=takes, active=active, result=result)
        return result

    def _handle_subscribe_added(self, sid: int, release_date: str = "") -> None:
        cloud = self._cloud_plugin()
        if not cloud:
            logger.info("【网盘订阅智能下载补丁】网盘订阅助手未运行，跳过即时检索")
            return
        if not self._is_managed(cloud, sid):
            logger.info(
                f"【网盘订阅智能下载补丁】订阅 {sid} 不在助手纳管范围，跳过即时检索"
            )
            return
        key = str(sid)
        # 已经交回 PT 的订阅，放行期内不抢先；让它按 PT 流程走
        if self._is_released(key):
            return
        now = time.time()
        with self._lock:
            task = self._instant_tasks.get(key) or {}
            started = float(task.get("started_at") or 0)
            if started and now - started < _INSTANT_DEDUP_SECONDS:
                logger.debug(
                    f"【网盘订阅智能下载补丁】订阅 {sid} 刚做过即时检索，跳过重复广播"
                )
                return
            self._instant_tasks[key] = {"sid": sid, "started_at": now}
        threading.Thread(
            target=self._instant_worker,
            args=(sid, release_date),
            daemon=True,
            name=f"cloudsubscribe-patch-instant-{sid}",
        ).start()

    def _instant_worker(self, sid: int, release_date: str = "") -> None:
        """新增订阅的即时检索线程：搜网盘 → 按评分+缺集覆盖排序 → 直接提交。"""
        key = str(sid)
        name = key
        try:
            cloud = self._cloud_plugin()
            if not cloud:
                self._trace("instant_no_cloud", sid=sid)
                return
            subscribe = self._get_subscribe(sid)
            if not subscribe:
                self._trace("instant_no_subscribe", sid=sid)
                logger.info(
                    f"【网盘订阅智能下载补丁】订阅 {sid} 已不存在，跳过即时检索"
                )
                return
            name = str(getattr(subscribe, "name", "") or key)
            media_type = self._media_type(getattr(subscribe, "type", None))
            if media_type is None:
                self._trace("instant_no_media_type", sid=sid)
                return
            season = int(getattr(subscribe, "season", 1) or 1)
            # 剧集只追还没入库的集：已入库的集不再重复请求网盘
            # None = 缺集算不出来（没有媒体库也没有订阅记录），按全集检索兜底
            missing: Optional[List[int]] = None
            if media_type == MediaType.TV:
                missing = self._instant_missing_episodes(cloud, subscribe)
                if missing is not None and not missing:
                    self._trace("instant_no_missing", sid=sid, name=name)
                    logger.info(
                        f"【网盘订阅智能下载补丁】{name} 当前没有缺集，跳过即时检索"
                    )
                    return
            window = {
                "sid": sid,
                "name": name,
                "type": media_type.value,
                "season": season,
                "episodes": missing or None,
                "instant": True,
                "opened_by": "订阅新增即时检索",
            }
            self._trace("instant_search_start", sid=sid, name=name, missing=missing)
            candidates = self._search_cloud(cloud, subscribe, window)
            # 纯 PT 类候选本来就能直接下，即时检索只处理网盘/离线
            candidates = [
                item for item in candidates
                if self._tier_of(item) < 2
            ]
            if not candidates:
                self._trace("instant_no_candidate", sid=sid, name=name)
                logger.info(
                    f"【网盘订阅智能下载补丁】{name} 即时检索未搜到网盘资源，"
                    f"等 PT 首发后走等待对比"
                )
                return
            self._share_budget = _SHARE_CHECK_BUDGET
            alive = self._verify_candidates(cloud, candidates)
            if not alive:
                self._trace("instant_all_dead", sid=sid, name=name)
                logger.info(
                    f"【网盘订阅智能下载补丁】{name} 即时检索到的分享均已失效，"
                    f"等 PT 首发后走等待对比"
                )
                return
            if media_type == MediaType.TV and missing:
                alive = self._order_by_episode_coverage(alive, season, missing)
                if not alive:
                    logger.info(
                        f"【网盘订阅智能下载补丁】{name} 搜到的资源都不覆盖当前缺集，"
                        f"等 PT 首发后走等待对比"
                    )
                    return
            ranked = alive[:5]
            best = ranked[0]
            # 上映时间闸门：新片（上映未超过 N 天）即使即时命中也不立即转存，
            # 转成正式等待窗口继续对比择优、到期转最优；老片照旧立即转存。
            is_new, age_days = self._is_new_release(subscribe, release_date)
            if is_new:
                now = time.time()
                key = str(sid)
                with self._lock:
                    existing = self._windows.get(key)
                    if existing and float(existing.get("expire_at") or 0) > now:
                        # 已经有窗口在等了，别覆盖
                        self._trace(
                            "instant_new_window_exists", sid=sid, name=name,
                            age_days=age_days,
                        )
                        return
                    formal_window = {
                        "sid": sid,
                        "name": name,
                        "type": media_type.value,
                        "season": season,
                        "episodes": missing or None,
                        "start_at": now,
                        "expire_at": now + self._wait_hours * 3600,
                        "opened_by": "订阅新增即时检索（新片，走等待对比）",
                        "best": best,
                        "ranked": list(ranked),
                        "searches": 1,
                        "release_age_days": age_days,
                    }
                    self._windows[key] = formal_window
                    self._persist()
                self._trace(
                    "instant_new_to_window", sid=sid, name=name,
                    age_days=age_days, days=self._new_release_days,
                    best=best.get("title"), score=best.get("score"),
                )
                logger.info(
                    f"【网盘订阅智能下载补丁】{name} 是新片（上映 {age_days} 天，"
                    f"未超过 {self._new_release_days} 天），即时检索虽命中 "
                    f"{best.get('title')}，但转为等待窗口继续对比择优、到期转最优"
                )
                if self._notify:
                    self.post_message(
                        mtype="订阅",
                        title="【智能下载】新片先等对比",
                        text=(
                            f"{name}\n"
                            f"上映 {age_days} 天（未超过 {self._new_release_days} 天），"
                            f"先不立即转存，进入 {self._wait_hours:g} 小时等待窗口继续对比，"
                            f"到期转存最优版本。"
                        ),
                    )
                return
            logger.info(
                f"【网盘订阅智能下载补丁】{name} 订阅新增即时检索命中："
                f"{best.get('title')}（{best.get('tier_text')}，评分 {best.get('score')}），直接提交"
            )
            self._trace(
                "instant_submit", sid=sid, name=name,
                best=best.get("title"), score=best.get("score"),
            )
            self._submit_worker(window, cloud, list(ranked), name, sid)
        except Exception as error:
            self._trace("instant_error", sid=sid, name=name, error=str(error))
            logger.error(f"【网盘订阅智能下载补丁】{name} 即时检索异常：{error}")
        finally:
            with self._lock:
                task = self._instant_tasks.get(key)
                if task is not None:
                    # 留着 started_at 做 10 分钟幂等，别让同步/异步双播重复搜一次
                    task["finished_at"] = time.time()
                    self._instant_tasks[key] = task

    def _is_new_release(
            self, subscribe: Any, release_date: str = ""
    ) -> Tuple[bool, Optional[int]]:
        """判断订阅是否为「新片」：上映距今不足 N 天。

        release_date 优先用 SubscribeAdded 事件 payload 里的（订阅新增那一刻最全），
        拿不到再退回订阅卡自身。返回 ``(是否新片, 上映天数)``；天数算不出来时
        按老片处理（立即转存），避免把补片/老片卡进等待窗口。
        """
        if not self._release_age_gate:
            return False, None
        date_str = str(release_date or "").strip()
        if not date_str:
            try:
                date_str = str(getattr(subscribe, "release_date", "") or "").strip()
            except Exception:
                date_str = ""
        if not date_str:
            return False, None
        try:
            # release_date 形如 2026-04-22 / 2026-04 / 2026，取到日即可
            raw = date_str[:10].strip()
            if len(raw) >= 10:
                released = datetime.strptime(raw[:10], "%Y-%m-%d").date()
            elif len(raw) == 7:
                released = datetime.strptime(raw, "%Y-%m").date()
            elif len(raw) == 4:
                released = datetime.strptime(raw, "%Y").date()
            else:
                return False, None
            today = datetime.now(pytz.timezone(settings.TZ)).date()
            age_days = (today - released).days
        except Exception as error:
            logger.debug(
                f"【网盘订阅智能下载补丁】上映日期解析失败（{date_str}）：{error}，按老片处理"
            )
            return False, None
        return age_days < self._new_release_days, age_days

    def _instant_missing_episodes(
            self, cloud: Any, subscribe: Any
    ) -> Optional[List[int]]:
        """取订阅当前还没入库的集号。

        助手的 `_subscribe_missing_episodes` 在「算不出总集」和「一集不缺」时
        都返回空列表，两者分不开——照它返回空当「不用搜了」，遇到没有媒体库
        记录的新订阅就会把即时检索整个跳掉。这里自己算，只用两个明确信号：
        总集数取自订阅记录，已入库集优先读媒体库、没有媒体库记录时退回订阅
        自身的集数备注。返回 ``None`` 表示连总集都不知道，按全集检索。
        """
        try:
            season = int(getattr(subscribe, "season", 0) or 1)
            total = int(getattr(subscribe, "total_episode", 0) or 0)
            if total <= 0:
                return None
            start = max(1, int(getattr(subscribe, "start_episode", 1) or 1))
            expected = set(range(start, total + 1))
            mediainfo = cloud._sync_handler._subscribe_mediainfo(
                subscribe, MediaType.TV
            )
            existing: set = set()
            try:
                library = cloud._library_episodes(mediainfo, season)
            except Exception:
                library = None
            if library:
                existing = {int(e) for e in library if int(e) > 0}
            else:
                raw_note = getattr(subscribe, "note", None) or []
                if isinstance(raw_note, str):
                    raw_note = re.findall(r"\d+", raw_note)
                existing = {
                    int(value) for value in raw_note if str(value).isdigit()
                }
            # 媒体服务器没扫到、但 MP 已经 move 进库的集也算已有，
            # 否则缺集会一直把已入库的那一集算成缺
            existing |= set(self._organized_episodes(subscribe, season))
            return sorted(expected - existing)
        except Exception as error:
            logger.debug(
                f"【网盘订阅智能下载补丁】缺集计算失败，按全集检索：{error}"
            )
            return None

    def _order_by_episode_coverage(
            self, candidates: List[Dict[str, Any]], season: int, missing: List[int]
    ) -> List[Dict[str, Any]]:
        """剧集专用排序：先按缺集覆盖，再按原有评分/档位，且剔掉完全不覆盖的。"""
        targets = {int(e) for e in (missing or []) if int(e) > 0}
        if not targets:
            return candidates
        try:
            from app.plugins.cloudsubscribe.search.matching import (
                missing_episode_coverage,
            )
        except Exception:
            # 拿不到覆盖计算就按原顺序走，别把能转的资源挡掉
            return candidates
        scored: List[Tuple[int, int, Tuple, Dict[str, Any]]] = []
        for item in candidates:
            rank, covered = 1, set()
            try:
                rank, covered = missing_episode_coverage(
                    item.get("resource") or {}, season, targets
                )
            except Exception:
                rank, covered = 1, set()
            # 2 = 明确不覆盖任何缺集，转存纯属白跑
            if rank >= 2:
                continue
            scored.append((rank, -len(covered), self._candidate_sort_key(item), item))
        scored.sort(key=lambda entry: entry[:3])
        return [entry[3] for entry in scored]

    def _handle_resource_download(self, event_data: Any) -> None:
        cloud = self._cloud_plugin()
        if not cloud:
            return
        origin = str(getattr(event_data, "origin", "") or "")
        subscribe_info = self._parse_subscribe(origin)
        if not subscribe_info:
            return
        sid = int(subscribe_info.get("id") or 0)
        if sid <= 0:
            return
        if not self._is_managed(cloud, sid):
            return

        context = getattr(event_data, "context", None)
        meta = getattr(context, "meta_info", None) if context else None
        title = ""
        if context is not None:
            torrent_info = getattr(context, "torrent_info", None)
            title = str(getattr(torrent_info, "title", "") or "")

        episodes = sorted(int(e) for e in (getattr(event_data, "episodes", None) or []) if e)
        raw_type = getattr(meta, "type", None) or subscribe_info.get("type") or ""
        media_type = str(getattr(raw_type, "value", raw_type) or "")
        season = int(getattr(meta, "begin_season", 0) or subscribe_info.get("season") or 1)

        key = str(sid)
        now = time.time()
        # 已经交回 PT 的订阅：放行期内一律不拦、不再开新窗口
        if self._is_released(key):
            logger.debug(
                f"【网盘订阅智能下载补丁】{subscribe_info.get('name') or key} "
                f"已交回 PT，放行期内不再拦截：{title}"
            )
            return
        with self._lock:
            window = self._windows.get(key)
            if window:
                expire_at = float(window.get("expire_at") or 0)
                if now < expire_at:
                    # 窗口还没结束 → 继续拦
                    remain_hours = (expire_at - now) / 3600
                    event_data.cancel = True
                    event_data.source = "CloudSubscribePatch-等待网盘资源"
                    event_data.reason = (
                        f"正在等待网盘渠道更好的版本，剩余 {remain_hours:.1f} 小时；"
                        f"被拦下的 PT 资源：{title}"
                    )
                    if self._notify:
                        logger.debug(
                            f"【网盘订阅智能下载补丁】继续拦截 {window.get('name')}：{title}"
                        )
                    return
                # 已过期但巡检还没跑到：这里有 PT 资源正等着，就地收尾
                best = window.get("best") or {}
                if best:
                    # 窗口内已经攒到更好的网盘候选 → 拦下 PT，改走网盘
                    event_data.cancel = True
                    event_data.source = "CloudSubscribePatch-等待网盘资源"
                    event_data.reason = (
                        f"等待窗口已到期，改用网盘候选：{best.get('title')}"
                    )
                    logger.info(
                        f"【网盘订阅智能下载补丁】{window.get('name')} 窗口到期，"
                        f"改用网盘候选并拦下 PT：{title}"
                    )
                    # 提交动作由 _submit_best 自己起线程，别卡住下载链
                    self._submit_best(window, cloud)
                    return
                # 没有任何网盘候选 → 放行 PT
                logger.info(
                    f"【网盘订阅智能下载补丁】{window.get('name')} 等待窗口已过期且无网盘候选，放行 PT：{title}"
                )
                # 放行就得记放行期，否则这条被放过的 PT 资源会在几秒内
                # 再次触发事件、又开一个窗口拦回去
                self._mark_released(key)
                return

        # 第一次遇到 → 开窗并拦下
        window = {
            "sid": sid,
            "name": subscribe_info.get("name") or key,
            "type": media_type,
            "season": season,
            "episodes": episodes,
            "start_at": now,
            "expire_at": now + self._wait_hours * 3600,
            "opened_by": title,
            "best": None,
            "searches": 0,
        }
        with self._lock:
            self._windows[key] = window
            self._persist()
        event_data.cancel = True
        event_data.source = "CloudSubscribePatch-等待网盘资源"
        event_data.reason = (
            f"已开启 {self._wait_hours:g} 小时网盘等待窗口，暂不下载 PT 资源：{title}"
        )
        logger.info(
            f"【网盘订阅智能下载补丁】{window['name']} 开启等待窗口 "
            f"{self._wait_hours:g} 小时，拦下 PT 资源：{title}"
        )
        if self._notify:
            self.post_message(
                mtype="订阅",
                title="【智能下载】已推迟 PT 下载",
                text=(
                    f"{window['name']}\n"
                    f"PT 资源已拦下：{title}\n"
                    f"接下来 {self._wait_hours:g} 小时内会优先找网盘更好的版本，"
                    "到期仍没有合适的再走 PT。"
                ),
            )

    # ------------------------------------------------------------------
    # 巡检
    # ------------------------------------------------------------------
    def _reconcile_subscribe_notes(self) -> None:
        """把订阅的进度（note）跟真实入库情况对齐。

        MoviePilot 判订阅完不完成只看 note。note 少记一集（比如集数被记错、
        或上游从来没写），文件全都在库里也永远判不完整，订阅就一直挂着。
        这里按「整理历史里 move 过的集 + 媒体库索引」把缺的补回去。
        只补不退：索引扫库滞后少认几集时，也不会把 note 里的集删掉。
        """
        if not self._reconcile_notes or self._dry_run:
            return
        try:
            from app.db.subscribe_oper import SubscribeOper
            subscribes = SubscribeOper().list("R") or []
        except Exception as error:
            logger.debug(f"【网盘订阅智能下载补丁】读订阅列表失败：{error}")
            return
        cloud = self._cloud_plugin()
        for subscribe in subscribes:
            try:
                if self._media_type(getattr(subscribe, "type", None)) != MediaType.TV:
                    continue
                total = int(getattr(subscribe, "total_episode", 0) or 0)
                if total <= 0:
                    continue
                season = int(getattr(subscribe, "season", 0) or 1)
                start = max(1, int(getattr(subscribe, "start_episode", 1) or 1))
                expected = set(range(start, total + 1))
                known = set(self._organized_episodes(subscribe, season))
                handler = getattr(cloud, "_sync_handler", None) if cloud else None
                if handler:
                    try:
                        mediainfo = handler._subscribe_mediainfo(subscribe, MediaType.TV)
                        for value in cloud._library_episodes(mediainfo, season) or []:
                            if str(value).isdigit() and int(value) > 0:
                                known.add(int(value))
                    except Exception:
                        pass
                known &= expected
                current = {
                    int(item) for item in (getattr(subscribe, "note", None) or [])
                    if str(item).isdigit()
                }
                merged = sorted((current | known) & expected)
                if merged == sorted(current) or not merged:
                    continue
                SubscribeOper().update(subscribe.id, {"note": merged})
                logger.info(
                    f"【网盘订阅智能下载补丁】{getattr(subscribe, 'name', subscribe.id)} "
                    f"订阅进度已校正：{sorted(current)} → {merged}"
                )
            except Exception as error:
                logger.debug(
                    f"【网盘订阅智能下载补丁】校正订阅进度失败：{error}"
                )

    def _monitor_once(self):
        if not self._enabled:
            return
        cloud = self._cloud_plugin()
        if self._fix_media_dir and cloud:
            # 老周随时可能改目录配置，每轮刷新一次「带分类开关」的那条记录
            try:
                self._apply_media_dir_patch(cloud)
            except Exception as error:  # noqa: BLE001
                logger.debug(f"【网盘订阅智能下载补丁】刷新目录修正失败：{error}")
        if self._enabled and self._exclude_cam and self._search_cam_patch:
            # 上游插件可能被单独重载，补丁掉就重新挂一次（幂等）
            try:
                self._apply_search_cam_patch()
            except Exception as error:  # noqa: BLE001
                logger.debug(f"【网盘订阅智能下载补丁】刷新上游枪版过滤失败：{error}")
        with self._lock:
            keys = list(self._windows.keys())
            has_offline = bool(self._offline_tasks)
        # 没有窗口也要跑一次进度校正：文件早入库了、订阅却因为 note 少一集
        # 一直挂着的情况，靠窗口逻辑永远轮不到
        try:
            self._reconcile_subscribe_notes()
        except Exception as error:
            logger.error(f"【网盘订阅智能下载补丁】校正订阅进度出错：{error}")
        if not keys and not has_offline:
            return
        if not cloud:
            logger.warning("【网盘订阅智能下载补丁】未找到「网盘订阅助手」实例，本次巡检跳过")
            return

        # 离线任务先查：它们自己按 next_check_at 排期，跟等待窗口无关
        try:
            self._poll_offline_tasks(cloud)
        except Exception as error:
            logger.error(f"【网盘订阅智能下载补丁】离线任务巡检失败：{error}")

        now = time.time()
        for key in keys:
            with self._lock:
                window = self._windows.get(key)
            if not window:
                continue
            # 订阅本身已被删掉（测试或取消），窗口就不用再等下去了
            try:
                if not self._get_subscribe(int(window.get("sid") or 0)):
                    logger.info(
                        f"【网盘订阅智能下载补丁】{window.get('name')} 订阅已不存在，"
                        f"清掉等待窗口"
                    )
                    self._close_window(key)
                    continue
            except Exception:
                pass
            try:
                if now >= float(window.get("expire_at") or 0):
                    self._finalize(window, cloud)
                else:
                    self._scan_candidates(window, cloud)
            except Exception as error:
                logger.error(
                    f"【网盘订阅智能下载补丁】巡检 {window.get('name')} 失败：{error}"
                )

    def _scan_candidates(self, window: Dict[str, Any], cloud: Any) -> None:
        subscribe = self._get_subscribe(int(window.get("sid") or 0))
        if not subscribe:
            logger.info(
                f"【网盘订阅智能下载补丁】{window.get('name')} 订阅已不存在，关闭等待窗口"
            )
            self._close_window(str(window.get("sid")))
            return
        if str(getattr(subscribe, "state", "")) not in {"R", "P"}:
            logger.info(
                f"【网盘订阅智能下载补丁】{window.get('name')} 订阅状态为 "
                f"{getattr(subscribe, 'state', '')}，关闭等待窗口"
            )
            self._close_window(str(window.get("sid")))
            return

        candidates = self._search_cloud(cloud, subscribe, window)
        # 纯 PT 类候选本来就能直接下，没必要等窗口、也不进备选
        candidates = [
            item for item in candidates
            if self._tier_of(item) < 2
        ]
        if not candidates:
            logger.info(f"【网盘订阅智能下载补丁】{window.get('name')} 本次未搜到可用网盘资源")
            return
        # 聚合源（pansou 等）里的第三方分享经常在等待期内被取消，
        # 提前校验一遍，别让死链占住 best/ranked 的名额、白等到期
        self._share_budget = _SHARE_CHECK_BUDGET
        alive = self._verify_candidates(cloud, candidates)
        if not alive:
            logger.info(
                f"【网盘订阅智能下载补丁】{window.get('name')} 候选分享链接均已失效，本次不更新候选"
            )
            return
        # 剧集：先算「当前还缺哪几集」，再做覆盖过滤。
        # 不这么做的话，能补缺集的往往是需解锁的磁力/电驴（层级 1.5），
        # 而只到 E10 的整季分享层级 0、评分又高，永远排第一——结果是
        # 窗口里每轮都选中那个补不上缺集的分享，等到期放行 PT，缺集一直缺。
        missing: Optional[List[int]] = None
        if self._media_type(window.get("type")) == MediaType.TV:
            try:
                missing = self._instant_missing_episodes(cloud, subscribe)
            except Exception as error:
                logger.debug(
                    f"【网盘订阅智能下载补丁】{window.get('name')} 算缺集失败，"
                    f"退回开窗时的集数：{error}"
                )
                missing = [
                    int(item) for item in (window.get("episodes") or [])
                    if str(item).isdigit() and int(item) > 0
                ]
            if missing is not None and not missing:
                # 库里/进度里已经齐了，没必要继续拦 PT
                logger.info(
                    f"【网盘订阅智能下载补丁】{window.get('name')} "
                    f"已无缺集，关闭等待窗口并放行 PT"
                )
                self._mark_released(str(window.get("sid")))
                return
            if missing:
                before = len(alive)
                alive = self._order_by_episode_coverage(
                    alive, int(window.get("season") or 1), missing
                )
                self._trace(
                    "window_coverage", sid=int(window.get("sid") or 0),
                    missing=missing, kept=len(alive), total=before,
                )
                if not alive:
                    logger.info(
                        f"【网盘订阅智能下载补丁】{window.get('name')} "
                        f"本轮候选都不覆盖当前缺集 {missing}，"
                        f"先清掉旧候选继续等（别拿不覆盖的分享白转一遍）"
                    )
                    window["best"] = None
                    window["ranked"] = []
                    window["missing"] = list(missing)
                    window["searches"] = int(window.get("searches") or 0) + 1
                    with self._lock:
                        self._windows[str(window.get("sid"))] = window
                        self._persist()
                    return
            window["missing"] = list(missing or [])

        best = alive[0]
        old = window.get("best") or {}
        old_dead = self._is_best_dead(cloud, old)
        # 覆盖过滤后旧候选可能压根不在存活列表里（典型：只到 E10 的整季分享
        # 补不上 E11/E12）。这时只比排序键会把层级更低的旧候选当成「更优」，
        # 于是每轮都判 improved=False，真正的缺集资源永远没机会上位。
        old_alive = True
        if old:
            old_title = str(old.get("title") or "")
            old_url = str((old.get("resource") or {}).get("url") or "")
            old_alive = any(
                str(item.get("title") or "") == old_title
                and str((item.get("resource") or {}).get("url") or "") == old_url
                for item in alive
            )
        improved = (
            old_dead
            or not old
            or not old_alive
            or self._candidate_sort_key(best) < self._candidate_sort_key(old)
        )
        if improved:
            window["best"] = best
            # 留一截备选：万一最优候选解锁失败，还能顺位往下试
            window["ranked"] = alive[:5]
            logger.info(
                f"【网盘订阅智能下载补丁】{window.get('name')} 记录更优候选："
                f"{best.get('title')}（{best.get('tier_text')}，评分 {best.get('score')}）"
                + ("（原候选链接已失效，已替换）" if old_dead else "")
            )
        window["searches"] = int(window.get("searches") or 0) + 1
        with self._lock:
            self._windows[str(window.get("sid"))] = window
            self._persist()

        # 缺集只能靠「解锁/领取」才拿得到链接时，别傻等满等待窗口：
        # 这类资源（dian115 的 ed2k、需积分的分享）往往正是唯一能补新集的，
        # 而 PT 那边这部片可能压根还没出后几集——等到期也只会空手回归 PT。
        # 只在「确知有缺集」且开关打开时提前提交，避免平时乱花积分。
        # 已经有链接、只等丢进离线下载的磁力/电驴同理：PT 那边根本没有这几集，
        # 干等到期毫无意义，拿到就直接提交。
        ready_offline = (
            self._offline_enabled
            and self._is_offline_link(str((best.get("resource") or {}).get("url") or ""))
        )
        # 已就绪的离线候选不看 improved：它上轮可能已经是 best 了，
        # 而「已是 best」恰恰说明该提交；重复提交由 `_submit_best` 里的
        # submitting_at 去重兜住（2 小时内不会重复发）。
        # 需解锁/需领取的仍要求 improved，避免每轮重复去解锁花积分。
        unlockable = bool(best.get("need_unlock") or best.get("need_access"))
        if (
            self._auto_unlock_missing
            and missing
            and (
                (unlockable and improved)
                or (ready_offline and not unlockable)
            )
        ):
            points = self._as_int(best.get("unlock_points"), 0)
            if ready_offline and not (best.get("need_unlock") or best.get("need_access")):
                how = "离线下载"
            else:
                how = f"解锁（{points} 积分）" if best.get("need_unlock") else "免费领取"
            logger.info(
                f"【网盘订阅智能下载补丁】{window.get('name')} 缺集 {missing} "
                f"只能靠{how}补：{best.get('title')}，不等等待窗口，直接提交"
            )
            self._trace(
                "auto_unlock_missing", sid=int(window.get("sid") or 0),
                missing=list(missing), points=points,
                need_unlock=bool(best.get("need_unlock")),
                need_access=bool(best.get("need_access")),
                title=best.get("title"),
            )
            self._submit_best(window, cloud)
            return

        if self._submit_policy == "immediate" and improved:
            self._submit_best(window, cloud)

    def _finalize(self, window: Dict[str, Any], cloud: Any) -> None:
        best = window.get("best") or {}
        name = window.get("name") or window.get("sid")
        if best:
            submitted = self._submit_best(window, cloud)
            if submitted:
                return
        # 没有网盘资源（或提交失败）→ 收尾并重新触发 PT 搜索
        # 必须先记放行期，否则 PT 一搜到就被本插件重新开窗拦回去
        self._mark_released(str(window.get("sid")))
        if self._notify:
            self.post_message(
                mtype="订阅",
                title="【智能下载】等待期满，回归 PT",
                text=f"{name}\n网盘渠道未找到更合适的资源，已重新触发 PT 搜索下载。",
            )
        self._trigger_pt_search(int(window.get("sid") or 0), str(name))

    def _submit_best(self, window: Dict[str, Any], cloud: Any) -> bool:
        """挑出要先试的候选并起线程去提交、等同步链回真实结果。

        返回 True 表示「已经有人接手」，调用方不要再关窗或回归 PT——
        真正的成败由提交线程拿到同步链结果后再定。
        """
        name = window.get("name") or window.get("sid")
        ranked = window.get("ranked") or []
        if not ranked:
            best = window.get("best") or {}
            ranked = [best] if best else []
        if not ranked:
            return False
        if self._dry_run:
            best = ranked[0]
            logger.info(
                f"【网盘订阅智能下载补丁】干跑：将提交 {name} → "
                f"{best.get('title')}（{best.get('tier_text')}）"
            )
            return False

        sid = int(window.get("sid") or 0)
        key = str(sid)
        now = time.time()
        with self._lock:
            current = self._windows.get(key) or {}
            started = float(current.get("submitting_at") or 0)
            if started and now - started < _SUBMIT_STALE_SECONDS:
                logger.info(
                    f"【网盘订阅智能下载补丁】{name} 已有提交任务在跑，跳过重复提交"
                )
                return True
            current["submitting_at"] = now
            self._windows[key] = current
            self._persist()

        threading.Thread(
            target=self._submit_worker,
            args=(dict(window), cloud, list(ranked), str(name), sid),
            daemon=True,
            name="cloudsubscribe-patch-submit",
        ).start()
        return True

    def _submit_worker(
            self, window: Dict[str, Any], cloud: Any,
            ranked: List[Dict[str, Any]], name: str, sid: int
    ) -> None:
        """按名次依次提交，直到同步链确认真的转存成功；全失败再决定要不要回归 PT。"""
        key = str(sid)
        instant = bool(window.get("instant"))
        service = self._share_transfer_service(cloud)
        # 每条候选到底为什么没成，最后要原样告诉用户，别只剩「转存 0 个文件」
        failures: List[str] = []
        upstream_takes = self._upstream_handles_new_subscribes(cloud)
        # 上游助手自己也会为这条新订阅搜一次网盘（on_subscribe_added →
        # queue_subscribe_search），两条链路互相不知情，同一部片就会被转两份——
        # 这正是「聚影和 Dian115 各转一个」的成因。上游会接管时，分享类候选整个
        # 让给它，本插件只保留它做不了的磁力/电驴离线（它有离线分支但不写下载历史、
        # 也不会搬到中转目录）。
        if instant and upstream_takes:
            # 本轮有没有「分享类」候选（直链/需解锁网盘）。有就整轮交出去——
            # 上游本来就会搜到同一份并转存，本插件再动一次就是两份。
            # 只有当候选里一个分享类都没有、只剩磁力/电驴时，才轮到本插件干活。
            share_tiers = []
            for item in ranked:
                tier_value = item.get("tier")
                if tier_value is None:
                    tier_value = self._candidate_tier(dict(item.get("resource") or {}))
                share_tiers.append(float(tier_value))
            has_share = any(t < _OFFLINE_TIER for t in share_tiers)
            offline_only = [] if has_share else [
                item for item, t in zip(ranked, share_tiers) if t == _OFFLINE_TIER
            ]
            self._trace(
                "yield_plan", sid=sid, tiers=share_tiers,
                has_share=has_share, offline=len(offline_only),
            )
            if not offline_only:
                logger.info(
                    f"【网盘订阅智能下载补丁】{name} 本轮有网盘分享候选，"
                    f"整轮交给网盘订阅助手自己转存，本插件不重复转存"
                )
                self._trace("instant_skip_upstream", sid=sid, name=name)
                self._close_window(key)
                return
            logger.info(
                f"【网盘订阅智能下载补丁】{name} 分享类交给网盘订阅助手，"
                f"本插件只处理 {len(offline_only)} 个磁力/电驴候选"
            )
            ranked = offline_only
        try:
            for index, best in enumerate(ranked):
                resource = dict(best.get("resource") or {})
                if not resource:
                    continue
                # 等待期内分享可能已被取消，提交前强制重查一次（不吃 6 小时缓存）
                url = str(resource.get("url") or "").strip()
                # 磁力/电驴不查分享状态：115 的分享接口只认分享链接，
                # 拿 ed2k 去问必然判无效，能补缺集的离线候选就这么被扔了
                if url and service and not self._is_offline_link(url):
                    if self._check_share_alive(service, url, name, force=True) is False:
                        logger.info(
                            f"【网盘订阅智能下载补丁】{name} 第 {index + 1} 名链接已失效，顺位下一个"
                        )
                        failures.append(f"{best.get('title')}：分享链接已失效")
                        continue
                tier = best.get("tier")
                if tier is None:
                    tier = self._candidate_tier(resource)
                if float(tier) >= 2:
                    # 纯 PT 候选不交给网盘链：PT 本来就能直接下
                    logger.info(
                        f"【网盘订阅智能下载补丁】{name} 跳过第 {index + 1} 名"
                        f"（{best.get('tier_text') or 'PT'}），保留 PT 直下更省事"
                    )
                    continue
                # 批量闸：每条「取链接 + 转存」都是 115 的写请求，
                # 短时间连发十几条会直接踩风控冷却（整个账号一小时不能用），
                # 所以按队列拿槽位，拿不到就本轮跳过。
                gate_key = f"{key}:{index}"
                if not self._acquire_gate(gate_key):
                    logger.warning(
                        f"【网盘订阅智能下载补丁】{name} 排队等转存槽位超时，本轮跳过"
                    )
                    failures.append(f"{best.get('title')}：排队等转存槽位超时")
                    continue
                try:
                    if float(tier) == _OFFLINE_TIER:
                        # 磁力/电驴候选常常也挂在需解锁的网盘渠道下：dian115 给的
                        # 是 edk2 链接但要先花积分解锁才拿得到，url 这时还是空的。
                        # 不先解锁，`_submit_offline` 只会看到「候选没有离线链接」
                        # 直接判失败——原版就是这样把磁力渠道白白错过的。
                        if not str(resource.get("url") or "").strip():
                            if best.get("need_unlock"):
                                unlocked = self._unlock_resource(
                                    cloud, best, name, free=False
                                )
                                if not unlocked:
                                    failures.append(
                                        f"{best.get('title')}：解锁未拿到离线链接"
                                    )
                                    continue
                                resource = unlocked
                            elif best.get("need_access"):
                                claimed = self._claim_free_resource(cloud, best, name)
                                if not claimed:
                                    failures.append(
                                        f"{best.get('title')}：领取未拿到离线链接"
                                    )
                                    continue
                                resource = claimed
                            else:
                                # 延迟解析型（聚影这类渠道列表模式只回资源 ID）：
                                # 按 ID 换一次真实磁力链接再进离线下载
                                resolved = self._resolve_deferred_resource(
                                    cloud, best, name
                                )
                                if not resolved:
                                    failures.append(
                                        f"{best.get('title')}：没换到离线链接"
                                    )
                                    continue
                                resource = resolved
                        url = str(resource.get("url") or "").strip()
                        if url and not self._is_offline_link(url):
                            # 解锁/领取回来的是网盘分享链接而不是磁力/电驴
                            # （dian115 的「离线型分享」最爱这样），当场改走
                            # 分享转存，别等下一轮巡检再碰一次同样的坑。
                            logger.info(
                                f"【网盘订阅智能下载补丁】{name} 第 {index + 1} 名拿到的是"
                                f"网盘分享链接，改走转存：{best.get('title')}"
                            )
                            self._retag_resource(resource, url)
                            self._trace(
                                "offline_to_share", sid=sid, name=name[:30],
                                title=str(best.get("title") or "")[:50],
                                host=self._link_resource_type(url) or "unknown",
                            )
                            success, detail = self._transfer_and_confirm(
                                cloud, sid, resource, name
                            )
                            if success:
                                logger.info(
                                    f"【网盘订阅智能下载补丁】{name} 已确认转存："
                                    f"{best.get('title')}"
                                )
                                self._mark_released(key)
                                self._notify_transfer(best, name, detail, instant)
                                return
                            failures.append(f"{best.get('title')}：{detail}")
                            continue
                        blocked = self._offline_blocked_reason(url) if url else ""
                        if blocked:
                            logger.info(
                                f"【网盘订阅智能下载补丁】{name} 第 {index + 1} 名离线链接"
                                f"在黑名单里（{blocked}），跳过：{best.get('title')}"
                            )
                            failures.append(f"{best.get('title')}：离线此前失败（{blocked}）")
                            continue
                        # 磁力/电驴：不交给上游同步链，直接进 115 离线下载，
                        # 先落到本插件的中转目录，由本插件自己轮询、
                        # 下完搬到上游保存目录，再补一条 MP 下载历史。
                        submitted, detail = self._submit_offline(
                            cloud, sid, window, best, resource, name
                        )
                        if not submitted:
                            failures.append(f"{best.get('title')}：{detail}")
                            continue
                        # 离线任务都提交成功了，PT 那边就没必要再等下去：
                        # 记一段放行期，否则 PT 一搜到资源又会开新窗口拦回去
                        self._mark_released(key)
                        if self._notify:
                            self.post_message(
                                mtype="订阅",
                                title=("【智能下载】订阅新增，已提交网盘离线下载"
                                       if instant else "【智能下载】已提交网盘离线下载"),
                                text=(
                                    f"{name}\n"
                                    f"资源：{best.get('title')}\n"
                                    f"来源：{best.get('source') or '网盘'}"
                                    f"（{best.get('tier_text') or ''}）\n"
                                    f"评分：{best.get('score')}\n"
                                    f"文件大小：{best.get('size_text') or '未知'}\n"
                                    f"状态：{detail}"
                                ),
                            )
                        return
                    # 只有当它真排到前面、马上要提交了，才花积分/领链接；
                    # 搜索与比价阶段全程不解锁。
                    if best.get("need_unlock"):
                        logger.info(
                            f"【网盘订阅智能下载补丁】{name} 第 {index + 1} 名需解锁"
                            f"（{best.get('unlock_points') or 0} 积分），确认采用后才解锁："
                            f"{best.get('title')}"
                        )
                        unlocked = self._unlock_resource(cloud, best, name, free=False)
                        if not unlocked:
                            failures.append(f"{best.get('title')}：解锁未拿到链接")
                            continue
                        resource = unlocked
                    elif best.get("need_access"):
                        logger.info(
                            f"【网盘订阅智能下载补丁】{name} 第 {index + 1} 名免费待领取，"
                            f"开始获取链接：{best.get('title')}"
                        )
                        # 免费待领取的候选得先在这里领一次，把 url 补上再交出去
                        claimed = self._claim_free_resource(cloud, best, name)
                        if not claimed:
                            failures.append(f"{best.get('title')}：领取未拿到链接")
                            continue
                        resource = claimed
                    success, detail = self._transfer_and_confirm(cloud, sid, resource, name)
                    if not success:
                        logger.warning(
                            f"【网盘订阅智能下载补丁】{name} 第 {index + 1} 名转存未成功"
                            f"（{detail}），顺位下一个：{best.get('title')}"
                        )
                        failures.append(f"{best.get('title')}：{detail}")
                        continue
                    logger.info(
                        f"【网盘订阅智能下载补丁】{name} 已确认转存：{best.get('title')}"
                    )
                    # 分享转存走的是上游同步链，它自己会记订阅进度、判完成，
                    # 这里只补放行期，别重复写一遍进度
                    self._mark_released(key)
                    self._notify_transfer(best, name, detail, instant)
                    return
                finally:
                    self._release_gate(gate_key)
            self._all_candidates_failed(key, name, sid, failures, instant=instant)
        except Exception as error:
            logger.error(f"【网盘订阅智能下载补丁】{name} 提交线程异常：{error}")
            # 异常也要收尾，否则窗口每轮巡检都会重试同一个坏候选
            failures.append(f"提交线程异常：{error}")
            self._all_candidates_failed(key, name, sid, failures, instant=instant)
        finally:
            with self._lock:
                current = self._windows.get(key)
                if current is not None:
                    current.pop("submitting_at", None)
                    self._persist()

    def _transfer_and_confirm(
            self, cloud: Any, sid: int,
            resource: Dict[str, Any], name: str
    ) -> Tuple[bool, str]:
        """把候选交给同步链并等它回来，用真实转存数判定成败。

        原插件的 `start_selected_resources` 只是把任务丢进线程池，
        它返回的 success 只代表「入队成功」——之前正是这样把死链当成功，
        通知发了、窗口关了，实际转存 0 个文件。这里改成同步等结果。
        """
        if sid <= 0:
            return False, "订阅 ID 无效"
        sync = getattr(cloud, "sync_subscribes", None)
        if not callable(sync):
            return False, "网盘订阅助手版本不支持同步执行，无法确认结果"
        snapshot: Dict[str, Any] = {}
        try:
            # manual_upgrade=False 必须显式传：带订阅 ID 的手动提交在
            # `_do_api_vue_start_manual_sync` 里会被默认注入 manual_upgrade=True，
            # 走进洗版分支——网盘里找不到旧文件时直接 return 0，
            # 既不转存也不报错，正是「转存 0 个文件」的元凶之一。
            sync(
                subscribe_id=sid,
                manual_resources=[resource],
                result=snapshot,
                wait_for_slot=True,
                manual_upgrade=False,
            )
        except Exception as error:
            return False, f"调用同步链异常：{error}"
        if not isinstance(snapshot, dict) or not snapshot:
            return False, "同步链没有返回执行结果"
        message = str(snapshot.get("message") or "").strip()
        data = snapshot.get("data") or {}
        try:
            transferred = int(data.get("transferred") or 0)
        except (TypeError, ValueError):
            transferred = 0
        if not snapshot.get("success"):
            return False, message or "同步链执行失败"
        if transferred > 0:
            return True, f"已转存 {transferred} 个文件"
        # 网盘文件先入离线/待就绪队列也属于成功，真正下载由网盘自己慢慢来
        if "已提交" in message and (
                "等待就绪" in message or "等待下载" in message or "网盘任务" in message
        ):
            return True, message
        return False, message or "未转存任何文件"

    def _notify_transfer(
            self, best: Dict[str, Any], name: str, detail: str, instant: bool
    ) -> None:
        """转存成功后发通知（离线改走转存时也走这里，口径保持一致）。"""
        if not self._notify:
            return
        self.post_message(
            mtype="订阅",
            title=("【智能下载】订阅新增，已有网盘资源，已直接转存"
                   if instant else "【智能下载】已选用网盘资源"),
            text=(
                f"{name}\n"
                f"资源：{best.get('title')}\n"
                f"来源：{best.get('source') or '网盘'}"
                f"（{best.get('tier_text') or ''}）\n"
                f"评分：{best.get('score')}\n"
                f"文件大小：{best.get('size_text') or '未知'}\n"
                f"状态：{detail or '已转存'}"
            ),
        )

    # ------------------------------------------------------------------
    # 磁力/电驴离线下载
    # ------------------------------------------------------------------
    @staticmethod
    def _link_resource_type(url: str) -> str:
        """按链接本身判断资源类型，判断不了就返回空串。

        上游 `search/types.py` 也是这套判据（先 magnet、再 ed2k、再按域名
        查 TYPE_HOSTS）。补丁这里自己算一遍，是为了不看渠道脸色：
        dian115 会把「离线型分享」标成 magnet/ed2k，可解锁后真正吐出来的
        往往是 `https://115.com/s/xxxx` 这种网盘分享链接——只信
        `resource_type` 就会把分享链接当磁力丢进 115 离线下载，
        被 `drive/p115/offline.py` 判「ED2K/Magnet 链接格式无效」直接失败。
        """
        raw = str(url or "").strip()
        if not raw:
            return ""
        # 先问上游（`search/types.py` 那张域名表是它自己在维护的）
        try:
            from app.plugins.cloudsubscribe.search.types import (
                resource_type_from_url,
            )
            detected = resource_type_from_url(raw)
            if detected:
                return str(detected)
        except Exception:
            pass
        # 上游问不到（没装、版本旧、导入异常）再自己兜底
        lowered = raw.lower()
        if lowered.startswith("ed2k://"):
            return "ed2k"
        if lowered.startswith("magnet:?"):
            return "magnet"
        if lowered.endswith(".torrent"):
            return "torrent"
        try:
            host = str(urlparse(raw).hostname or "").lower()
        except ValueError:
            return ""
        for domain in _SHARE_HOSTS_115:
            if host == domain or host.endswith(f".{domain}"):
                return "115"
        return ""

    @classmethod
    def _is_offline_link(cls, url: str) -> bool:
        """这条链接能不能进 115 离线下载。

        上游 `drive/p115/offline.py` 只认两种：`ed2k://` 开头的电驴链接，
        和带 info_hash 的磁力链接。网盘分享、http(s) 直链一律不收。
        """
        return cls._link_resource_type(url) in {"ed2k", "magnet"}

    @classmethod
    def _split_offline_links(cls, url: Any) -> List[str]:
        """把候选里的离线链接拆成一条条，别整块塞给 115。

        dian115 的离线型分享一条资源常带好几十集的 ed2k（换行分隔），
        整块提交时上游 `parse_ed2k_link` 拿整段去 fullmatch 必然不中，
        只回一句「ED2K/Magnet 链接格式无效」，一集都下不了。
        """
        raw = str(url or "")
        if not raw:
            return []
        # 电驴链接的文件名里本来就带空格，不能按空白切：按 `|/` 收尾切，
        # 磁力按空白/换行切（它的参数里没有裸空格）。
        parts: List[str] = []
        for match in re.finditer(r"ed2k://[^\r\n]*?\|/", raw, re.IGNORECASE):
            parts.append(match.group(0).strip())
        for match in re.finditer(r"magnet:\?\S+", raw, re.IGNORECASE):
            parts.append(match.group(0).strip())
        # 去重保序
        seen: set = set()
        unique: List[str] = []
        for item in parts:
            if item in seen:
                continue
            seen.add(item)
            unique.append(item)
        return unique

    def _offline_download_service(self, cloud: Any) -> Optional[Any]:
        """取上游的 115 离线下载能力（`OfflineDownloadOperations`）。"""
        for holder in (getattr(cloud, "_sync_handler", None), cloud):
            service = getattr(holder, "_offline_download", None) if holder else None
            if service and callable(getattr(service, "add_offline_download", None)):
                return service
        return None

    def _offline_tasks_service(self, cloud: Any) -> Optional[Any]:
        """取上游的 115 离线任务查询/删除能力（`OfflineTaskOperations`）。"""
        handler = getattr(cloud, "_sync_handler", None)
        for holder in (handler, cloud):
            if not holder:
                continue
            candidate = getattr(holder, "_offline_tasks", None)
            if candidate and callable(getattr(candidate, "get_offline_task_list_snapshot", None)):
                return candidate
        return None

    def _offline_blocked_reason(self, url: str) -> str:
        """这条离线链接是否在黑名单里；在就返回原因，不在返回空串。"""
        digest = self._offline_hash(url)
        if not digest:
            return ""
        now = time.time()
        with self._lock:
            item = self._offline_failed.get(digest)
            if not item:
                return ""
            if float(item.get("until") or 0) <= now:
                self._offline_failed.pop(digest, None)
                self._persist()
                return ""
            return str(item.get("reason") or "此前离线下载失败过")

    def _block_offline(
            self, url: str, title: str, reason: str, cloud: Any = None
    ) -> None:
        """把一条离线链接拉黑（按 info_hash，持久化），并同步告诉上游。"""
        digest = self._offline_hash(url)
        if not digest:
            return
        now = time.time()
        with self._lock:
            self._offline_failed[digest] = {
                "hash": digest,
                "url": str(url)[:300],
                "title": title,
                "reason": reason,
                "until": now + _OFFLINE_BLACKLIST_TTL,
            }
            self._persist()
        logger.info(
            f"【网盘订阅智能下载补丁】离线资源加入黑名单"
            f"（{_OFFLINE_BLACKLIST_TTL // 3600} 小时）：{title}，原因：{reason}"
        )
        if cloud is None:
            try:
                cloud = self._cloud_plugin()
            except Exception:  # noqa: BLE001
                cloud = None
        handler = getattr(cloud, "_sync_handler", None) if cloud else None
        adder = getattr(handler, "_add_offline_blacklist", None) if handler else None
        if callable(adder):
            try:
                adder(url, reason)
            except Exception as error:  # noqa: BLE001
                logger.debug(f"【网盘订阅智能下载补丁】写入上游离线黑名单失败：{error}")

    @staticmethod
    def _delete_offline_task(tasks_service: Any, digest: str) -> None:
        """删掉 115 上一条卡死的离线任务（失败不影响流程）。"""
        deleter = getattr(tasks_service, "delete_offline_task", None) if tasks_service else None
        if not callable(deleter) or not digest:
            return
        try:
            deleter(digest)
            logger.info(f"【网盘订阅智能下载补丁】已删除 115 上卡死的离线任务：{digest}")
        except Exception as error:  # noqa: BLE001
            logger.debug(f"【网盘订阅智能下载补丁】删除 115 离线任务失败：{error}")

    @staticmethod
    def _offline_hash(url: str) -> str:
        """取磁力/电驴链接的 info_hash，统一大写十六进制。

        115 的离线任务 id 就是这里的哈希：ed2k 取链接里那一段文件哈希
        （`ed2k://|file|名字|大小|<32位哈希>|`），磁力取 btih。
        早先误用了不存在的 `P115OfflineDownload`，异常后整段回退到
        `extract_magnet_hash`，把 ed2k 的 32 位哈希当 base32 解码成另一个值，
        于是任务永远对不上号、离线文件永远搬不动——务必按链接类型分开算。
        """
        raw = str(url or "").strip()
        if not raw:
            return ""
        is_ed2k = raw.lower().startswith("ed2k://")
        try:
            from app.plugins.cloudsubscribe.drive.p115.offline import (
                OfflineDownloadService,
            )
            info = (
                OfflineDownloadService.parse_ed2k_link(raw)
                if is_ed2k else OfflineDownloadService.parse_magnet_link(raw)
            )
            if info and info.get("hash"):
                return str(info["hash"]).upper()
        except Exception:
            pass
        if is_ed2k:
            # 回退：ed2k 链接第 5 段是文件哈希（1 起算：ed2k / file / 名字 / 大小 / 哈希 / ...）
            parts = raw.replace("｜", "|").split("|")
            if len(parts) >= 5 and re.fullmatch(r"[0-9A-Fa-f]{32}", parts[4].strip()):
                return parts[4].strip().upper()
            return ""
        try:
            from app.plugins.cloudsubscribe.utils.magnet import extract_magnet_hash
            hashed = str(extract_magnet_hash(raw) or "").upper()
            if hashed:
                return hashed
        except Exception:
            pass
        # 回退：直接抓 btih（32 位 base32 或 40 位十六进制），不依赖上游导入
        match = re.search(r"urn:btih:([0-9A-Za-z]+)", raw, re.IGNORECASE)
        if not match:
            return ""
        btih = match.group(1).upper()
        if len(btih) == 40:
            return btih
        if len(btih) == 32:
            try:
                return base64.b32decode(btih).hex().upper()
            except Exception:
                return btih
        return ""

    def _offline_upstream_path(self, cloud: Any) -> str:
        """上游「网盘订阅助手」配置的保存目录（分享转存与离线共用的那个）。"""
        handler = getattr(cloud, "_sync_handler", None)
        for holder in (handler, cloud):
            if not holder:
                continue
            for name in ("_cloud_transfer_path", "cloud_transfer_path"):
                value = getattr(holder, name, None)
                if value:
                    return str(value).strip().rstrip("/") or "/"
        return "/待整理"

    def _submit_offline(
            self, cloud: Any, sid: int, window: Dict[str, Any],
            best: Dict[str, Any], resource: Dict[str, Any], name: str
    ) -> Tuple[bool, str]:
        """把磁力/电驴丢进 115 离线下载，落到本插件的中转目录。

        离线任务提交后立刻进 `self._offline_tasks` 持久化，由巡检线程
        `_poll_offline_tasks` 决定什么时候搬到上游保存目录。
        """
        service = self._offline_download_service(cloud)
        if not service:
            return False, "网盘订阅助手没有提供离线下载能力"
        url = str(resource.get("url") or "").strip()
        if not url:
            return False, "候选没有离线链接"
        # 只有磁力/电驴/种子能进 115 离线下载。解锁后拿到的若其实是网盘分享
        # 链接（115.com/s/…），说明该走分享转存，硬塞离线只会被
        # `offline.py` 判「ED2K/Magnet 链接格式无效」，白烧一次接口调用。
        if not self._is_offline_link(url):
            return False, "拿到的是网盘分享链接，不是离线链接"
        title = str(best.get("title") or "").strip()
        # 失败/卡死的链接不再重复提交（上游把「任务已存在」当成功，提交了也是白搭）
        blocked = self._offline_blocked_reason(url)
        if blocked:
            return False, f"此前离线失败过，已跳过（{blocked}）"
        staging = self._offline_staging_path or self._offline_upstream_path(cloud)
        # 一条候选常常带着一整串 ed2k（dian115 的离线型分享就按集拼换行），
        # 必须逐条提交：整块塞进去上游拿全文去 fullmatch 正则，必然判格式无效。
        links = self._split_offline_links(url)
        if not links:
            return False, "候选没有可用的离线链接"
        accepted: List[str] = []
        rejections: List[str] = []
        # 115 对「同 hash 任务已存在」直接当成功跳过（上游 add_offline_downloads_batch
        # 把 existing_hashes 记进 success_hashes），所以重新订阅后选中同一个卡死
        # 磁力会拿到一个假成功——任务在 115 上还是那条 0% 老任务。这里先查一遍
        # 现有任务：同 hash 且创建时间早于本次提交（超过宽限期）或 0% 卡住的，
        # 直接判卡死、拉黑并删任务，不再提交。
        tasks_service = self._offline_tasks_service(cloud)
        snapshot = {}
        if tasks_service:
            try:
                snapshot = tasks_service.get_offline_task_list_snapshot(force=True) or {}
            except Exception as error:
                logger.debug(f"【网盘订阅智能下载补丁】查离线任务列表失败：{error}")
        task_items = snapshot.get("tasks") if isinstance(snapshot, dict) else None
        if not isinstance(task_items, (list, tuple)):
            task_items = []
        existing_tasks = {
            str(item.get("id") or "").upper(): item
            for item in task_items
            if isinstance(item, dict) and item.get("id")
        }
        now_probe = time.time()
        for link in list(links):
            digest = self._offline_hash(link)
            existing = existing_tasks.get(digest) if digest else None
            if not existing:
                continue
            add_time = float(existing.get("add_time") or 0)
            percent = float(existing.get("percent") or 0)
            completed = bool(existing.get("completed"))
            if completed:
                continue
            # 已存在且还没下完：只要不是刚提交的（超过宽限期），一律算卡死——
            # 正常任务 30 分钟内总该有进度，超过就是拖不动
            stale = add_time > 0 and now_probe - add_time > _OFFLINE_EXISTING_GRACE_SECONDS
            if stale:
                reason = (
                    f"115 上同一条离线任务仍是 {percent:g}%（已存在 "
                    f"{(now_probe - add_time) / 3600:.1f} 小时），判为卡死"
                )
                self._block_offline(link, title, reason, cloud)
                self._delete_offline_task(tasks_service, digest)
                links = [item for item in links if self._offline_hash(item) != digest]
        if not links:
            return False, "链接在 115 上已卡死，已拉黑（24 小时内不再重试）"
        for link in links:
            try:
                # 平台文件名只对单文件 ed2k 有意义；磁力是整包，交给网盘自己命名
                target_name = None
                if link.lower().startswith("ed2k://") and len(links) == 1:
                    target_name = title or None
                if service.add_offline_download(link, staging, target_name=target_name):
                    accepted.append(link)
                else:
                    rejections.append(link)
            except Exception as error:
                rejections.append(link)
                logger.warning(
                    f"【网盘订阅智能下载补丁】{name} 离线任务提交异常（{link[:60]}…）：{error}"
                )
        if not accepted:
            return False, "115 离线下载未接受该任务（可能非会员或链接无效）"
        upstream = self._offline_upstream_path(cloud)
        now = time.time()
        with self._lock:
            for link in accepted:
                link_name = self._offline_link_name(link)
                link_episode = self._episode_from_name(link_name)
                digest = (
                    self._offline_hash(link)
                    or hashlib.md5(link.encode("utf-8")).hexdigest().upper()
                )
                pending_key = f"offline:{digest}:{sid}"
                self._offline_tasks[pending_key] = {
                    "pending_key": pending_key,
                    "sid": sid,
                    "name": name,
                    "title": title,
                    "url": link,
                    "file_name": link_name,
                    "episode": link_episode,
                    "hash": digest,
                    "staging": staging,
                    "upstream": upstream,
                    "season": window.get("season"),
                    "episodes": (
                        [link_episode] if link_episode
                        else list(window.get("episodes") or [])
                    ),
                    "media_type": str(window.get("type") or ""),
                    "submitted_at": now,
                    "next_check_at": now + _OFFLINE_POLL_FAST_SECONDS,
                    "checks": 0,
                }
            self._persist()
        logger.info(
            f"【网盘订阅智能下载补丁】{name} 离线任务已提交 {len(accepted)} 条"
            f"（被拒 {len(rejections)} 条）：{title} → {staging}（下完搬到 {upstream}）"
        )
        detail = (
            f"已提交 115 离线下载 {len(accepted)} 条，暂存于 {staging}，"
            f"完成后自动移至 {upstream}"
        )
        if rejections:
            detail += f"（{len(rejections)} 条链接 115 未接受）"
        return True, detail

    def _poll_offline_tasks(self, cloud: Any) -> None:
        """巡检在等的离线任务：完成就搬到上游保存目录，失败就认栽。"""
        if not self._offline_tasks:
            return
        now = time.time()
        with self._lock:
            keys = [
                key for key, item in self._offline_tasks.items()
                if float(item.get("next_check_at") or 0) <= now
            ]
        for key in keys:
            with self._lock:
                record = dict(self._offline_tasks.get(key) or {})
            if not record:
                continue
            try:
                self._check_offline_task(cloud, key, record)
            except Exception as error:
                logger.error(
                    f"【网盘订阅智能下载补丁】离线任务 {record.get('title')} 巡检失败：{error}"
                )

    def _check_offline_task(
            self, cloud: Any, key: str, record: Dict[str, Any]
    ) -> None:
        tasks_service = None
        handler = getattr(cloud, "_sync_handler", None)
        for holder in (handler, cloud):
            if not holder:
                continue
            candidate = getattr(holder, "_offline_tasks", None)
            if candidate and callable(getattr(candidate, "get_offline_task_list_snapshot", None)):
                tasks_service = candidate
                break
        digest = str(record.get("hash") or "").upper()
        task: Dict[str, Any] = {}
        tasks: List[Dict[str, Any]] = []
        if tasks_service:
            snapshot = tasks_service.get_offline_task_list_snapshot(force=True) or {}
            raw_tasks = snapshot.get("tasks") if isinstance(snapshot, dict) else None
            if isinstance(raw_tasks, (list, tuple)):
                tasks = [dict(item) for item in raw_tasks if isinstance(item, dict)]
        for item in tasks:
            if digest and str(item.get("id") or "").upper() == digest:
                task = item
                break
        if not task:
            # 哈希对不上时的退路：早先版本的 ed2k 哈希算错过，
            # 照记录里保存的链接重新算一次，再不行就按文件名精确匹配。
            recomputed = self._offline_hash(str(record.get("url") or ""))
            if recomputed and recomputed != digest:
                for item in tasks:
                    if str(item.get("id") or "").upper() == recomputed:
                        task = item
                        logger.info(
                            f"【网盘订阅智能下载补丁】离线任务哈希已修正："
                            f"{digest} → {recomputed}"
                        )
                        with self._lock:
                            current = self._offline_tasks.get(key)
                            if current is not None:
                                current["hash"] = recomputed
                                self._persist()
                        break
        if not task:
            wanted = str(record.get("title") or "").strip()
            if wanted:
                for item in tasks:
                    if str(item.get("name") or "").strip() == wanted:
                        task = item
                        break
        title = record.get("title") or record.get("name")
        if not task:
            # 网盘那边还没列出来（刚提交时有延迟），继续等
            self._reschedule_offline(key, record, now=None)
            return
        if task.get("failed"):
            logger.info(
                f"【网盘订阅智能下载补丁】离线任务失败，放弃：{title}"
                f"（{task.get('status_text') or '下载失败'}）"
            )
            self._block_offline(
                str(record.get("url") or ""), str(title or ""),
                f"115 离线下载失败（{task.get('status_text') or '下载失败'}）", cloud,
            )
            self._drop_offline(key, notify_text=(
                f"{record.get('name')}\n离线资源：{title}\n"
                f"结果：115 离线下载失败（{task.get('status_text') or '下载失败'}），已放弃"
            ))
            return
        if not task.get("completed"):
            percent = float(task.get("percent") or 0)
            add_time = float(task.get("add_time") or 0)
            now_ts = time.time()
            # 0% 不动、任务又早于本次提交超过阈值 → 判卡死：拉黑并删任务，
            # 否则 6 小时超时后会再选回同一候选、再吃一次「任务已存在」的假成功
            if percent <= 0 and add_time > 0 and now_ts - add_time >= _OFFLINE_STALL_SECONDS:
                reason = (
                    f"115 离线任务卡在 0%（已 {(now_ts - add_time) / 3600:.1f} 小时）"
                )
                logger.info(
                    f"【网盘订阅智能下载补丁】离线任务卡死，拉黑并删除：{title}（{reason}）"
                )
                self._block_offline(str(record.get("url") or ""), str(title or ""), reason, cloud)
                self._delete_offline_task(tasks_service, digest)
                self._drop_offline(key, notify_text=(
                    f"{record.get('name')}\n离线资源：{title}\n"
                    f"结果：{reason}，已放弃并拉黑（24 小时内不再选它）"
                ))
                return
            logger.debug(
                f"【网盘订阅智能下载补丁】离线任务进度：{title} {percent:g}%"
            )
            self._reschedule_offline(key, record, now=None)
            return
        # 下载完成 → 搬到上游保存目录
        moved, detail = self._relocate_offline(cloud, record, task)
        if moved:
            self._drop_offline(key, notify_text=(
                f"{record.get('name')}\n离线资源：{title}\n"
                f"结果：离线下载完成，已移至 {record.get('upstream')}\n"
                f"接下来由 MoviePilot 照常整理入库"
            ))
        else:
            logger.warning(
                f"【网盘订阅智能下载补丁】离线文件搬迁未成功（{detail}），稍后再试：{title}"
            )
            self._reschedule_offline(key, record, now=time.time())

    _VIDEO_SUFFIXES = frozenset({
        "mkv", "mp4", "ts", "avi", "m2ts", "mov", "wmv", "rmvb", "flv", "iso",
    })

    def _offline_staging_files(
            self, query: Any, task: Dict[str, Any], staging: str
    ) -> List[Any]:
        """列出离线任务在中转目录里的文件：优先按任务精确定位，退回落目录扫。"""
        files: List[Any] = []
        try:
            files = query.list_offline_task_files(task, staging) or []
        except Exception as error:
            logger.debug(f"【网盘订阅智能下载补丁】按任务定位离线文件失败：{error}")
        if files:
            return list(files)
        return list(query.list_files_recursive(staging, max_depth=6) or [])

    def _offline_videos(self, files: List[Any]) -> List[Any]:
        """只挑视频文件；目录、字幕、样片一律跳过。"""
        videos: List[Any] = []
        for item in files or []:
            if not item or getattr(item, "is_directory", False):
                continue
            name = str(getattr(item, "name", "") or "")
            if "." not in name:
                continue
            if name.rsplit(".", 1)[-1].lower() in self._VIDEO_SUFFIXES:
                videos.append(item)
        return videos

    @classmethod
    def _offline_link_name(cls, link: str) -> str:
        """从磁力/电驴链接里取出它自己的文件名（ed2k 第三段就是文件名）。"""
        raw = str(link or "").strip()
        if not raw:
            return ""
        if raw.lower().startswith("ed2k://"):
            parts = raw.split("|")
            # ed2k://|file|<名字>|<大小>|<哈希>|/
            if len(parts) >= 3 and parts[2]:
                return parts[2].strip()
            return ""
        try:
            from urllib.parse import parse_qs, unquote
            query = raw.split("?", 1)[1] if "?" in raw else ""
            name = (parse_qs(query).get("dn") or [""])[0]
            return unquote(name).strip()
        except Exception:
            return ""

    def _organized_episodes(
            self, subscribe: Any, season: int
    ) -> List[int]:
        """MoviePilot 已经整理入库（move）过的集号。

        媒体服务器扫库慢的时候 `_library_episodes` 只认得旧集数，缺集会
        一直算错、反复去搜已经入库的那一集。整理历史是 MP 自己写的账。
        """
        name = str(getattr(subscribe, "name", "") or "").strip()
        if not name:
            return []
        try:
            from app.db.transferhistory_oper import TransferHistoryOper
            rows = TransferHistoryOper().get_by_title(name) or []
        except Exception as error:
            logger.debug(f"【网盘订阅智能下载补丁】查整理历史失败：{error}")
            return []
        found: set = set()
        for row in rows:
            if not getattr(row, "status", False):
                continue
            if str(getattr(row, "mode", "") or "").lower() != "move":
                continue
            dest = str(getattr(row, "dest", "") or "")
            if not dest:
                continue
            if season > 0:
                raw_seasons = str(getattr(row, "seasons", "") or "")
                if raw_seasons:
                    matched = re.search(r"(\d{1,2})", raw_seasons)
                    if matched and int(matched.group(1)) != season:
                        continue
            episode = self._episode_from_name(dest)
            if episode > 0:
                found.add(episode)
        return sorted(found)

    def _offline_episode_in_history(
            self, record: Dict[str, Any], episode: int
    ) -> bool:
        """MoviePilot 的整理历史里有没有这一集的成功入库记录。

        比媒体服务器索引和网盘目录都准：MP 自己整理成功就会写一条 move 记录，
        记录里带 seasons/episodes。媒体服务器扫库滞后时这条记录早就在了。
        """
        if episode <= 0:
            return False
        try:
            from app.db.transferhistory_oper import TransferHistoryOper
        except Exception as error:
            logger.debug(f"【网盘订阅智能下载补丁】用不了整理历史：{error}")
            return False
        name = str(record.get("name") or "").strip()
        title = str(record.get("title") or "").strip()
        season = self._as_int(record.get("season"), 1) or 1
        for keyword in (name, title):
            if not keyword:
                continue
            try:
                rows = TransferHistoryOper().get_by_title(keyword) or []
            except Exception as error:
                logger.debug(f"【网盘订阅智能下载补丁】查整理历史失败：{error}")
                continue
            for row in rows:
                if not getattr(row, "status", False):
                    continue
                episodes = str(getattr(row, "episodes", "") or "")
                seasons = str(getattr(row, "seasons", "") or "")
                if seasons and f"S{season:02d}" not in seasons.upper():
                    continue
                if re.search(rf"[Ee]0*{episode}(?!\d)", episodes):
                    logger.info(
                        f"【网盘订阅智能下载补丁】整理历史里已有第 {episode} 集入库记录："
                        f"{getattr(row, 'date', '')} → {getattr(row, 'dest', '')}"
                    )
                    return True
        return False

    def _offline_media_dir(
            self, cloud: Any, record: Dict[str, Any]
    ) -> str:
        """算出这一集在网盘媒体库里应该落在哪个目录（用上游自己的规则）。"""
        handler = getattr(cloud, "_sync_handler", None)
        if not handler:
            return ""
        subscribe = self._get_subscribe(int(record.get("sid") or 0))
        if not subscribe:
            return ""
        target = getattr(handler, "_platform_target", None)
        if not callable(target):
            return ""
        try:
            mediainfo = handler._subscribe_mediainfo(subscribe, MediaType.TV)
            root = str(getattr(handler, "_CLOUD_MEDIA_ROOT", "/") or "/")
            season = int(record.get("season") or getattr(subscribe, "season", 1) or 1)
            episode = self._episode_from_name(
                str(record.get("file_name") or record.get("title") or "")
            ) or self._as_int(record.get("episode"), 0) or None
            cloud_dir, _ = target(
                root, subscribe, mediainfo,
                str(record.get("file_name") or record.get("title") or ""),
                season=season, episode=episode,
            )
        except Exception as error:
            logger.debug(f"【网盘订阅智能下载补丁】算媒体库目录失败：{error}")
            return ""
        return str(cloud_dir or "")

    def _offline_episode_on_disk(
            self, cloud: Any, record: Dict[str, Any], episode: int
    ) -> bool:
        """媒体库那个目录里到底有没有这一集的文件。

        比 Emby 的集数索引可靠：文件已经整理进去了，媒体服务器常常要过一阵
        才扫到，光看索引会一直以为「还没入库」而无限重试。
        """
        cloud_dir = self._offline_media_dir(cloud, record)
        if not cloud_dir:
            logger.info(
                "【网盘订阅智能下载补丁】算不出媒体库目录，跳过实盘判定"
                f"（handler={bool(getattr(cloud, '_sync_handler', None))}）"
            )
            return False
        handler = getattr(cloud, "_sync_handler", None)
        query = getattr(handler, "_cloud_query", None) if handler else None
        if not query:
            return False
        try:
            files = query.list_files_recursive(cloud_dir, max_depth=2) or []
        except Exception as error:
            logger.debug(f"【网盘订阅智能下载补丁】列媒体库目录失败：{error}")
            return False
        logger.info(
            f"【网盘订阅智能下载补丁】媒体库实盘判定：目录 {cloud_dir} 下 {len(files)} 个文件，找第 {episode} 集"
        )
        for item in files:
            name = str(getattr(item, "name", "") or "")
            if self._episode_from_name(name) == episode:
                logger.info(
                    f"【网盘订阅智能下载补丁】媒体库目录里已有第 {episode} 集：{name}"
                    f"（{cloud_dir}），媒体服务器还没扫到，按入库处理"
                )
                return True
        return False

    def _offline_library_episodes(
            self, cloud: Any, record: Dict[str, Any]
    ) -> List[int]:
        """媒体库里已经有这一季的哪些集（索引 + 整理历史两路合并）。"""
        found: set = set()
        subscribe = self._get_subscribe(int(record.get("sid") or 0))
        handler = getattr(cloud, "_sync_handler", None)
        if subscribe and handler:
            try:
                mediainfo = handler._subscribe_mediainfo(subscribe, MediaType.TV)
                season = int(record.get("season") or getattr(subscribe, "season", 1) or 1)
                for value in cloud._library_episodes(mediainfo, season) or []:
                    if str(value).isdigit() and int(value) > 0:
                        found.add(int(value))
            except Exception as error:
                logger.debug(f"【网盘订阅智能下载补丁】读媒体库集数失败：{error}")
        name = str(record.get("name") or "").strip()
        if name:
            try:
                from app.db.transferhistory_oper import TransferHistoryOper
                rows = TransferHistoryOper().get_by_title(name) or []
            except Exception:
                rows = []
            season = self._as_int(record.get("season"), 0)
            for row in rows:
                if getattr(row, "status", None) is False:
                    continue
                dest = str(getattr(row, "dest", "") or "")
                if not dest:
                    continue
                raw_seasons = str(getattr(row, "seasons", "") or "")
                if season > 0 and raw_seasons:
                    matched = re.search(r"(\d{1,2})", raw_seasons)
                    if matched and int(matched.group(1)) != season:
                        continue
                episode = self._episode_from_name(dest)
                if episode > 0:
                    found.add(episode)
        return sorted(found)

    def _offline_episode_in_library(
            self, cloud: Any, record: Dict[str, Any]
    ) -> bool:
        """这一集是不是已经进媒体库了。

        文件被 MoviePilot 整理入库后就不在中转目录、也不在上游保存目录了，
        旧逻辑只认这两个地方，于是一直报「还没有视频文件」永不收尾。
        """
        episode = self._episode_from_name(
            str(record.get("file_name") or record.get("title") or "")
        ) or self._as_int(record.get("episode"), 0)
        if episode <= 0:
            episodes = record.get("episodes")
            if isinstance(episodes, (list, tuple)) and len(episodes) == 1:
                episode = self._as_int(episodes[0], 0)
        if episode <= 0:
            return False
        subscribe = self._get_subscribe(int(record.get("sid") or 0))
        if not subscribe:
            return False
        handler = getattr(cloud, "_sync_handler", None)
        if not handler:
            return False
        try:
            mediainfo = handler._subscribe_mediainfo(subscribe, MediaType.TV)
            season = int(record.get("season") or getattr(subscribe, "season", 1) or 1)
            library = cloud._library_episodes(mediainfo, season) or []
        except Exception as error:
            logger.debug(f"【网盘订阅智能下载补丁】查媒体库集数失败：{error}")
            return False
        known = {int(e) for e in library if str(e).isdigit()}
        if episode not in known:
            # 媒体服务器扫库有延迟，索引里没有时再看两处：MP 自己的整理历史
            # （最准，不受媒体库根目录配错影响）、网盘媒体库目录实盘
            if (self._offline_episode_in_history(record, episode)
                    or self._offline_episode_on_disk(cloud, record, episode)):
                return True
        logger.info(
            f"【网盘订阅智能下载补丁】查媒体库：第 {episode} 集"
            f"{'在' if episode in known else '不在'}库里（库里共 {len(known)} 集：{sorted(known)[:20]}）"
        )
        return episode in known

    def _offline_upstream_has(
            self, query: Any, record: Dict[str, Any], upstream: str
    ) -> str:
        """上游目录里是否已经有这条任务的文件，有就返回文件名。"""
        own = str(record.get("file_name") or "").strip()
        if not own:
            # 1.1.26 之前落盘的老任务没有 file_name 字段，退回用标题认领
            own = str(record.get("title") or "").strip()
        if not own:
            return ""
        own_lower = own.lower()
        own_stem = own_lower.rsplit(".", 1)[0]
        try:
            files = query.list_files_recursive(upstream, max_depth=6) or []
        except Exception as error:
            logger.debug(f"【网盘订阅智能下载补丁】列上游目录失败：{error}")
            return ""
        for item in files:
            name = str(getattr(item, "name", "") or "")
            lowered = name.lower()
            if lowered == own_lower or lowered.rsplit(".", 1)[0] == own_stem:
                return name
        return ""

    @staticmethod
    def _episode_from_name(name: str) -> int:
        """从文件名里认集数：S01E11 / E11 / 第11集 / EP11 都认。"""
        raw = str(name or "")
        if not raw:
            return 0
        for pattern in (
            r"[Ss]\d{1,2}[Ee](\d{1,4})",
            r"[Ee][Pp]?(\d{1,4})",
            r"第\s*(\d{1,4})\s*[集话話]",
        ):
            match = re.search(pattern, raw)
            if match:
                try:
                    value = int(match.group(1))
                except (TypeError, ValueError):
                    continue
                if value > 0:
                    return value
        return 0

    def _offline_claimed(self, record: Dict[str, Any], file_name: str) -> bool:
        """别的离线任务已经认领过这个文件没。

        一条 dian115 资源带一集一条链接时，两个任务的中转目录是同一个，
        谁先跑完就把目录里的文件全搬走，后一个永远搬不到、一直重试。
        """
        for other in list(self._offline_tasks.values()):
            if other is record:
                continue
            if str(other.get("pending_key") or "") == str(record.get("pending_key") or ""):
                continue
            if str(other.get("file_name") or "") == file_name:
                return True
            if str(other.get("title") or "") == file_name:
                return True
        return False

    def _relocate_offline(
            self, cloud: Any, record: Dict[str, Any], task: Dict[str, Any]
    ) -> Tuple[bool, str]:
        """把已下完的离线文件从中转目录搬到上游保存目录，并补写下载历史。"""
        handler = getattr(cloud, "_sync_handler", None)
        query = getattr(handler, "_cloud_query", None) if handler else None
        mutations = getattr(handler, "_cloud_mutations", None) if handler else None
        if not query or not mutations:
            return False, "网盘订阅助手没有提供文件查询/移动能力"
        staging = str(record.get("staging") or "/").rstrip("/") or "/"
        upstream = str(record.get("upstream") or "/").rstrip("/") or "/"
        if staging == upstream:
            # 没配中转目录（或配成同一个）：文件本来就在保存目录里，
            # 只补下载历史，别自己搬自己
            files = self._offline_staging_files(query, task, staging)
            videos = self._offline_videos(files)
            for item in videos:
                self._record_offline_history(
                    cloud, record, upstream, str(getattr(item, "name", "") or "")
                )
            if videos:
                # 历史补完就把订阅进度也结掉：媒体库里有片却不推进度的话，
                # MoviePilot 会一直把这个订阅挂在下载中，永远不收尾
                self._confirm_subscribe_progress(
                    cloud, int(record.get("sid") or 0), record
                )
            return (bool(videos), f"文件已在 {upstream}，已补下载历史"
                    if videos else "中转目录里还没有视频文件")
        try:
            files = self._offline_staging_files(query, task, staging)
        except Exception as error:
            return False, f"列目录失败：{error}"
        videos = self._offline_videos(files)
        # 同一个中转目录里可能躺着好几个任务的产物（一条 dian115 资源
        # 按集拆成多个离线任务时就是这样）。只搬属于自己这条链接的文件，
        # 已被别的任务认领的一律跳过，否则先跑完的那个会把整目录搬空，
        # 后面的任务永远搬不到、不停重试。
        own_name = str(record.get("file_name") or "").strip()
        if own_name:
            own_stem = own_name.rsplit(".", 1)[0].lower()
            videos = [
                item for item in videos
                if str(getattr(item, "name", "") or "").lower() == own_name.lower()
                or str(getattr(item, "name", "") or "").rsplit(".", 1)[0].lower() == own_stem
            ]
        videos = [
            item for item in videos
            if not self._offline_claimed(record, str(getattr(item, "name", "") or ""))
        ]
        if not videos:
            # 中转目录空了不一定是没下完：同一个中转目录里别的任务可能
            # 已经把它一起搬走了（旧版本不加区分地整目录搬）。这时去上游
            # 目录看一眼，自己的文件已经在那儿就算完成，别每 2 分钟空转重试。
            already = self._offline_upstream_has(query, record, upstream)
            if already:
                logger.info(
                    f"【网盘订阅智能下载补丁】中转目录里没有，但 {already} 已在上游"
                    f" {upstream}，按完成处理：{record.get('title')}"
                )
                self._record_offline_history(cloud, record, upstream, already)
                self._confirm_subscribe_progress(
                    cloud, int(record.get("sid") or 0), record
                )
                return True, f"文件已在上游 {upstream}"
            if self._offline_episode_in_library(cloud, record):
                logger.info(
                    f"【网盘订阅智能下载补丁】这一集已经在媒体库里了，按完成处理："
                    f"{record.get('file_name') or record.get('title')}"
                )
                # 收尾时把库里已有的整季集数一起回写：一次只写自己这一集的话，
                # 另一集要是先被记错/漏记，订阅会永远差一集收不了尾
                merged = self._offline_library_episodes(cloud, record)
                own = self._episode_from_name(
                    str(record.get("file_name") or record.get("title") or "")
                ) or self._as_int(record.get("episode"), 0)
                if own > 0 and own not in merged:
                    merged.append(own)
                done = dict(record)
                if merged:
                    done["episodes"] = sorted(merged)
                self._confirm_subscribe_progress(
                    cloud, int(record.get("sid") or 0), done, episode=None,
                )
                return True, "文件已整理进媒体库"
            return False, "中转目录里还没有视频文件"
        moved_count = 0
        for item in videos:
            file_name = str(getattr(item, "name", "") or "")
            try:
                result = mutations.move_file(item, upstream, file_name)
            except Exception as error:
                logger.warning(
                    f"【网盘订阅智能下载补丁】移动 {file_name} 失败：{error}"
                )
                continue
            if result:
                moved_count += 1
                self._record_offline_history(cloud, record, upstream, file_name)
        if not moved_count:
            return False, "一个文件都没搬过去"
        logger.info(
            f"【网盘订阅智能下载补丁】离线文件已搬到 {upstream}："
            f"{moved_count} 个（{record.get('title')}）"
        )
        self._confirm_subscribe_progress(
            cloud, int(record.get("sid") or 0), record
        )
        return True, f"已移动 {moved_count} 个文件"

    def _record_offline_history(
            self, cloud: Any, record: Dict[str, Any],
            path: str, file_name: str
    ) -> None:
        """补一条 MP 下载历史，让 MoviePilot 认得出这条已经下过。"""
        handler = getattr(cloud, "_sync_handler", None)
        recorder = getattr(handler, "_record_download_history", None) if handler else None
        if not callable(recorder):
            logger.debug("【网盘订阅智能下载补丁】上游没有暴露下载历史记录能力，跳过")
            return
        sid = int(record.get("sid") or 0)
        subscribe = self._get_subscribe(sid)
        if not subscribe:
            logger.debug("【网盘订阅智能下载补丁】订阅已不存在，跳过下载历史补写")
            return
        media_type = self._media_type(record.get("media_type")) or getattr(
            subscribe, "type", None
        )
        try:
            mediainfo = handler._subscribe_mediainfo(subscribe, media_type)
        except Exception as error:
            logger.debug(f"【网盘订阅智能下载补丁】取媒体信息失败：{error}")
            return
        if not mediainfo:
            return
        try:
            recorder(
                mediainfo=mediainfo,
                subscribe=subscribe,
                path=path,
                download_hash=str(record.get("hash") or ""),
                torrent_name=str(record.get("title") or file_name),
                share_url=str(record.get("url") or ""),
                torrent_description=file_name,
            )
        except Exception as error:
            logger.warning(f"【网盘订阅智能下载补丁】补写下载历史失败：{error}")

    def _confirm_subscribe_progress(
            self, cloud: Any, sid: int, record: Dict[str, Any],
            episode: Optional[int] = None
    ) -> None:
        """转存成功/离线搬完后，推一次订阅进度并尝试收尾。

        优先复用「网盘订阅助手」自己的完成链（它和上游转存走的是同一套，
        能顺带写到系统订阅历史）；拿不到上游能力时退回直接写 note，
        再不行就触发一次 MP 自己的订阅搜索，让它照常判定媒体库是否已有。
        """
        sid = int(sid or 0)
        if sid <= 0:
            return
        subscribe = self._get_subscribe(sid)
        if not subscribe:
            logger.debug(
                f"【网盘订阅智能下载补丁】订阅 {sid} 已不存在，跳过完成判定"
            )
            return
        # 老记录里 media_type 可能是 "MediaType.UNKNOWN" 这类枚举字符串，
        # 认不出来就退回订阅自己的类型，别拿 None 去识别媒体
        media_type = (
            self._media_type(record.get("media_type"))
            or self._media_type(getattr(subscribe, "type", None))
        )
        if media_type is None:
            logger.debug(
                f"【网盘订阅智能下载补丁】订阅 {sid} 认不出媒体类型，跳过进度回写"
            )
            return
        handler = getattr(cloud, "_sync_handler", None)
        sub_handler = getattr(handler, "_subscribe_handler", None) if handler else None
        finisher = getattr(sub_handler, "check_and_finish_subscribe", None)
        mediainfo = None
        if handler is not None:
            try:
                mediainfo = handler._subscribe_mediainfo(subscribe, media_type)
            except Exception as error:
                logger.debug(f"【网盘订阅智能下载补丁】取媒体信息失败：{error}")
        episodes: List[int] = []
        if episode:
            episodes = [int(episode)]
        elif isinstance(record.get("episodes"), (list, tuple, set)):
            episodes = [
                int(item) for item in record.get("episodes")
                if str(item).isdigit() and int(item) > 0
            ]
        if not episodes:
            if media_type == MediaType.TV:
                # 剧集拿不准这次到底落了哪几集就别乱写进度，
                # 写错会把没下全的订阅直接判完成
                logger.debug(
                    f"【网盘订阅智能下载补丁】订阅 {sid} 不知道具体集数，跳过进度回写"
                )
                return
            episodes = [1]
        if callable(finisher) and mediainfo:
            try:
                remaining = finisher(
                    subscribe=subscribe, mediainfo=mediainfo,
                    success_episodes=list(episodes),
                )
                logger.info(
                    f"【网盘订阅智能下载补丁】{getattr(subscribe, 'name', sid)} "
                    f"订阅进度已更新（剩余缺集 {remaining}）"
                )
                # 上游那套是按媒体服务器索引算的：扫库滞后时，已经下完入库的集
                # 它不认，note 里就一直缺着一集、订阅永远收不了尾。这里把确认
                # 过的集补进 note（note 记的就是「已下载集数」）。
                self._merge_subscribe_note(sid, subscribe, episodes)
                return
            except Exception as error:
                logger.warning(
                    f"【网盘订阅智能下载补丁】推订阅进度失败，退回写 note：{error}"
                )
        # 退回方案：直接把进度写进 note，让 MP 的完成判定能看得到
        try:
            current = {
                int(item) for item in (getattr(subscribe, "note", None) or [])
                if str(item).isdigit()
            }
            merged = sorted(current | {int(item) for item in episodes})
            if merged != sorted(current):
                SubscribeOper().update(sid, {"note": merged})
                logger.info(
                    f"【网盘订阅智能下载补丁】{getattr(subscribe, 'name', sid)} "
                    f"已补写订阅进度：{merged}"
                )
        except Exception as error:
            logger.warning(f"【网盘订阅智能下载补丁】写订阅进度失败：{error}")

    def _merge_subscribe_note(
            self, sid: int, subscribe: Any, episodes: List[int]
    ) -> None:
        """把确认完成的集号并进订阅的 note。"""
        wanted = {int(item) for item in (episodes or []) if int(item) > 0}
        if not wanted:
            return
        try:
            fresh = self._get_subscribe(sid) or subscribe
            current = {
                int(item) for item in (getattr(fresh, "note", None) or [])
                if str(item).isdigit()
            }
            merged = sorted(current | wanted)
            if merged == sorted(current):
                return
            from app.db.subscribe_oper import SubscribeOper
            SubscribeOper().update(sid, {"note": merged})
            logger.info(
                f"【网盘订阅智能下载补丁】{getattr(fresh, 'name', sid)} "
                f"已补全订阅进度：{merged}"
            )
        except Exception as error:
            logger.warning(f"【网盘订阅智能下载补丁】补订阅进度失败：{error}")

    def _reschedule_offline(
            self, key: str, record: Dict[str, Any], now: Optional[float]
    ) -> None:
        now = time.time() if now is None else float(now)
        checks = int(record.get("checks") or 0) + 1
        elapsed = now - float(record.get("submitted_at") or now)
        if elapsed >= _OFFLINE_GIVE_UP_SECONDS:
            logger.info(
                f"【网盘订阅智能下载补丁】离线任务超时放弃：{record.get('title')}"
            )
            reason = f"离线下载超过 {_OFFLINE_GIVE_UP_SECONDS // 3600} 小时仍未完成"
            self._block_offline(
                str(record.get("url") or ""), str(record.get("title") or ""), reason,
            )
            self._drop_offline(key, notify_text=(
                f"{record.get('name')}\n离线资源：{record.get('title')}\n"
                f"结果：离线下载超过 {_OFFLINE_GIVE_UP_SECONDS // 3600} 小时仍未完成，已放弃"
            ))
            return
        interval = (
            _OFFLINE_POLL_FAST_SECONDS
            if elapsed < _OFFLINE_POLL_FAST_UNTIL
            else _OFFLINE_POLL_SLOW_SECONDS
        )
        with self._lock:
            current = self._offline_tasks.get(key)
            if current is not None:
                current["checks"] = checks
                current["next_check_at"] = now + interval
                self._persist()

    def _drop_offline(self, key: str, notify_text: str = "") -> None:
        with self._lock:
            self._offline_tasks.pop(key, None)
            self._persist()
        if notify_text and self._notify:
            self.post_message(
                mtype="订阅",
                title="【智能下载】离线下载结果",
                text=notify_text,
            )

    def _all_candidates_failed(
            self, key: str, name: str, sid: int,
            failures: Optional[List[str]] = None,
            instant: bool = False
    ) -> None:
        """候选全部转存失败：窗口还有时间就清空候选等下一轮，没时间就回归 PT。

        `instant=True` 表示这次是「订阅新增即时检索」，此时等待窗口根本还没开、
        PT 也没命中过，谈不上「放弃网盘回归 PT」——什么都不做，等 PT 首次命中
        资源时再照旧开窗比对即可。
        """
        now = time.time()
        with self._lock:
            window = self._windows.get(key) or {}
            expire_at = float(window.get("expire_at") or 0)
            if window and now < expire_at:
                window["best"] = None
                window["ranked"] = []
                self._windows[key] = window
                self._persist()
            else:
                window = {}
        if window:
            logger.info(
                f"【网盘订阅智能下载补丁】{name} 候选全部转存失败，"
                f"窗口内继续等待新的网盘资源"
            )
            return
        if instant:
            detail = "；".join((failures or [])[:3])
            logger.info(
                f"【网盘订阅智能下载补丁】{name} 即时检索候选全部转存失败，"
                f"等 PT 首发后走等待对比"
                + (f"（{detail}）" if detail else "")
            )
            return
        self._mark_released(key)
        detail_lines = "\n".join(f"· {item}" for item in (failures or [])[:5])
        if self._notify:
            self.post_message(
                mtype="订阅",
                title="【智能下载】网盘候选转存失败，回归 PT",
                text=(
                    f"{name}\n"
                    f"已放弃网盘渠道并重新触发 PT 搜索下载。\n"
                    + (f"各候选失败原因：\n{detail_lines}" if detail_lines else "窗口内没有可用候选。")
                ),
            )
        self._trigger_pt_search(sid, name)

    def _claim_free_resource(
            self, cloud: Any, best: Dict[str, Any], name: str
    ) -> Optional[Dict[str, Any]]:
        """兼容旧名：免费待领取与需积分解锁都走同一套换链接流程。"""
        return self._unlock_resource(cloud, best, name, free=True)

    def _unlock_resource(
            self, cloud: Any, best: Dict[str, Any], name: str,
            free: bool = False
    ) -> Optional[Dict[str, Any]]:
        """把「还没有真实链接」的网盘候选换成可转存的直链。

        两种候选都会走到这里：
          * need_access   —— 免费待领取，unlock_points <= 0
          * need_unlock   —— 需要积分解锁，unlock_points > 0
        只有排到第一名、真要提交了才调它，搜索/比价阶段全程不解锁
        （所以每次等待窗口只会消耗第一名的积分，不会为陪跑的候选白花钱）。

        原插件 1.1.4 在这里只对 need_access 调渠道接口，need_unlock 只打一行
        「开始解锁」的日志就往下走，候选带着空 url 进同步链，在
        `_resolve_candidate_resource_url` 里被 `can_unlock` / 预算检查挡掉，
        最终表现为「转存 0 个文件」——这就是 1.1.5 要修的第二个坑。
        """
        resource = dict(best.get("resource") or {})
        source = str(resource.get("source") or best.get("source") or "").strip()
        if not source or not resource:
            return None
        label = "领取" if free else "解锁"
        try:
            search_handler = cloud._search_handler
            if not search_handler.can_unlock(source):
                logger.warning(
                    f"【网盘订阅智能下载补丁】{name} 渠道 {source} 不支持{label}，跳过"
                )
                self._trace(
                    "unlock_skip", name=name[:30], source=source,
                    reason="can_unlock=False", title=str(best.get("title") or "")[:50],
                )
                return None
            unlocked = search_handler.unlock_resource(
                source, resource, search_label=f"智能下载补丁·{name}"
            )
        except Exception as error:
            logger.error(
                f"【网盘订阅智能下载补丁】{name} {label}资源失败：{error}"
            )
            self._trace(
                "unlock_error", name=name[:30], source=source,
                error=str(error)[:120], title=str(best.get("title") or "")[:50],
            )
            return None
        url = ""
        if isinstance(unlocked, str):
            url = unlocked.strip()
        elif isinstance(unlocked, dict):
            url = str(unlocked.get("url") or "").strip()
        if not url:
            logger.warning(
                f"【网盘订阅智能下载补丁】{name} {label}未拿到链接：{best.get('title')}"
            )
            self._trace(
                "unlock_empty", name=name[:30], source=source,
                result_type=type(unlocked).__name__,
                title=str(best.get("title") or "")[:50],
            )
            return None
        resource["url"] = url
        resource["need_access"] = False
        resource["need_unlock"] = False
        resource["is_unlocked"] = True
        # 解锁拿到的链接类型可能与候选声明的不一样：dian115 的「离线型分享」
        # 标的是 magnet/ed2k，真解锁后吐出来的常是 115 分享页链接。
        # 这里按链接本身重算一次类型，否则后面还会按老类型进离线下载分支，
        # 撞上「ED2K/Magnet 链接格式无效」白丢一次提交。
        self._retag_resource(resource, url)
        logger.info(
            f"【网盘订阅智能下载补丁】{name} 已{label}拿到链接：{best.get('title')}"
            f"（{resource.get('resource_type') or '未知类型'}）"
        )
        return resource

    @classmethod
    def _retag_resource(cls, resource: Dict[str, Any], url: str) -> None:
        """按真实链接改写资源类型与档位字段（拿链接之后必须做一次）。"""
        detected = cls._link_resource_type(url)
        if not detected:
            return
        declared = str(resource.get("resource_type") or "").strip().lower()
        if detected == declared:
            return
        resource["resource_type"] = detected
        # 档位缓存是搜索阶段按老类型算的，一起清掉，交给 `_candidate_tier` 重算
        resource.pop("tier", None)

    def _resolve_deferred_resource(
            self, cloud: Any, best: Dict[str, Any], name: str
    ) -> Optional[Dict[str, Any]]:
        """把延迟解析型候选（只有资源 ID）换成带真实链接的资源字典。

        聚影这类渠道在列表模式里只回 `resource_id`，链接要等真要转存时
        再按 ID 换一次；走的是同一条 unlock 链（渠道只有 RESOURCE_RESOLVE
        能力时，上游 `SearchProvider.unlock` 内部会 fallback 到 resolve）。
        """
        resource = dict(best.get("resource") or {})
        if not resource:
            return None
        if not self._deferred_identifier(resource):
            return None
        resolved = self._unlock_resource(cloud, best, name, free=False)
        if not resolved:
            return None
        resolved_url = str(resolved.get("url") or "").strip()
        if not resolved_url:
            return None
        logger.info(
            f"【网盘订阅智能下载补丁】{name} 延迟解析型候选已换到链接："
            f"{best.get('title')}"
        )
        return resolved

    def _trigger_pt_search(self, sid: int, name: str) -> None:
        if sid <= 0:
            return

        def _run():
            try:
                logger.info(f"【网盘订阅智能下载补丁】重新触发 PT 搜索：{name}")
                SubscribeChain().search(sid=sid, state="R")
            except Exception as error:
                logger.error(f"【网盘订阅智能下载补丁】重触发 PT 搜索失败：{error}")

        threading.Thread(target=_run, name=f"csp-pt-{sid}", daemon=True).start()

    # ------------------------------------------------------------------
    # 网盘搜索与打分
    # ------------------------------------------------------------------
    def _search_cloud(
            self, cloud: Any, subscribe: Any, window: Dict[str, Any]
    ) -> List[Dict[str, Any]]:
        media_type = self._media_type(getattr(subscribe, "type", None))
        if media_type is None:
            return []
        mediainfo = cloud._sync_handler._subscribe_mediainfo(subscribe, media_type)
        if not mediainfo:
            logger.debug(
                f"【网盘订阅智能下载补丁】{window.get('name')} 媒体识别失败，跳过本次搜索"
            )
            return []
        sources = cloud._search_handler.get_enabled_sources(media_type) or []
        if not sources:
            return []
        season = int(window.get("season") or getattr(subscribe, "season", 1) or 1)
        target_episodes = window.get("episodes") or None
        if media_type == MediaType.TV and not target_episodes:
            try:
                target_episodes = sorted(
                    int(e) for e in (cloud._subscribe_missing_episodes(subscribe, mediainfo) or [])
                ) or None
            except Exception:
                target_episodes = None
        results = cloud._search_handler.search_sources(
            sources=sources,
            mediainfo=mediainfo,
            media_type=media_type,
            season=season if media_type == MediaType.TV else None,
            target_episodes=target_episodes,
            subscribe=subscribe,
            # 列表模式：不做平台规则过滤、也不因「未解锁」被剔除，
            # 让需积分解锁的资源也能按标题/描述参与比价
            apply_platform_rules=False,
        )
        scored: List[Dict[str, Any]] = []
        stats: Dict[str, Any] = {}
        for source, items in (results or {}).items():
            total = len(items or [])
            kept = 0
            for item in items or []:
                candidate = self._score_candidate(source, item)
                if candidate:
                    kept += 1
                    scored.append(candidate)
            stats[source] = {"raw": total, "kept": kept}
        scored.sort(key=self._candidate_sort_key)
        # 把每个渠道的原始/入选数量挂在窗口上，方便在 /status 里排查
        window["source_stats"] = stats
        if stats:
            logger.info(
                f"【网盘订阅智能下载补丁】{window.get('name')} 渠道统计："
                + "，".join(
                    f"{source} {value['raw']}→{value['kept']}"
                    for source, value in stats.items()
                )
            )
        return scored

    @staticmethod
    def _deferred_identifier(item: Any) -> str:
        """取「延迟解析型」候选手里的资源标识（资源 ID / 种子 ID / token）。"""
        if not isinstance(item, dict):
            return ""
        provider_data = item.get("provider_data")
        if isinstance(provider_data, dict):
            for field in ("resource_id", "seed_id", "token", "slug"):
                value = str(provider_data.get(field) or "").strip()
                if value:
                    return value
        return str(item.get("resource_ref") or "").strip()

    def _is_deferred_candidate(self, item: Any) -> bool:
        """候选是不是「列表模式只给 ID、转存时再换链接」的延迟解析型。

        只对磁力/电驴/种子放行：这类候选最后走的是 115 离线下载，
        换链接是一次读请求，踩风控的成本远低于网盘分享转存。
        网盘分享那类仍要求必须带 resource_ref，免得把空壳当候选。
        """
        if not isinstance(item, dict):
            return False
        if str(item.get("url") or "").strip():
            return False
        resource_type = str(item.get("resource_type") or "").strip().lower()
        if resource_type not in {"magnet", "ed2k", "torrent"}:
            return False
        # 关掉离线开关后磁力本来就退回纯 PT，不用再去换链接；
        # 换链接是渠道的一次读请求，不花积分，所以不看 allow_unlock。
        if not self._offline_enabled:
            return False
        return bool(self._deferred_identifier(item))

    def _candidate_tier(self, item: Any) -> float:
        """候选层级：0=直接可用的网盘直链，1=需解锁网盘，2=纯 PT 资源。

        磁力/ed2k/种子交给网盘的离线下载去拖：比 PT 稳（有源就能下完、
        不占下载器），但比直链慢（要等下载完成），所以占 1.5 这一档，
        排在「需解锁网盘」之后、PT 之前。关掉「把磁力/电驴纳入网盘渠道」
        后它们退回 2，也就是原来的「保留 PT 直下更省事」。
        """
        if not isinstance(item, dict):
            return 2.0
        resource_type = str(item.get("resource_type") or "").strip().lower()
        if resource_type in {"magnet", "ed2k", "torrent"}:
            return _OFFLINE_TIER if self._offline_enabled else 2.0
        url = str(item.get("url") or "").strip().lower()
        if url.startswith("magnet:") or url.startswith("ed2k://"):
            return _OFFLINE_TIER if self._offline_enabled else 2.0
        if url:
            return 0.0
        # need_unlock=花积分解锁；need_access=免费但要点开页面领取，
        # 两者都没有直链、都要先走一次解锁链，同属中间层
        return 1.0 if (item.get("need_unlock") or item.get("need_access")) else 2.0

    def _candidate_rank(self, candidate: Dict[str, Any]) -> float:
        """候选的排序档位（浮点）：0=直链，1=需解锁，1.9=短效直链，2=PT.

        短效直链（pansou 这类聚合源转发的第三方分享）虽然能直接拿到链接，
        但常在等待期内被人取消；把它压在「需解锁网盘」之后——
        宁可花一次积分换个稳的，也别等到期才发现链接早没了。
        关掉「优先稳定链接」开关后，短效直链恢复成普通直链（0）。
        """
        rank = candidate.get("rank")
        if rank is not None:
            try:
                return float(rank)
            except (TypeError, ValueError):
                pass
        tier = candidate.get("tier")
        if tier is None:
            tier = 2
        try:
            tier = float(tier)
        except (TypeError, ValueError):
            tier = 2.0
        return tier

    @staticmethod
    def _tier_of(candidate: Dict[str, Any]) -> float:
        """取候选层级（浮点），缺省按纯 PT 处理。"""
        tier = candidate.get("tier")
        if tier is None:
            return 2.0
        try:
            return float(tier)
        except (TypeError, ValueError):
            return 2.0

    def _candidate_sort_key(self, candidate: Dict[str, Any]) -> tuple:
        """先按档位、再按评分——档位压过分数，保证「无需解锁 > 需解锁 > PT」."""
        return (self._candidate_rank(candidate), -float(candidate.get("score") or 0))

    # ------------------------------------------------------------------
    # 分享链接有效性
    # ------------------------------------------------------------------
    def _share_transfer_service(self, cloud: Any) -> Optional[Any]:
        """取网盘客户端的分享能力（能查链接状态的那一层）。"""
        holders = [getattr(cloud, "_sync_handler", None), cloud]
        for holder in holders:
            if holder is None:
                continue
            service = getattr(holder, "_share_transfer", None)
            if service is not None and hasattr(service, "check_share_status"):
                return service
        # 兜底：直接翻当前网盘提供方注册的能力表（不依赖枚举导入路径）
        provider = getattr(cloud, "_cloud_drive", None)
        services = getattr(provider, "services", None)
        try:
            for service in (services or {}).values():
                if hasattr(service, "check_share_status"):
                    return service
        except Exception:
            pass
        return None

    def _check_share_alive(
            self, service: Any, share_url: str, name: str = "",
            force: bool = False
    ) -> Optional[bool]:
        """查一个分享链接还在不在：True 有效 / False 失效 / None 查不了。

        `force=True` 时不吃缓存——巡检留存的那份「有效」可能已经是几小时前的
        结论，提交前必须重新问一次网盘端，否则会把早被删掉的链接交出去。
        """
        url = str(share_url or "").strip()
        if not url or not service:
            return None
        now = time.time()
        cached = self._share_checked.get(url)
        if not force and cached and now - cached[0] < _SHARE_CHECK_TTL:
            return cached[1]
        try:
            status = service.check_share_status(url)
        except Exception as error:
            logger.debug(f"【网盘订阅智能下载补丁】校验分享失败 {url}：{error}")
            return None
        is_valid = bool(getattr(status, "is_valid", False))
        reason = str(getattr(status, "status_text", "") or "")
        if not is_valid:
            logger.info(
                f"【网盘订阅智能下载补丁】{name or ''} 候选链接已失效"
                f"（{reason}）：{url.split('?')[0]}"
            )
        self._share_checked[url] = (now, is_valid)
        return is_valid

    def _verify_candidates(
            self, cloud: Any, candidates: List[Dict[str, Any]]
    ) -> List[Dict[str, Any]]:
        """剔掉分享链接已失效的候选；需解锁/需领取的没有直链，跳过校验。

        只为带 url 的候选查一次，且单轮有次数上限（115 有 QPS 限制）。
        磁力/电驴绝不能拿去查：115 的分享状态接口只认分享链接，拿 ed2k 或
        磁力去问必然回「无效的 ED2K 或 Magnet 链接」，补丁就把真正能补缺集
        的离线候选当失效扔了——缺集永远补不上就是这么来的。
        """
        service = self._share_transfer_service(cloud)
        if not service:
            return candidates
        alive: List[Dict[str, Any]] = []
        for item in candidates:
            resource = item.get("resource") or {}
            url = str(resource.get("url") or "").strip()
            if not url or self._is_offline_link(url):
                alive.append(item)
                continue
            budget = getattr(self, "_share_budget", _SHARE_CHECK_BUDGET)
            if budget <= 0:
                alive.append(item)
                continue
            self._share_budget = budget - 1
            state = self._check_share_alive(service, url, str(item.get("title") or ""))
            if state is False:
                continue
            alive.append(item)
        return alive

    def _is_best_dead(self, cloud: Any, best: Dict[str, Any]) -> bool:
        """当前记录的最优候选链接是否已经失效。"""
        if not best:
            return False
        service = self._share_transfer_service(cloud)
        url = str((best.get("resource") or {}).get("url") or "").strip()
        if not service or not url or self._is_offline_link(url):
            # 磁力/电驴没有「分享失效」这回事，别拿它去问分享状态接口
            return False
        return self._check_share_alive(service, url, str(best.get("title") or "")) is False

    @staticmethod
    def _is_cam_title(text: Any) -> bool:
        """标题/描述里是否带枪版、抢先版、CAM/TC/HDTS 这类影院偷录标记。"""
        return bool(_RE_CAM.search(str(text or "")))

    def _score_candidate(self, source: str, item: Any) -> Optional[Dict[str, Any]]:
        if not isinstance(item, dict):
            return None
        url = str(item.get("url") or "").strip()
        has_ref = bool(item.get("resource_ref"))
        # need_unlock=花积分解锁；need_access=免费领取（也要点一次页面才拿到链接）
        unlock = bool(item.get("need_unlock") and has_ref)
        claim = bool(item.get("need_access") and has_ref)
        # 延迟解析型：渠道在列表模式下只回资源 ID、不回链接，等真要转存时
        # 再按 ID 换一次直链。聚影的磁力就是这种——resource_type=magnet、
        # url 为空、provider_data 里只有 resource_id，need_unlock/need_access
        # 两个标记都不带。以前这里只认「有 url」「要解锁」「要领取」三种，
        # 这一类整批被当成空壳丢掉，表现为订阅后搜到 0 个候选、只能退回等 PT。
        deferred = self._is_deferred_candidate(item)
        if not url and not unlock and not claim and not deferred:
            return None
        # 已确认离线失败/卡死的链接（黑名单）不再进候选；待解锁/待领取的
        # 候选此刻还没链接，等解锁拿到 url 后在提交前再查黑名单。
        if url and self._offline_blocked_reason(url):
            return None
        # 未解锁资源：只在允许解锁时才进候选，且不超过积分上限
        if unlock or claim:
            if not self._allow_unlock:
                return None
            points = self._as_int(item.get("unlock_points"), 0)
            if self._max_unlock_points > 0 and points > self._max_unlock_points:
                return None
        title = str(item.get("title") or "")
        description = str(item.get("description") or "")
        # 未解锁资源只能靠标题+描述判断画质，描述里常带完整文件名
        tags = _extract_tags(f"{title} {description}".strip())
        upper_tags = {str(t) for t in tags}

        # 排除规则
        # 枪版/抢先版：标题和描述都过一遍（描述里常带完整文件名）
        if self._exclude_cam and self._is_cam_title(f"{title} {description}"):
            return None
        if self._exclude_no_chinese_sub and "无中字" in upper_tags:
            return None
        if self._exclude_dolby_vision and "杜比视界" in upper_tags:
            return None
        if self._require_mandarin and "国语" not in upper_tags:
            return None
        if self._min_resolution == "1080P" and "720P" in upper_tags:
            return None
        if self._min_resolution == "4K" and "4K" not in upper_tags:
            return None

        score = 0.0
        for tag, value in _RESOLUTION_SCORE.items():
            if tag in upper_tags:
                score += value
                break
        for tag, value in _SOURCE_SCORE.items():
            if tag in upper_tags:
                score += value
                break
        if "中字" in upper_tags:
            score += 15
        if "国语" in upper_tags:
            score += 10
        if "杜比视界" in upper_tags:
            score += 8
        if "杜比全景声" in upper_tags:
            score += 5

        size = item.get("size") or 0
        try:
            size_bytes = int(size)
        except (TypeError, ValueError):
            size_bytes = 0
        if size_bytes > 0:
            # 同档位下体积越大通常码率越高，最多再给 5 分
            score += min(5.0, size_bytes / (1024 ** 3) / 10.0)

        source_name = str(item.get("source") or source or "")
        tier = self._candidate_tier({**item, "source": source_name})
        # 短效直链：聚合源转发的第三方分享，能直接拿到链接但寿命短
        fragile = bool(
            self._prefer_stable_links
            and tier == 0
            and source_name.strip().lower() in _FRAGILE_SOURCES
        )
        rank = _FRAGILE_RANK if fragile else float(tier)
        if fragile:
            tier_text = "网盘直链（短效分享）"
        elif tier == 1:
            tier_text = "需解锁网盘" if unlock else "免费领取网盘"
        elif tier == _OFFLINE_TIER:
            tier_text = "磁力/电驴离线"
        else:
            tier_text = {0: "网盘直链", 2: "PT / 其他"}.get(tier, "其他")
        return {
            "title": title,
            "source": source_name,
            "tier": tier,
            "rank": round(rank, 2),
            "fragile": fragile,
            "tier_text": tier_text,
            "score": round(score, 2),
            "tags": tags,
            "size_text": self._size_text(size_bytes),
            "need_unlock": unlock,
            "need_access": claim,
            "unlock_points": int(item.get("unlock_points") or 0),
            "resource": dict(item),
            "found_at": time.time(),
        }

    # ------------------------------------------------------------------
    # 工具
    # ------------------------------------------------------------------
    # ------------------------------------------------------------------
    # 媒体库目录修正
    #
    # 上游算网盘季目录要经过 DirectoryHelper().get_dir()，而这个方法按配
    # 置顺序返回「第一条匹配的目录」。配置里排在前面的往往是一条本地下载
    # 目录（library_type_folder=False、library_category_folder=False），
    # 于是上游把 library_path 改成媒体库根之后，分类层（电视剧/综艺）就
    # 丢了，季目录算成 /新影视库/<剧名 (年) {tmdbid=…}/Season 1 —— 与实际
    # 媒体库路径对不上，每轮扫 0 集，订阅进度还会被清空。
    #
    # 这里不改老周的目录配置（那是全局的，会影响下载整理），只在本插件
    # 进程里给 get_dir 包一层：拿到结果后，若它没有分类开关，就按「媒体库
    # 根路径对得上、且开了分类」的那条配置把两个开关补上。
    # ------------------------------------------------------------------
    def _media_dir_category_conf(self, cloud: Any = None) -> Optional[Any]:
        """找一条真正开了分类层、且根路径对得上媒体库的目录配置。"""
        try:
            from app.helper.directory import DirectoryHelper
            dirs = DirectoryHelper().get_dirs() or []
        except Exception as error:  # noqa: BLE001
            logger.debug(f"【网盘订阅智能下载补丁】读取目录配置失败：{error}")
            return None
        usable = [d for d in dirs if str(getattr(d, "library_path", "") or "")]
        if not usable:
            return None
        root = ""
        handler = getattr(cloud, "_sync_handler", None) if cloud else None
        if handler is not None:
            root = str(getattr(handler, "_CLOUD_MEDIA_ROOT", "") or "")
        root = root.rstrip("/")
        if root:
            exact = [
                d for d in usable
                if str(d.library_path).rstrip("/") == root
            ]
            if exact:
                usable = exact
        for conf in usable:
            if getattr(conf, "library_category_folder", False):
                return conf
        return usable[0] if root else None

    def _apply_media_dir_patch(self, cloud: Any = None) -> None:
        """给 DirectoryHelper.get_dir 打运行时补丁（重复调用只刷新配置）。"""
        global _MEDIA_DIR_CATEGORY_CONF, _ORIGINAL_GET_DIR, _GET_DIR_PATCHED
        _MEDIA_DIR_CATEGORY_CONF = self._media_dir_category_conf(cloud)
        if _GET_DIR_PATCHED:
            return
        try:
            from app.helper.directory import DirectoryHelper
        except Exception as error:  # noqa: BLE001
            logger.debug(f"【网盘订阅智能下载补丁】导入目录助手失败，跳过目录修正：{error}")
            return

        original = DirectoryHelper.get_dir

        def patched_get_dir(helper_self, *args, **kwargs):  # noqa: ANN001
            conf = original(helper_self, *args, **kwargs)
            # 只在「网盘订阅助手」自己的调用链上生效，别影响别的插件整理
            if not _called_from_cloudsubscribe():
                return conf
            return _with_category_folders(conf)

        try:
            setattr(patched_get_dir, _DW_MEDIA_DIR_PATCH_FLAG, True)
        except Exception:  # noqa: BLE001
            pass
        DirectoryHelper.get_dir = patched_get_dir
        _ORIGINAL_GET_DIR = original
        _GET_DIR_PATCHED = True
        logger.info("【网盘订阅智能下载补丁】已修正媒体库目录选择（补回分类层）")

    def _restore_media_dir_patch(self) -> None:
        """还原 get_dir 原始实现。"""
        global _MEDIA_DIR_CATEGORY_CONF, _ORIGINAL_GET_DIR, _GET_DIR_PATCHED
        if not _GET_DIR_PATCHED or _ORIGINAL_GET_DIR is None:
            return
        try:
            from app.helper.directory import DirectoryHelper
            DirectoryHelper.get_dir = _ORIGINAL_GET_DIR
        except Exception as error:  # noqa: BLE001
            logger.debug(f"【网盘订阅智能下载补丁】还原目录助手失败：{error}")
        _ORIGINAL_GET_DIR = None
        _GET_DIR_PATCHED = False
        _MEDIA_DIR_CATEGORY_CONF = None

    # ------------------------------------------------------------------
    # 上游搜索结果出口的枪版过滤
    # ------------------------------------------------------------------
    def _apply_search_cam_patch(self) -> None:
        """给上游 SearchHandler._prepare_source_results 包一层，返回前剔除枪版。

        上游同步链自己搜到的候选（含读缓存、直连转存）不经过本插件
        _score_candidate，只有套在它自己的结果出口上才拦得住。

        关键：进程里可能同时存在两代 SearchHandler 类对象（上游被单独重载、
        旧 module 的类对象还被旧线程里的 handler 引用）。只包当前 import 到的
        那一个不够——另一线程手里的旧类没被包，枪版就是从那条链漏过去的。
        所以这里用 gc 扫描出所有 SearchHandler 类对象逐个包，并对 live 实例
        再做一层实例级绑定兜底。

        幂等：包层只建一次；开关/重载只改写原始函数上的 `_ENABLED` 标记。
        """
        changed = 0
        for handler_cls in self._iter_search_handler_classes():
            if self._patch_one_search_class(handler_cls):
                changed += 1
        # 实例级兜底：live handler 若属于某个没被上面扫到的类，直接绑到实例上
        try:
            cloud = self._cloud_plugin()
            handler = getattr(cloud, "_search_handler", None) if cloud else None
            if handler is not None:
                self._patch_one_search_instance(handler)
        except Exception as error:  # noqa: BLE001
            logger.debug(f"【网盘订阅智能下载补丁】实例级枪版过滤绑定跳过：{error}")
        if changed:
            logger.info(
                f"【网盘订阅智能下载补丁】已接管上游搜索结果出口："
                f"剔除枪版/抢先版候选（{changed} 个 SearchHandler 类）"
            )

    def _iter_search_handler_classes(self) -> List[Any]:
        """列出进程里所有 SearchHandler 类对象（含被重载淘汰的旧类）。"""
        classes: List[Any] = []
        seen = set()

        def add(cls: Any) -> None:
            if (
                    isinstance(cls, type)
                    and cls.__name__ == "SearchHandler"
                    and hasattr(cls, "_prepare_source_results")
                    and id(cls) not in seen
            ):
                seen.add(id(cls))
                classes.append(cls)

        # 1) 当前 import 到的
        try:
            from app.plugins.cloudsubscribe.handlers.search.service import (
                SearchHandler,
            )
            add(SearchHandler)
        except Exception as error:  # noqa: BLE001
            logger.debug(f"【网盘订阅智能下载补丁】导入上游 SearchHandler 失败：{error}")
        # 2) live 实例的类（可能与 1) 不同代）
        try:
            cloud = self._cloud_plugin()
            handler = getattr(cloud, "_search_handler", None) if cloud else None
            if handler is not None:
                add(type(handler))
        except Exception:  # noqa: BLE001
            pass
        # 3) gc 扫描所有还活着的两代类对象
        try:
            import gc
            for obj in gc.get_objects():
                add(obj)
        except Exception as error:  # noqa: BLE001
            logger.debug(f"【网盘订阅智能下载补丁】gc 扫描 SearchHandler 失败：{error}")
        return classes

    def _patch_one_search_class(self, handler_cls: Any) -> bool:
        """给单个 SearchHandler 类包上枪版过滤，返回是否新装了包层。"""
        current = getattr(handler_cls, "_prepare_source_results", None)
        if current is None:
            return False
        original = getattr(current, _SEARCH_CAM_PATCH_ORIGINAL, current)
        if getattr(current, _SEARCH_CAM_PATCH_FLAG, False):
            # 包层已在位。若过滤函数仍是本模块当前的，直接复用（幂等）；
            # 否则说明本插件重载过、旧包层闭包攥着旧模块的 _RE_CAM，重包。
            if getattr(current, _SEARCH_CAM_PATCH_FILTER, None) is _filter_cam_results:
                setattr(original, _SEARCH_CAM_PATCH_ENABLED, True)
                return False
            setattr(handler_cls, "_prepare_source_results", original)

        setattr(original, _SEARCH_CAM_PATCH_ENABLED, True)

        def patched_prepare(handler_self, results=None, *args, **kwargs):  # noqa: ANN001
            prepared = original(handler_self, results, *args, **kwargs)
            if getattr(original, _SEARCH_CAM_PATCH_ENABLED, True):
                return _filter_cam_results(prepared)
            return prepared

        setattr(patched_prepare, _SEARCH_CAM_PATCH_FLAG, True)
        setattr(patched_prepare, _SEARCH_CAM_PATCH_ORIGINAL, original)
        setattr(patched_prepare, _SEARCH_CAM_PATCH_FILTER, _filter_cam_results)
        setattr(patched_prepare, "__name__", getattr(original, "__name__", "_prepare_source_results"))
        setattr(handler_cls, "_prepare_source_results", patched_prepare)
        return True

    def _patch_one_search_instance(self, handler: Any) -> None:
        """给 live SearchHandler 实例绑一份实例级枪版过滤（覆盖类方法查找）。"""
        current = getattr(type(handler), "_prepare_source_results", None)
        if current is None:
            return
        original = getattr(current, _SEARCH_CAM_PATCH_ORIGINAL, current)
        # 已经有类级包层的话，实例会继承到，不必重复绑
        bound = getattr(handler, "_prepare_source_results", None)
        if getattr(bound, _SEARCH_CAM_PATCH_FLAG, False):
            return

        def instance_prepare(results=None, *args, **kwargs):  # noqa: ANN001
            prepared = original(handler, results, *args, **kwargs)
            if getattr(original, _SEARCH_CAM_PATCH_ENABLED, True):
                return _filter_cam_results(prepared)
            return prepared

        setattr(instance_prepare, _SEARCH_CAM_PATCH_FLAG, True)
        setattr(instance_prepare, _SEARCH_CAM_PATCH_ORIGINAL, original)
        setattr(handler, "_prepare_source_results", instance_prepare)

    def _restore_search_cam_patch(self) -> None:
        """把上游 SearchHandler._prepare_source_results 还原成原始实现。"""
        for handler_cls in self._iter_search_handler_classes():
            current = getattr(handler_cls, "_prepare_source_results", None)
            if not getattr(current, _SEARCH_CAM_PATCH_FLAG, False):
                continue
            original = getattr(current, _SEARCH_CAM_PATCH_ORIGINAL, None)
            if original is not None:
                try:
                    setattr(original, _SEARCH_CAM_PATCH_ENABLED, False)
                except Exception:  # noqa: BLE001
                    pass
        # 实例级包层也停掉
        try:
            cloud = self._cloud_plugin()
            handler = getattr(cloud, "_search_handler", None) if cloud else None
            if handler is not None:
                bound = getattr(handler, "_prepare_source_results", None)
                if getattr(bound, _SEARCH_CAM_PATCH_FLAG, False):
                    original = getattr(bound, _SEARCH_CAM_PATCH_ORIGINAL, None)
                    if original is not None:
                        try:
                            delattr(handler, "_prepare_source_results")
                        except Exception:  # noqa: BLE001
                            pass
        except Exception:  # noqa: BLE001
            pass
        logger.info("【网盘订阅智能下载补丁】已停用上游搜索结果出口的枪版过滤")

    @staticmethod
    def _search_cam_patched() -> bool:
        """任意一个 SearchHandler 类被包且启用，就算补丁在位。"""
        try:
            from app.plugins.cloudsubscribe.handlers.search.service import (
                SearchHandler,
            )
            for handler_cls in {SearchHandler} | {
                    obj for obj in __import__("gc").get_objects()
                    if isinstance(obj, type) and obj.__name__ == "SearchHandler"
            }:
                current = getattr(handler_cls, "_prepare_source_results", None)
                if not getattr(current, _SEARCH_CAM_PATCH_FLAG, False):
                    continue
                original = getattr(current, _SEARCH_CAM_PATCH_ORIGINAL, None)
                if bool(getattr(original, _SEARCH_CAM_PATCH_ENABLED, True)):
                    return True
            return False
        except Exception:  # noqa: BLE001
            return False

    @staticmethod
    def _search_handler_classes_info() -> List[Dict[str, Any]]:
        """诊断用：列出进程里所有 SearchHandler 类对象的包层状态。"""
        rows: List[Dict[str, Any]] = []
        try:
            import gc
            seen = set()
            for obj in gc.get_objects():
                if not (isinstance(obj, type) and obj.__name__ == "SearchHandler"):
                    continue
                if id(obj) in seen or not hasattr(obj, "_prepare_source_results"):
                    continue
                seen.add(id(obj))
                current = getattr(obj, "_prepare_source_results", None)
                original = getattr(current, _SEARCH_CAM_PATCH_ORIGINAL, None)
                rows.append({
                    "id": id(obj),
                    "module": str(getattr(obj, "__module__", "") or ""),
                    "wrapped": bool(getattr(current, _SEARCH_CAM_PATCH_FLAG, False)),
                    "enabled": bool(getattr(original, _SEARCH_CAM_PATCH_ENABLED, True)),
                })
        except Exception:  # noqa: BLE001
            pass
        return rows

    def _cloud_plugin(self) -> Optional[Any]:
        """取「网盘订阅助手」插件实例。"""
        plugin = PluginManager()._running_plugins.get("CloudSubscribe")
        if not plugin:
            return None
        if not getattr(plugin, "get_state", lambda: False)():
            return None
        return plugin

    def _is_managed(self, cloud: Any, sid: int) -> bool:
        """沿用网盘订阅助手的纳管判定。"""
        try:
            return not bool(cloud._is_subscribe_excluded(sid))
        except Exception:
            return True

    @staticmethod
    def _parse_subscribe(origin: str) -> Optional[dict]:
        try:
            return SubscribeChain.parse_subscribe_source_keyword(origin)
        except Exception:
            return None

    def _get_subscribe(self, sid: int):
        if sid <= 0:
            return None
        try:
            return SubscribeOper().get(sid)
        except Exception as error:
            logger.debug(f"【网盘订阅智能下载补丁】读取订阅 {sid} 失败：{error}")
            return None

    @staticmethod
    def _media_type(value: Any) -> Optional[MediaType]:
        if isinstance(value, MediaType):
            return value
        text = str(value or "")
        if text == MediaType.TV.value:
            return MediaType.TV
        if text == MediaType.MOVIE.value:
            return MediaType.MOVIE
        return None

    def _close_window(self, key: str) -> None:
        with self._lock:
            self._windows.pop(key, None)
            self._persist()

    def _persist(self) -> None:
        """调用方需已持有锁。"""
        snapshot = {}
        for key, item in self._windows.items():
            value = dict(item)
            snapshot[key] = value
        released = {key: float(until) for key, until in self._released.items()}
        offline = {key: dict(item) for key, item in self._offline_tasks.items()}
        failed = {key: dict(item) for key, item in self._offline_failed.items()}
        try:
            self.save_data(_DATA_KEY, snapshot)
            self.save_data(_RELEASED_KEY, released)
            self.save_data(_OFFLINE_TASKS_KEY, offline)
            self.save_data(_OFFLINE_FAILED_KEY, failed)
        except Exception as error:
            logger.debug(f"【网盘订阅智能下载补丁】持久化等待窗口失败：{error}")

    def _mark_released(self, key: str) -> None:
        """关窗并记下「这个订阅已经交回 PT」，放行期内不再重开等待窗口。

        没有这段放行期的话，交回 PT 后重新触发的搜索会在几秒内再次触发
        ResourceDownload 事件，本插件看窗口已关就立刻又开一个新窗口把它拦回去，
        结果就是「通知说回归 PT，实际永远下不成」。
        """
        with self._lock:
            self._windows.pop(key, None)
            self._released[key] = time.time() + _PT_RELEASE_HOLD
            self._persist()

    def _is_released(self, key: str) -> bool:
        with self._lock:
            until = float(self._released.get(key) or 0)
            if until <= 0:
                return False
            if time.time() >= until:
                self._released.pop(key, None)
                return False
            return True

    @staticmethod
    def _size_text(size_bytes: int) -> str:
        if not size_bytes:
            return ""
        size = float(size_bytes)
        for unit in ("B", "KB", "MB", "GB", "TB"):
            if size < 1024 or unit == "TB":
                return f"{size:.2f}{unit}" if unit != "B" else f"{int(size)}B"
            size /= 1024
        return ""

    @staticmethod
    def _as_int(value: Any, default: int) -> int:
        try:
            return int(float(value))
        except (TypeError, ValueError):
            return default

    @staticmethod
    def _as_float(value: Any, default: float) -> float:
        try:
            return float(value)
        except (TypeError, ValueError):
            return default
