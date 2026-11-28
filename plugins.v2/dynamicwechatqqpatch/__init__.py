import asyncio
import base64
import importlib
import io
import json
import struct
import time
import urllib.error
import urllib.request
import zlib
from typing import Any, Dict, List, Optional, Tuple

from app.core.event import eventmanager, Event
from app.log import logger
from app.plugins import _PluginBase
from app.schemas.types import EventType, MessageChannel, NotificationType

try:
    from app.utils.http import RequestUtils
except Exception:  # pragma: no cover - 单测环境无该模块
    RequestUtils = None

# 补丁标记（打在函数对象上，用于幂等判断）
_PATCH_FLAG = "__dwqq_patched__"
# 原方法在类上的暂存属性名
_ORIGINAL_ATTR = "__dwqq_original_send_v2_wechat__"
# 目标渠道在类上的暂存属性名
_CHANNEL_ATTR = "__dwqq_channel__"

# send() 包装相关
_SEND_PATCH_FLAG = "__dwqq_send_patched__"
_SEND_ORIGINAL_ATTR = "__dwqq_original_send__"

# _wechat_available 钉死相关
_AVAIL_PIN_ATTR = "__dwqq_wechat_available_pin__"
_AVAIL_ORIGINAL_ATTR = "__dwqq_original_wechat_available__"

# 目标插件模块（发送器）
_TARGET_MODULE = "app.plugins.dynamicwechat.helper"
_TARGET_CLASS = "MySender"
_TARGET_METHOD = "_send_v2_wechat"

# 目标插件主体（持有 _wechat_available 的类）
_OWNER_MODULE = "app.plugins.dynamicwechat"
_OWNER_CLASS = "DynamicWeChat"
_AVAIL_FIELD = "_wechat_available"


def _build_patched_method(my_sender_cls: Any):
    """
    构造替换后的 _send_v2_wechat。
    渠道从类属性上读取（而不是闭包），这样即使本插件模块被重载也能保持生效。
    """

    def _send_v2_wechat(self, title, content, image, token):
        channel = getattr(my_sender_cls, _CHANNEL_ATTR, None) or MessageChannel.Wechat

        # 非微信渠道：绕开 MP 通知链，直连 QQ Bot 富媒体接口。
        # 走 post_message 的话，图片只能靠 markdown 里的 http(s) URL，
        # 企微二维码域名又不在 SECURITY_IMAGE_DOMAINS 白名单里，图必丢。
        if channel != MessageChannel.Wechat:
            ok, detail = _qq_deliver(title, content, image)
            if ok:
                logger.info(f"【动态企微QQ补丁】已投递到 {channel.value}：{detail}")
                return None
            logger.error(f"【动态企微QQ补丁】投递到 {channel.value} 失败：{detail}")
            return f"QQ 通知发送失败: {detail}"

        if token and ',' in token:
            _, actual_userid = token.split(',', 1)
        else:
            actual_userid = None
        try:
            self.post_message_func(
                channel=channel,
                mtype=NotificationType.Plugin,
                title=title,
                text=content,
                image=image,
                link=image,
                userid=actual_userid,
            )
        except Exception as err:
            # 不再无条件报成功：把错误交回上游 send()，
            # 它会当成「这个通道失败」继续走降级并最终返回失败
            logger.error(f"【动态企微QQ补丁】投递到 {channel.value} 失败：{err}")
            return f"微信通知发送失败: {err}"
        return None

    setattr(_send_v2_wechat, _PATCH_FLAG, True)
    return _send_v2_wechat


def _build_patched_send(my_sender_cls: Any, original_send: Any):
    """
    包装 MySender.send。

    上游 send() 对「纯文本」做了每实例只发一次的限流（first_text_sent），
    那是为了省企微应用的接口配额。走 QQ Bot 时这个限制没意义，
    反而会把「cookie已失效」这类一次性通知悄悄吞掉，所以这里强制放行。

    原方法用闭包带着，不依赖类属性，避免插件重载后属性丢失导致调用炸掉。
    """

    def send(self, title, content=None, image=None, force_send=False,
             diy_channel=None, diy_token=None):
        if not image and not force_send and getattr(my_sender_cls, _CHANNEL_ATTR, None) is not None:
            force_send = True
        return original_send(
            self, title,
            content=content,
            image=image,
            force_send=force_send,
            diy_channel=diy_channel,
            diy_token=diy_token,
        )

    setattr(send, _SEND_PATCH_FLAG, True)
    setattr(send, _SEND_ORIGINAL_ATTR, original_send)
    return send


class _AlwaysAvailableFlag:
    """
    描述符：把 DynamicWeChat._wechat_available 钉在 True。

    上游在检测到公网IP变化时会把 _wechat_available 置 False，
    表示「微信通知这条通道现在不可用」。但走 QQ 时这个前提根本不成立，
    而 _send_cookie_false / _push_qr_code_async 正是先看这个标志才决定要不要发，
    所以必须让它一直是 True，否则补丁永远没有执行机会。
    """

    def __get__(self, obj, objtype=None):
        return True

    def __set__(self, obj, value):
        # 忽略上游的 False 写入
        return


# ==================== QQ Bot 直连投递 ====================
# 走 MP 通知链发图这条路走不通：
#   app/modules/qqbot/qqbot.py 的 _format_message_markdown 只认 http(s) 图片 URL，
#   非公网 URL 会被当成普通字符串拼进正文；而企微二维码所在的 work.weixin.qq.com
#   又不在 SECURITY_IMAGE_DOMAINS 白名单里。
# 所以这里绕开整条链，直接用 QQ 官方富媒体接口：
#   POST /v2/users/{openid}/files   上传 base64 → file_info
#   POST /v2/users/{openid}/messages  msg_type=7 + media.file_info 发图
# 文本也走同一条（msg_type=0），避免依赖 post_message 的静默成功。

_QQ_API = "https://api.sgroup.qq.com"
_QQ_TOKEN_URL = "https://bots.qq.com/app/getAppAccessToken"

# 模块级 token 缓存：{app_id: {"token": str, "expire_at": float}}
_QQ_TOKEN_CACHE: Dict[str, Dict[str, Any]] = {}
# 递增的 msg_seq，QQ 要求同一条消息去重用
_QQ_MSG_SEQ = {"value": int(time.time()) % 100000}
# 最近若干次直连投递记录（模拟测试要靠它统计是否真的发出去了）
_DELIVERY_LOG: List[Dict[str, Any]] = []
_DELIVERY_LOG_MAX = 50


def _http_json(url: str, payload: dict, headers: Optional[dict] = None,
               timeout: int = 20) -> Tuple[bool, Any]:
    """POST JSON，返回 (是否成功, 解析后的响应或错误文本)"""
    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    req = urllib.request.Request(url, data=body, method="POST")
    req.add_header("Content-Type", "application/json")
    for key, value in (headers or {}).items():
        req.add_header(key, value)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read()
            try:
                return True, json.loads(raw.decode("utf-8"))
            except Exception:
                return True, raw.decode("utf-8", "ignore")
    except urllib.error.HTTPError as err:
        detail = ""
        try:
            detail = err.read().decode("utf-8", "ignore")
        except Exception:
            pass
        return False, f"HTTP {err.code} {detail[:300]}"
    except Exception as err:
        return False, str(err)


def _qq_config() -> Dict[str, Any]:
    """
    从 MP 系统设置的「通知渠道」里取 qqbot 那条。
    这是插件拿凭据的正路，不用老周再填一遍。
    """
    try:
        from app.helper.service import ServiceConfigHelper
        confs = ServiceConfigHelper.get_notification_configs() or []
    except Exception as err:
        return {"ok": False, "message": f"读取通知渠道配置失败：{err}"}

    for conf in confs:
        if str(getattr(conf, "type", "")).lower() != "qqbot":
            continue
        if not getattr(conf, "enabled", True):
            continue
        config = getattr(conf, "config", {}) or {}
        app_id = str(config.get("QQ_APP_ID") or "").strip()
        secret = str(config.get("QQ_APP_SECRET") or "").strip()
        openid = str(config.get("QQ_OPENID") or "").strip()
        group = str(config.get("QQ_GROUP_OPENID") or "").strip()
        if not app_id or not secret:
            return {"ok": False, "message": "QQ 通知渠道缺少 AppID / AppSecret"}
        target = group or openid
        if not target:
            return {"ok": False, "message": "QQ 通知渠道既没填私聊 OpenID 也没填群 OpenID"}
        return {
            "ok": True,
            "app_id": app_id,
            "app_secret": secret,
            "target": target,
            "is_group": bool(group),
            "name": getattr(conf, "name", "qqbot"),
        }
    return {"ok": False, "message": "系统设置里没有启用中的 QQ Bot 通知渠道"}


def _qq_access_token(app_id: str, app_secret: str) -> Tuple[Optional[str], str]:
    """取 access token（带缓存，提前 60 秒过期）"""
    now = time.time()
    cached = _QQ_TOKEN_CACHE.get(app_id)
    if cached and cached.get("expire_at", 0) > now and cached.get("token"):
        return cached["token"], "ok"

    ok, resp = _http_json(_QQ_TOKEN_URL, {"appId": app_id, "clientSecret": app_secret},
                          headers={"Content-Type": "application/json"})
    if not ok:
        return None, f"获取 QQ access_token 失败：{resp}"
    if not isinstance(resp, dict) or not resp.get("access_token"):
        return None, f"获取 QQ access_token 失败：{resp}"
    token = resp["access_token"]
    try:
        expires = int(resp.get("expires_in") or 3600)
    except Exception:
        expires = 3600
    _QQ_TOKEN_CACHE[app_id] = {"token": token, "expire_at": now + max(60, expires - 60)}
    return token, "ok"


def _png_size(data: bytes) -> Optional[Tuple[int, int]]:
    """读 PNG 的宽高"""
    if len(data) < 24 or data[:8] != b"\x89PNG\r\n\x1a\n":
        return None
    try:
        width, height = struct.unpack(">II", data[16:24])
        return int(width), int(height)
    except Exception:
        return None


def _png_from_any(data: bytes) -> Optional[bytes]:
    """
    把任意图片规整成 PNG，供 QQ 富媒体上传。

    企微二维码本身就是 PNG，原样返回；不是的话尝试用 PIL 转，
    PIL 不可用就老实返回 None（宁可报清楚，也别传个坏文件上去）。
    """
    if _png_size(data):
        return data
    try:
        from PIL import Image
        with Image.open(io.BytesIO(data)) as img:
            buf = io.BytesIO()
            img.convert("RGB").save(buf, format="PNG")
            return buf.getvalue()
    except Exception:
        return None


def _live_qr_bytes() -> Optional[bytes]:
    """
    从运行中的 DynamicWeChat 实例里取它自己缓存的二维码字节。

    find_qrc() 其实已经把二维码下载进 _qr_code_image 了，
    再从公网拉一遍有可能被登录态/防盗链挡住，所以这里优先用内存里那份。
    """
    try:
        from app.core.plugin import PluginManager
        plugin = PluginManager()._running_plugins.get("DynamicWeChat")
        if plugin is None:
            return None
        buf = getattr(plugin, "_qr_code_image", None)
        if buf is None:
            return None
        if hasattr(buf, "getvalue"):
            raw = buf.getvalue()
        elif hasattr(buf, "seek") and hasattr(buf, "read"):
            buf.seek(0)
            raw = buf.read()
        elif isinstance(buf, (bytes, bytearray)):
            raw = bytes(buf)
        else:
            return None
        return _png_from_any(raw) if raw else None
    except Exception:
        return None


def _download_image(image: Any) -> Tuple[Optional[bytes], str]:
    """
    把上游传进来的 image 变成字节。

    上游 _push_qr_code_async 传的是企微二维码的 https URL，
    find_qrc 里已经下载过一次但只存进了插件自己的 _qr_code_image。
    这里自己再拉一遍，绕开 SECURITY_IMAGE_DOMAINS 那道白名单。
    """
    if image is None:
        return None, "没有图片"

    if isinstance(image, (bytes, bytearray)):
        return _png_from_any(bytes(image)), "ok"

    if isinstance(image, io.IOBase):
        try:
            image.seek(0)
            return _png_from_any(image.read()), "ok"
        except Exception as err:
            return None, f"读取图片流失败：{err}"

    if not isinstance(image, str):
        return None, f"不支持的图片类型：{type(image).__name__}"

    text = image.strip()
    if not text:
        return None, "图片地址为空"

    if text.startswith("data:"):
        try:
            _, _, payload = text.partition(",")
            return _png_from_any(base64.b64decode(payload)), "ok"
        except Exception as err:
            return None, f"解析 data URI 失败：{err}"

    if text.startswith("http://") or text.startswith("https://"):
        # 优先用 DynamicWeChat 自己下载好的那份（find_qrc 已经拉过了）
        cached = _live_qr_bytes()
        if cached:
            return cached, "ok"
        req = urllib.request.Request(text, method="GET")
        req.add_header("User-Agent", "Mozilla/5.0 MoviePilot")
        try:
            with urllib.request.urlopen(req, timeout=20) as resp:
                raw = resp.read()
        except Exception as err:
            return None, f"下载图片失败：{err}"
        if not raw:
            return None, "下载到的图片是空的"
        return _png_from_any(raw), "ok"

    try:
        with open(text, "rb") as fh:
            return _png_from_any(fh.read()), "ok"
    except Exception as err:
        return None, f"读取本地图片失败：{err}"


def _qq_next_seq() -> int:
    _QQ_MSG_SEQ["value"] += 1
    return _QQ_MSG_SEQ["value"]


def _qq_deliver(title: str, content: Optional[str], image: Any) -> Tuple[bool, str]:
    """
    直连 QQ Bot 投递一条消息。

    有图就先上传拿 file_info 再按 msg_type=7 发（图文一起）；
    没图按 msg_type=0 发纯文本。
    返回 (是否成功, 说明)。
    """
    ok, detail = _qq_deliver_inner(title, content, image)
    try:
        _DELIVERY_LOG.append({
            "at": time.time(),
            "title": title,
            "has_image": image is not None,
            "ok": ok,
            "detail": detail,
        })
        if len(_DELIVERY_LOG) > _DELIVERY_LOG_MAX:
            del _DELIVERY_LOG[: len(_DELIVERY_LOG) - _DELIVERY_LOG_MAX]
    except Exception:
        pass
    return ok, detail


def _qq_deliver_inner(title: str, content: Optional[str], image: Any) -> Tuple[bool, str]:
    conf = _qq_config()
    if not conf.get("ok"):
        return False, conf.get("message") or "QQ 配置不可用"

    token, detail = _qq_access_token(conf["app_id"], conf["app_secret"])
    if not token:
        return False, detail

    is_group = bool(conf.get("is_group"))
    raw_target = conf["target"]
    target = raw_target[6:] if raw_target.startswith("group:") else raw_target
    base = f"{_QQ_API}/v2/groups/{target}" if is_group else f"{_QQ_API}/v2/users/{target}"
    headers = {"Authorization": f"QQBot {token}"}

    text = (content or "").strip()
    if not text:
        text = title or "通知"
    elif title:
        text = f"{title}\n{text}"

    if image is None:
        ok, resp = _http_json(
            f"{base}/messages",
            {"content": text, "msg_type": 0, "msg_seq": _qq_next_seq()},
            headers=headers,
        )
        if not ok:
            return False, f"发送文本失败：{resp}"
        return True, "已发送文本"

    data, img_detail = _download_image(image)
    if not data:
        # 图片拿不到就别假装成功：退化成文本，并把二维码地址带上
        fallback = text
        if isinstance(image, str) and image.startswith("http"):
            fallback = f"{text}\n{image}"
        ok, resp = _http_json(
            f"{base}/messages",
            {"content": fallback, "msg_type": 0, "msg_seq": _qq_next_seq()},
            headers=headers,
        )
        if not ok:
            return False, f"图片不可用（{img_detail}），退化为文本也失败：{resp}"
        return False, f"图片不可用（{img_detail}），已退化为文本发送"

    ok, resp = _http_json(
        f"{base}/files",
        {
            "file_type": 1,
            "file_data": base64.b64encode(data).decode("ascii"),
            "srv_send_msg": False,
        },
        headers=headers,
        timeout=40,
    )
    if not ok:
        return False, f"上传图片失败：{resp}"
    file_info = ""
    if isinstance(resp, dict):
        file_info = str(resp.get("file_info") or "")
    if not file_info:
        return False, f"上传图片没有拿到 file_info：{resp}"

    ok, resp = _http_json(
        f"{base}/messages",
        {
            "content": text,
            "msg_type": 7,
            "media": {"file_info": file_info},
            "msg_seq": _qq_next_seq(),
        },
        headers=headers,
        timeout=30,
    )
    if not ok:
        return False, f"发送图片消息失败：{resp}"
    return True, "已发送图文"


class DynamicWeChatQQPatch(_PluginBase):
    """
    动态企微可信IP · QQ 通知补丁

    动态企微可信IP(DynamicWeChat) 的通知发送器 MySender 只支持
    微信/ServerChan/IYUU/PushPlus 四种通道，没有 QQ 分支。
    本插件在运行时做三件事（都不改原插件文件）：
      1. 替换 MySender._send_v2_wechat，把渠道从「微信」改到「QQ」，
         并绕开 MoviePilot 通知链直连 QQ Bot 富媒体接口（这样图片真能发出去）；
      2. 包装 MySender.send，取消「纯文本只发一次」的限制；
      3. 把 DynamicWeChat._wechat_available 钉在 True，
         让「IP变动后微信通知不可用」不再挡住 cookie 失效通知与二维码推送。
    """

    # 插件名称
    plugin_name = "动态企微QQ通知补丁"
    # 插件描述
    plugin_desc = "把「动态企微可信IP」插件的通知通道从微信改到 QQ Bot，并让 cookie 失效/登录二维码在 IP 变动后仍能推送到 QQ。不修改原插件任何文件。"
    # 插件图标
    plugin_icon = "https://raw.githubusercontent.com/jxxghp/MoviePilot-Plugins/main/icons/QQ_A.png"
    # 插件版本
    plugin_version = "1.2.0"
    # 插件作者
    plugin_author = "Zlmetal"
    # 作者主页
    author_url = "https://github.com/Zlmetal"
    # 插件配置项ID前缀
    plugin_config_prefix = "dynamicwechatqqpatch_"
    # 加载顺序（必须小于 DynamicWeChat 的 47，保证先于它初始化）
    plugin_order = 46
    # 可使用的用户级别
    auth_level = 1

    # 运行时状态
    _enabled = False
    _channel = "QQ"
    _patched = False
    _send_wrapped = False
    _avail_pinned = False

    def init_plugin(self, config: dict = None):
        """初始化插件"""
        config = config or {}
        self._enabled = bool(config.get("enabled"))
        self._channel = (config.get("channel") or "QQ").strip()
        self._patched = False
        self._send_wrapped = False
        self._avail_pinned = False

        if self._enabled:
            self._apply_patch()
        else:
            self._restore_patch()
            logger.info("【动态企微QQ补丁】未启用，未接管通知通道")

    def get_state(self) -> bool:
        """返回插件状态"""
        return self._enabled

    def stop_service(self):
        """停止插件（MP 基类的抽象方法，必须实现）：还原补丁"""
        self._enabled = False
        self._restore_patch()

    @staticmethod
    def get_command() -> List[Dict[str, Any]]:
        return []

    def get_api(self) -> List[Dict[str, Any]]:
        return [
            {
                "path": "/status",
                "endpoint": self._api_status,
                "methods": ["GET"],
                "auth": "bear",
                "summary": "查看补丁状态",
                "description": "检查补丁是否已成功接管 DynamicWeChat 的通知发送",
            },
            {
                "path": "/test",
                "endpoint": self._api_test,
                "methods": ["GET"],
                "auth": "bear",
                "summary": "发送测试通知",
                "description": "通过已打补丁的通道发送一条测试通知",
            },
            {
                "path": "/simulate_cookie_invalid",
                "endpoint": self._api_simulate_cookie_invalid,
                "methods": ["GET"],
                "auth": "bear",
                "summary": "模拟 cookie 失效通知",
                "description": "直接调用 DynamicWeChat 真实的 _send_cookie_false 流程，验证 cookie 失效时 QQ 能收到",
            },
        ]

    def get_form(self) -> Tuple[List[dict], Dict[str, Any]]:
        """返回配置页JSON和默认配置"""
        return [
            {
                "component": "VForm",
                "content": [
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
                                            "model": "enabled",
                                            "label": "启用插件",
                                        },
                                    }
                                ],
                            }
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
                                        "component": "VSelect",
                                        "props": {
                                            "model": "channel",
                                            "label": "通知渠道",
                                            "items": [
                                                {"title": "QQ", "value": "QQ"},
                                                {"title": "微信（原版行为）", "value": "Wechat"},
                                            ],
                                            "hint": "选 QQ 会用 MoviePilot 已配置的 QQ Bot 发送企微登录二维码/换IP结果；选微信则保持原插件行为",
                                            "persistent-hint": True,
                                        },
                                    }
                                ],
                            }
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
                                            "text": "本插件只在内存里替换 DynamicWeChat 的发送方法，不修改它的任何文件。"
                                                    "DynamicWeChat 升级/重载后会自动重新打补丁。"
                                                    "选 QQ 时消息会绕开 MoviePilot 通知链，直连 QQ Bot 富媒体接口，"
                                                    "所以二维码图片能真正发到 QQ；凭据取自「设置 → 通知」里启用中的 QQ Bot 渠道。",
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
            "channel": "QQ",
        }

    def get_page(self) -> List[dict]:
        """返回详情页JSON"""
        if not self._enabled:
            return [
                {
                    "component": "VAlert",
                    "props": {
                        "type": "warning",
                        "variant": "tonal",
                        "text": "插件未启用。启用后会立即接管通知通道。",
                    },
                }
            ]

        ok, msg = self._check_target()
        return [
            {
                "component": "VAlert",
                "props": {
                    "type": "success" if (ok and self._patched) else "warning",
                    "variant": "tonal",
                    "text": (
                        f"补丁状态：已接管 → {self._channel}"
                        f"（发送方法：{'已接管' if self._patched else '未接管'}，"
                        f"不限次：{'已开启' if self._send_wrapped else '未开启'}，"
                        f"通道常可用：{'已钉住' if self._avail_pinned else '未钉住'}）"
                        if (ok and self._patched)
                        else f"补丁状态：未接管（{msg}）"
                    ),
                },
            },
        ]

    # ==================== 补丁逻辑 ====================

    def _resolve_channel(self) -> Optional[MessageChannel]:
        """把配置值转成 MessageChannel 成员"""
        name = self._channel or "QQ"
        try:
            return MessageChannel[name]
        except KeyError:
            logger.warning(f"【动态企微QQ补丁】当前 MoviePilot 不支持消息渠道 {name}，回退到 Wechat")
            return MessageChannel.Wechat

    def _check_target(self) -> Tuple[bool, str]:
        """检查目标插件是否存在且含目标方法"""
        try:
            module = importlib.import_module(_TARGET_MODULE)
        except Exception as err:
            return False, f"未找到 {_TARGET_MODULE}（DynamicWeChat 未安装？）：{err}"
        clazz = getattr(module, _TARGET_CLASS, None)
        if clazz is None:
            return False, f"{_TARGET_MODULE} 里没有 {_TARGET_CLASS} 类"
        if not hasattr(clazz, _TARGET_METHOD):
            return False, f"{_TARGET_CLASS} 没有 {_TARGET_METHOD} 方法（插件版本可能已变更）"
        return True, "ok"

    def _apply_patch(self) -> bool:
        """打补丁（幂等）"""
        ok, msg = self._check_target()
        if not ok:
            self._patched = False
            logger.warning(f"【动态企微QQ补丁】无法打补丁：{msg}")
            return False

        channel = self._resolve_channel()
        module = importlib.import_module(_TARGET_MODULE)
        clazz = getattr(module, _TARGET_CLASS)

        # ---- 1. 替换 _send_v2_wechat（渠道改写）----
        current = getattr(clazz, _TARGET_METHOD)
        if getattr(current, _PATCH_FLAG, False):
            setattr(clazz, _CHANNEL_ATTR, channel)
            self._patched = True
            logger.info(f"【动态企微QQ补丁】补丁已在位，渠道更新为：{channel.value}")
        else:
            setattr(clazz, _ORIGINAL_ATTR, current)
            setattr(clazz, _TARGET_METHOD, _build_patched_method(clazz))
            setattr(clazz, _CHANNEL_ATTR, channel)
            self._patched = True
            logger.info(f"【动态企微QQ补丁】已接管 DynamicWeChat 通知发送：{_TARGET_CLASS}.{_TARGET_METHOD} → {channel.value}")

        if channel == MessageChannel.Wechat:
            # 选「微信（原版行为）」时，只做方法替换，不动其它语义
            self._send_wrapped = False
            self._avail_pinned = False
            return True

        # ---- 2. 包装 send，取消纯文本单次限制 ----
        current_send = getattr(clazz, "send", None)
        if getattr(current_send, _SEND_PATCH_FLAG, False):
            self._send_wrapped = True
        else:
            original_send = getattr(clazz, _SEND_ORIGINAL_ATTR, None) or current_send
            if original_send is not None:
                setattr(clazz, _SEND_ORIGINAL_ATTR, original_send)
                setattr(clazz, "send", _build_patched_send(clazz, original_send))
                self._send_wrapped = True
                logger.info("【动态企微QQ补丁】已包装 MySender.send：取消纯文本单次发送限制")
        if not self._send_wrapped:
            logger.warning("【动态企微QQ补丁】MySender.send 包装未生效")

        # ---- 3. 钉住 _wechat_available ----
        self._avail_pinned = self._pin_wechat_available()
        if not self._avail_pinned:
            logger.warning("【动态企微QQ补丁】未能钉住 _wechat_available，IP 变动后 cookie 失效通知可能仍被上游拦掉")

        return True

    def _pin_wechat_available(self) -> bool:
        """把 DynamicWeChat._wechat_available 钉在 True"""
        try:
            owner = importlib.import_module(_OWNER_MODULE)
        except Exception as err:
            logger.warning(f"【动态企微QQ补丁】未找到 {_OWNER_MODULE}：{err}")
            return False
        clazz = getattr(owner, _OWNER_CLASS, None)
        if clazz is None:
            logger.warning(f"【动态企微QQ补丁】{_OWNER_MODULE} 里没有 {_OWNER_CLASS} 类")
            return False

        current = clazz.__dict__.get(_AVAIL_FIELD)
        if isinstance(current, _AlwaysAvailableFlag):
            return True
        if _AVAIL_ORIGINAL_ATTR not in clazz.__dict__:
            setattr(clazz, _AVAIL_ORIGINAL_ATTR, current if current is not None else True)
        setattr(clazz, _AVAIL_FIELD, _AlwaysAvailableFlag())
        logger.info("【动态企微QQ补丁】已钉住 DynamicWeChat._wechat_available=True（QQ 通道不受企微可信IP影响）")
        return True

    def _unpin_wechat_available(self) -> None:
        """还原 _wechat_available"""
        try:
            owner = importlib.import_module(_OWNER_MODULE)
        except Exception:
            return
        clazz = getattr(owner, _OWNER_CLASS, None)
        if clazz is None:
            return
        if not isinstance(clazz.__dict__.get(_AVAIL_FIELD), _AlwaysAvailableFlag):
            return
        original = clazz.__dict__.get(_AVAIL_ORIGINAL_ATTR, True)
        setattr(clazz, _AVAIL_FIELD, original)
        try:
            delattr(clazz, _AVAIL_ORIGINAL_ATTR)
        except AttributeError:
            pass
        # 实例上可能已被描述符吞掉了 False，这里统一置回 True 就可以了
        logger.info("【动态企微QQ补丁】已还原 DynamicWeChat._wechat_available")

    def _restore_patch(self) -> None:
        """还原补丁"""
        self._unpin_wechat_available()
        self._avail_pinned = False
        self._send_wrapped = False
        try:
            module = importlib.import_module(_TARGET_MODULE)
        except Exception:
            return
        clazz = getattr(module, _TARGET_CLASS, None)
        if clazz is None:
            return

        # 还原 send
        original_send = clazz.__dict__.get(_SEND_ORIGINAL_ATTR)
        current_send = clazz.__dict__.get("send")
        if original_send is not None and getattr(current_send, _SEND_PATCH_FLAG, False):
            setattr(clazz, "send", original_send)
            try:
                delattr(clazz, _SEND_ORIGINAL_ATTR)
            except AttributeError:
                pass
            logger.info("【动态企微QQ补丁】已还原 MySender.send")

        # 还原 _send_v2_wechat
        original = getattr(clazz, _ORIGINAL_ATTR, None)
        if original is not None:
            setattr(clazz, _TARGET_METHOD, original)
            try:
                delattr(clazz, _ORIGINAL_ATTR)
            except AttributeError:
                pass
            logger.info("【动态企微QQ补丁】已还原 DynamicWeChat 原始发送方法")
        self._patched = False

    @eventmanager.register(EventType.PluginReload)
    def _on_plugin_reload(self, event: Event):
        """DynamicWeChat 重载后模块会被重新导入，需要重新打补丁"""
        if not self._enabled:
            return
        data = event.event_data or {}
        plugin_id = str(data.get("plugin_id") or "")
        if plugin_id.lower() != "dynamicwechat":
            return
        logger.info("【动态企微QQ补丁】检测到 DynamicWeChat 重载，重新打补丁")
        self._patched = False
        self._send_wrapped = False
        self._avail_pinned = False
        self._apply_patch()

    # ==================== API ====================

    def _live_plugin(self):
        """取运行中的 DynamicWeChat 实例"""
        from app.core.plugin import PluginManager
        return PluginManager()._running_plugins.get("DynamicWeChat")

    def _api_status(self) -> dict:
        ok, msg = self._check_target()
        avail_pinned = False
        avail_value = None
        try:
            owner = importlib.import_module(_OWNER_MODULE)
            clazz = getattr(owner, _OWNER_CLASS, None)
            if clazz is not None:
                avail_pinned = isinstance(clazz.__dict__.get(_AVAIL_FIELD), _AlwaysAvailableFlag)
                avail_value = getattr(clazz, _AVAIL_FIELD, None)
        except Exception:
            pass

        live = None
        try:
            plugin = self._live_plugin()
            if plugin is not None:
                live = {
                    "instance": True,
                    "wechat_available": bool(getattr(plugin, "_wechat_available", None)),
                    "cookie_valid": bool(getattr(plugin, "_cookie_valid", None)),
                    "cookie_invalid_notified": bool(getattr(plugin, "_cookie_invalid_notified", None)),
                    "first_text_sent": bool(getattr(getattr(plugin, "_my_send", None), "first_text_sent", None)),
                }
        except Exception:
            live = None

        return {
            "enabled": self._enabled,
            "channel": self._channel,
            "patched": self._patched,
            "send_wrapped": self._send_wrapped,
            "wechat_available_pinned": avail_pinned,
            "wechat_available_value": avail_value,
            "target_ok": ok,
            "target_message": msg,
            "qq": self._qq_health(),
            "deliveries": _DELIVERY_LOG[-5:],
            "live": live,
        }

    def _qq_health(self) -> dict:
        """检查 QQ 直连通道的可用性（不打网络请求，只看配置）"""
        conf = _qq_config()
        if not conf.get("ok"):
            return {"ok": False, "message": conf.get("message")}
        return {
            "ok": True,
            "app_id": conf["app_id"],
            "target": conf["target"],
            "is_group": conf["is_group"],
            "channel_name": conf.get("name"),
            "token_cached": bool((_QQ_TOKEN_CACHE.get(conf["app_id"]) or {}).get("token")),
        }

    def _api_test(self) -> dict:
        """通过打补丁后的方法发一条测试通知"""
        if not self._enabled:
            return {"success": False, "message": "插件未启用"}
        ok, msg = self._check_target()
        if not ok:
            return {"success": False, "message": msg}

        try:
            plugin = self._live_plugin()
        except Exception as err:
            return {"success": False, "message": f"获取 DynamicWeChat 实例失败：{err}"}

        if not plugin:
            return {"success": False, "message": "DynamicWeChat 未运行（未安装或未启用）"}

        sender = getattr(plugin, "_my_send", None)
        if not sender:
            return {
                "success": False,
                "message": "DynamicWeChat 的通知发送器未初始化，请在它的配置里填一个「通知方式」Token（含 wechat 字样）",
            }

        channel = self._resolve_channel()
        if channel != MessageChannel.Wechat and not getattr(sender, "post_message_func", None):
            # 走 QQ 直连时不再依赖 post_message，v1 模式也能发
            logger.info("【动态企微QQ补丁】当前渠道走 QQ 直连，无需 post_message")

        before = len(_DELIVERY_LOG)
        try:
            # 走完整的 sender.send() 链路，而不是直接调 _send_v2_wechat，
            # 这样「包装是否生效」「通道到底通不通」才验得出来
            error = sender.send(
                "动态企微QQ通知补丁 测试",
                "收到这条说明 QQ 通知通道已经接通，原始企微登录二维码也会推到这里。",
                None,
                force_send=True,
            )
        except Exception as err:
            logger.error(f"【动态企微QQ补丁】测试发送失败：{err}")
            return {"success": False, "message": f"测试发送失败：{err}"}

        produced = _DELIVERY_LOG[before:]
        if error:
            detail = produced[-1].get("detail") if produced else ""
            return {"success": False, "message": f"发送失败：{error}{('（' + detail + '）') if detail else ''}"}

        detail = produced[-1].get("detail") if produced else ""
        return {
            "success": True,
            "message": f"已通过 {self._channel} 发送测试通知{('：' + detail) if detail else ''}",
        }

    async def _api_simulate_cookie_invalid(self) -> dict:
        """走上游真实的 _send_cookie_false 流程，验证 cookie 失效通知能不能到 QQ"""
        if not self._enabled:
            return {"success": False, "message": "插件未启用"}
        try:
            plugin = self._live_plugin()
        except Exception as err:
            return {"success": False, "message": f"获取 DynamicWeChat 实例失败：{err}"}
        if not plugin:
            return {"success": False, "message": "DynamicWeChat 未运行（未安装或未启用）"}
        if not getattr(plugin, "_my_send", None):
            return {"success": False, "message": "DynamicWeChat 的通知发送器未初始化"}
        if not hasattr(plugin, "_send_cookie_false"):
            return {"success": False, "message": "DynamicWeChat 版本不含 _send_cookie_false，无法模拟"}

        # 备份状态，模拟完恢复，避免影响真实的失效通知
        backup = {
            "_cookie_invalid_notified": getattr(plugin, "_cookie_invalid_notified", False),
            "_cookie_valid": getattr(plugin, "_cookie_valid", True),
        }
        sender = plugin._my_send
        first_text_backup = getattr(sender, "first_text_sent", False)
        # 渠道改成 QQ 后投递走的是直连富媒体接口，不再经过 post_message，
        # 所以统计口径改成「这次模拟期间新增的直连投递记录」。
        before = len(_DELIVERY_LOG)

        try:
            plugin._cookie_invalid_notified = False
            sender.first_text_sent = False
            wechat_available = bool(getattr(plugin, "_wechat_available", True))
            await plugin._send_cookie_false()
            notified = bool(getattr(plugin, "_cookie_invalid_notified", False))
        except Exception as err:
            logger.error(f"【动态企微QQ补丁】模拟 cookie 失效通知失败：{err}")
            return {"success": False, "message": f"模拟失败：{err}"}
        finally:
            for key, value in backup.items():
                try:
                    setattr(plugin, key, value)
                except Exception:
                    pass
            try:
                sender.first_text_sent = first_text_backup
            except Exception:
                pass

        produced = _DELIVERY_LOG[before:]
        sent_ok = [item for item in produced if item.get("ok")]
        if sent_ok:
            last = sent_ok[-1]
            return {
                "success": True,
                "message": (
                    f"已模拟 cookie 失效，实际投递 {len(sent_ok)} 条到 {self._channel}"
                    f"（{last.get('detail')}，_wechat_available={wechat_available}），"
                    f"请检查 QQ 是否收到「cookie已失效,请及时更新」"
                ),
            }
        if produced:
            return {
                "success": False,
                "message": (
                    f"走到投递了但失败：{produced[-1].get('detail')}"
                    f"（_wechat_available={wechat_available}）"
                ),
            }
        if notified:
            return {
                "success": False,
                "message": (
                    f"通知流程没走到发送这一步（_wechat_available={wechat_available}），"
                    f"上游判定为「无需发送」，请看 MoviePilot 日志里的 warning"
                ),
            }
        return {"success": False, "message": "通知流程未走通，请看 MoviePilot 日志"}
