"""动态企微QQ通知补丁的桩测试。

覆盖 m21289 报的三个坑：
1. 补丁只换 `_send_v2_wechat` 不够 —— 上游 `_send_cookie_false` 先看 `_wechat_available`，
   IP 一变就被置 False，于是只打 warning 不调 `send()`，补丁永远没机会执行；
2. 上游 `send()` 对纯文本有「每实例只发一次」的限流（first_text_sent），
   会把 cookie 失效通知悄悄吞掉；
3. 旧补丁的发法无条件 `return None`，发不出去也报成功。
4. 走 MP 通知链发图必然丢图（qqbot 只认 http(s) 图片 URL，企微域名又不在
   SECURITY_IMAGE_DOMAINS 白名单里），所以 1.2.0 改成直连 QQ 富媒体接口。

运行：python3 -m unittest tests.test_dwqq -v
"""

import asyncio
import enum
import importlib.util
import itertools
import sys
import types
import unittest
from pathlib import Path
from unittest.mock import MagicMock

ROOT = Path(__file__).resolve().parents[1]
PLUGIN_PATH = ROOT / "plugins.v2/dynamicwechatqqpatch/__init__.py"

_seq = itertools.count()


def _module(name, **attrs):
    module = types.ModuleType(name)
    module.__path__ = []
    for key, value in attrs.items():
        setattr(module, key, value)
    sys.modules[name] = module
    parent, _, child = name.rpartition(".")
    if parent in sys.modules:
        setattr(sys.modules[parent], child, module)
    return module


class MessageChannel(enum.Enum):
    Wechat = "Wechat"
    QQ = "QQ"
    Telegram = "Telegram"


class NotificationType(enum.Enum):
    Plugin = "Plugin"


def make_sender_class():
    """照抄上游 helper.MySender 的关键语义（每次新建，用例之间不串味）。"""

    class FakeMySender:
        def __init__(self, token=None, func=None):
            self.tokens = token.split("||") if token else []
            self.channels = ["WeChat" for _ in self.tokens]
            self.first_text_sent = False
            self.init_success = bool(self.tokens)
            self.post_message_func = func

        @property
        def other_channel(self):
            return [(c, t) for c, t in zip(self.channels, self.tokens)
                    if c.lower() != "wechat"]

        def _try_send(self, title, content, image, channel, token):
            if channel == "WeChat" and self.post_message_func:
                return self._send_v2_wechat(title, content, image, token)
            return f"未知的通知方式: {channel}"

        def send(self, title, content=None, image=None, force_send=False,
                 diy_channel=None, diy_token=None):
            if not self.init_success:
                return None
            if not image and not force_send:
                if self.first_text_sent:
                    return None
                self.first_text_sent = True
            if diy_channel:
                return self._try_send(title, content, image, diy_channel, diy_token)
            for channel, token in zip(self.channels, self.tokens):
                result = self._try_send(title, content, image, channel, token)
                if result is None:
                    return None
            return "所有的通知方式都发送失败"

        def _send_v2_wechat(self, title, content, image, token):
            self.post_message_func(
                channel=MessageChannel.Wechat,
                mtype=NotificationType.Plugin,
                title=title,
                text=content,
                image=image,
                link=image,
                userid=None,
            )
            return None

        def reset_limit(self):
            self.first_text_sent = False

    return FakeMySender


def make_owner_class():
    """照抄上游 _send_cookie_false 的分支，用来验证补丁能否真走到发送。"""

    class FakeDynamicWeChat:
        _wechat_available = True

        def __init__(self, token="wechat"):
            self._cookie_invalid_notified = False
            self._cookie_valid = True
            self.systemmessage = MagicMock()
            self.delivered = []
            self._my_send = sys.modules[
                "app.plugins.dynamicwechat.helper"].MySender(token, func=self._post)

        def _post(self, *args, **kwargs):
            self.delivered.append(kwargs.get("channel"))

        async def _send_cookie_false(self):
            if self._cookie_invalid_notified:
                return None
            self._cookie_invalid_notified = True
            self._cookie_valid = False
            if self._my_send and self._wechat_available:
                error = await asyncio.to_thread(
                    self._my_send.send, title="cookie已失效,请及时更新",
                    content="x", image=None, force_send=False)
                if not error:
                    return None
            if self._my_send and self._my_send.other_channel:
                return None
            if self._my_send and not self._wechat_available and not self._my_send.other_channel:
                self.systemmessage.put("cookie已失效，但微信通知不可用且未配置第三方通知通道")
                return None
            return None

    return FakeDynamicWeChat


class PatchTest(unittest.TestCase):
    def setUp(self):
        for name in ("app", "app.core", "app.plugins", "app.schemas",
                     "app.plugins.dynamicwechat"):
            _module(name)

        class _EventManager:
            def register(self, *_args, **_kwargs):
                def decorator(func):
                    return func
                return decorator

        _module("app.core.event", Event=object, eventmanager=_EventManager())
        _module("app.log", logger=MagicMock())
        _module("app.plugins", _PluginBase=type("_PluginBase", (),
                                                {"__init__": lambda self: None}))
        _module("app.schemas.types",
                EventType=types.SimpleNamespace(PluginReload="plugin.reload"),
                MessageChannel=MessageChannel,
                NotificationType=NotificationType)
        _module("app.core.plugin", PluginManager=MagicMock)
        _module("app.plugins.dynamicwechat")
        _module("app.plugins.dynamicwechat.helper", MySender=make_sender_class())
        _module("app.plugins.dynamicwechat", DynamicWeChat=make_owner_class())

        self.helper = sys.modules["app.plugins.dynamicwechat.helper"]
        self.owner = sys.modules["app.plugins.dynamicwechat"].DynamicWeChat

        spec = importlib.util.spec_from_file_location(
            f"dwqq_under_test_{next(_seq)}", PLUGIN_PATH)
        self.dwqq = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(self.dwqq)

        # 渠道走 QQ 时投递走的是直连富媒体接口，不经过 post_message，
        # 这里换成记录器，既能断言「发了几条」，也不会真去打网络。
        self.delivered = []
        self.deliver_ok = True
        self.deliver_detail = "已发送文本"
        dwqq = self.dwqq

        def fake_deliver(title, content=None, image=None):
            self.delivered.append({"title": title, "content": content, "image": image})
            return self.deliver_ok, self.deliver_detail

        dwqq._qq_deliver = fake_deliver

        self.plugin = self.dwqq.DynamicWeChatQQPatch()
        self.plugin.init_plugin({"enabled": True, "channel": "QQ"})

    def test_channel_switched_to_qq(self):
        self.assertTrue(getattr(self.helper.MySender._send_v2_wechat,
                                self.dwqq._PATCH_FLAG, False))
        self.assertEqual(getattr(self.helper.MySender, self.dwqq._CHANNEL_ATTR),
                         MessageChannel.QQ)

        sent = []
        sender = self.helper.MySender("wechat", func=lambda **kw: sent.append(kw))
        sender.send("t", "c", None, force_send=True)
        # 走 QQ 后不再经过 post_message，而是直连富媒体接口
        self.assertEqual(sent, [])
        self.assertEqual(self.delivered[0]["title"], "t")

    def test_send_wrapper_bypasses_first_text_limit(self):
        sent = []
        sender = self.helper.MySender("wechat", func=lambda **kw: sent.append(kw))
        self.assertIsNone(sender.send("第一条", "x"))
        # 原版会在第二条纯文本上直接 return，包装后必须仍能发出去
        self.assertIsNone(sender.send("第二条", "y"))
        self.assertEqual(len(self.delivered), 2)

    def test_wechat_available_pinned_true(self):
        plugin = self.owner()
        self.assertTrue(plugin._wechat_available)
        plugin._wechat_available = False  # 模拟公网 IP 变动
        self.assertTrue(plugin._wechat_available)
        self.assertTrue(getattr(self.owner, "_wechat_available"))

    def test_cookie_invalid_reaches_qq(self):
        plugin = self.owner()
        plugin._wechat_available = False  # 上游已经判过「微信不可用」
        self.assertFalse(plugin._my_send.other_channel)
        asyncio.run(plugin._send_cookie_false())
        self.assertEqual(len(self.delivered), 1)
        self.assertIn("cookie已失效", self.delivered[0]["title"])
        plugin.systemmessage.put.assert_not_called()

    def test_baseline_without_patch_does_not_send(self):
        """反证：不打补丁时同一条路径不会发出任何东西。"""
        self.plugin._restore_patch()
        plugin = self.owner()
        plugin._wechat_available = False
        asyncio.run(plugin._send_cookie_false())
        self.assertEqual(plugin.delivered, [])
        plugin.systemmessage.put.assert_called_once()

    def test_failure_is_reported_not_swallowed(self):
        """发送异常不能假装成功：上游 send() 必须收到错误，而不是 None。"""
        self.deliver_ok = False
        self.deliver_detail = "QQ 通道炸了"

        sender = self.helper.MySender("wechat", func=lambda **kw: None)
        result = sender.send("t", "c", None, force_send=True)
        self.assertIsNotNone(result)
        # 上游 send() 会把各通道的具体错误吞掉，统一返回这句话；
        # 具体原因在 _send_v2_wechat 里已经 logger.error 出去了。
        self.assertIn("发送失败", result)
        self.assertEqual(self.delivered[-1]["title"], "t")

    def test_restore_brings_back_original(self):
        self.plugin._restore_patch()
        self.assertFalse(getattr(self.helper.MySender._send_v2_wechat,
                                 self.dwqq._PATCH_FLAG, False))
        sent = []
        sender = self.helper.MySender("wechat", func=lambda **kw: sent.append(kw))
        sender.send("t", "c", None, force_send=True)
        self.assertEqual(sent[0]["channel"], MessageChannel.Wechat)
        self.assertEqual(self.delivered, [])

    def test_reapply_is_idempotent(self):
        """重载后再打一次补丁，不应把包装套自己身上。"""
        self.plugin._apply_patch()
        sent = []
        sender = self.helper.MySender("wechat", func=lambda **kw: sent.append(kw))
        self.assertIsNone(sender.send("t", "c", None))
        # 再打一次补丁不应该把 QQ 投递套两遍
        self.assertEqual(len(self.delivered), 1)

    def test_image_goes_through_direct_channel(self):
        """二维码这类带图消息也必须走直连，不能退回 post_message。"""
        sent = []
        sender = self.helper.MySender("wechat", func=lambda **kw: sent.append(kw))
        self.assertIsNone(sender.send("企业微信登录二维码", None,
                                      "https://work.weixin.qq.com/x.png"))
        self.assertEqual(sent, [])
        self.assertEqual(self.delivered[-1]["image"], "https://work.weixin.qq.com/x.png")


if __name__ == "__main__":
    unittest.main()
