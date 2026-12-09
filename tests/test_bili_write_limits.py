"""写额度配 0 是「禁止」，不是「不限」。

`WriteGuard.allowed` 写的是 ``if limit and used >= limit``——0 是假值会被跳过，
等于放行。用户把额度配成 0 想表达的是「这一类动作别做了」，结果反而变成无限额。
所以在进闸门前先挡这一档。
"""

from types import SimpleNamespace as NS
import unittest

from astrbot_host.native_extensions.bili.host import BiliHost
from astrbot_host.native_extensions.bili.source.core.cookie_keeper import WriteGuard


class WriteLimitZeroTests(unittest.TestCase):
    def screen(self, limits: dict, used: int = 0) -> tuple[bool, str]:
        """走真的 `_screen_write`，只把 self 换成一个够用的壳。"""
        guard = WriteGuard(limits=limits)
        for _ in range(used):
            guard.record("like")
        holder = NS(write_guard=guard, last_write_refusal="")
        allowed = BiliHost._screen_write(holder, "like")
        return allowed, holder.last_write_refusal

    def test_zero_means_refused(self):
        allowed, reason = self.screen({"like": 0})
        self.assertFalse(allowed)
        self.assertIn("禁止", reason)

    def test_unset_limit_falls_back_to_the_default(self):
        # 不配就是默认 50，一次都没用过时该放行
        allowed, reason = self.screen({})
        self.assertTrue(allowed)
        self.assertEqual(reason, "")

    def test_default_limit_still_bites_when_reached(self):
        allowed, reason = self.screen({}, used=50)
        self.assertFalse(allowed)
        self.assertIn("50", reason)

    def test_zero_refuses_even_though_nothing_was_used(self):
        # 这一条正是修复前会失败的地方：0 是假值，跳过判定就放行了
        allowed, _ = self.screen({"like": 0}, used=0)
        self.assertFalse(allowed)


if __name__ == "__main__":
    unittest.main()
