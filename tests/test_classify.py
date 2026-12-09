"""classify_reply 回归测试：直接跑 python tests/test_classify.py 即可，无需容器依赖。"""

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.classify import classify_reply  # noqa: E402


class ClassifyReplyTest(unittest.TestCase):
    def test_known_markers(self):
        cases = [
            ("⏱️ 今天已经签到过了", True, True),
            ("请勿重复签到！", True, True),
            ("您已经签到过了！", True, True),
            ("🌟 您已经签到过了！", True, True),
            ("今天的签到已完成", True, True),
            ("签到次数已用完", True, True),
        ]
        for body, ok, already in cases:
            with self.subTest(body=body):
                self.assertEqual(classify_reply(body, []), (ok, already))

    def test_user_keywords_win(self):
        self.assertEqual(classify_reply("签到成功！", ["签到成功"]), (True, False))
        self.assertEqual(classify_reply("CHECKIN SUCCESS", ["checkin success"]), (True, False))

    def test_intermediate_and_noise(self):
        self.assertEqual(classify_reply("✅ 正在签到,请稍后...", []), (False, False))
        self.assertEqual(classify_reply("你好", []), (False, False))
        self.assertEqual(classify_reply("", []), (False, False))
        self.assertEqual(classify_reply(None, []), (False, False))

    def test_long_bot_message_with_tail_marker(self):
        body = "请选择机器人\n🔮 主机器人\n🐅 备用机器人 | 🌟 您已经签到过了！\n邀请链接 https://t.me/x"
        self.assertEqual(classify_reply(body, []), (True, True))


if __name__ == "__main__":
    unittest.main(verbosity=2)
