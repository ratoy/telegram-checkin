"""签到回执判定（独立模块，方便脱离容器做单测）。"""

ALREADY_DONE_MARKERS = (
    "已经签到", "已签到", "签到过", "重复签到", "请勿重复", "今天已签",
    "已经签过", "已领取", "已经领取", "已完成签到", "已打过卡", "签到已完成",
    "已签", "今天签到", "签到次数已用完",
)


def classify_reply(body: str, keywords) -> tuple[bool, bool]:
    """判定回执是否算成功。返回 (是否成功, 是否为“今天已签到过”)。

    先匹配用户配置的 success_keywords，命中即成功但不标记“已签到”；
    再匹配内置的“今天已签到过”标记，命中算成功且标记已签到；
    都不中才判失败。
    """
    text = (body or "").strip().casefold()
    if not text:
        return False, False
    for word in keywords or ():
        word = str(word).strip().casefold()
        if word and word in text:
            return True, False
    for marker in ALREADY_DONE_MARKERS:
        if marker.casefold() in text:
            return True, True
    return False, False
