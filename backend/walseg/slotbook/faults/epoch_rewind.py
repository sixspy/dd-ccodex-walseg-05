"""切口 05 · 页型 0xa5。"""

CUT_ID = 5
PAGE_TYPE = 0xa5
SLUG = 'epoch_rewind'
TITLE = '时间戳回绕当新段'
SYMPTOM = 'epoch 回拨仍递增段号'
H3_AXIS = "拒页 vs 隔离页卷"

# 主链路：时间戳回绕禁当新段升格。默认口径 hold_quarantine（乙路径）。
WIRED_POLICY = "hold_quarantine"


def wired() -> bool:
    return True
