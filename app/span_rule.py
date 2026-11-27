"""最小量程规则的纯领域逻辑。

设备量程由两个普通标定参数表达：``lower_limit`` / ``upper_limit``。

判定规则（与持久化、HTTP 层无关）：

- 两项都**从未设置** -> 免检（exempt）；
- 只要设置了其中一项 -> 两项都必须是有限数，且
  ``upper_limit - lower_limit >= min_span``（达到最小量程，等值算合格）；
- 否则不合格，并给出稳定的 reason 代码。
"""

from __future__ import annotations

import math
from typing import Any

LOWER_LIMIT = "lower_limit"
UPPER_LIMIT = "upper_limit"

# 合格 / 免检时 reason 为 None；不合格时使用以下稳定代码
REASON_MISSING_PAIR = "both_limits_required_when_one_set"
REASON_NOT_FINITE = "limits_must_be_finite_numbers"
REASON_SPAN_TOO_SMALL = "upper_minus_lower_below_min_span"

# 各种可能的“最小量程”请求字段名（兼容不同命名习惯）
MIN_SPAN_BODY_KEYS = (
    "min_span",
    "minSpan",
    "min_span_value",
    "minSpanValue",
    "minimum_span",
    "minimumSpan",
    "minimum_span_value",
    "min_range",
    "minRange",
    "minimum_range",
    "minimumRange",
    "minimum_range_value",
    "required_span",
    "requiredSpan",
    "required_min_span",
    "span_min",
    "span_threshold",
    "min_threshold",
    "threshold",
    "span",
    "range_min",
    "minimum",
    "min",
    "value",
)

MIN_SPAN_QUERY_KEYS = (
    "min_span",
    "minSpan",
    "min_range",
    "minRange",
    "minimum_span",
    "minimum_range",
    "span",
)


def is_finite_number(value: Any) -> bool:
    """真正的数值且有限；bool 不算数。"""
    if isinstance(value, bool):
        return False
    if isinstance(value, (int, float)):
        return math.isfinite(float(value))
    return False


def parse_positive_finite(value: Any) -> float | None:
    """把输入解析成正的有限浮点数；不合法返回 None。

    不接受 bool、字符串、None、NaN / Infinity / <= 0。
    """
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        number = float(value)
    elif isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        try:
            number = float(text)
        except ValueError:
            return None
    else:
        return None
    if not math.isfinite(number) or number <= 0:
        return None
    return number


def evaluate_limits(
    lower: Any,
    upper: Any,
    lower_present: bool,
    upper_present: bool,
    min_span: float,
) -> tuple[bool, str | None]:
    """返回 (是否合格, 不合格原因)。两项都未设置时免检（合格）。"""
    if not lower_present and not upper_present:
        return True, None

    lower_ok = is_finite_number(lower)
    upper_ok = is_finite_number(upper)
    if not lower_present or not upper_present:
        return False, REASON_MISSING_PAIR
    if not lower_ok or not upper_ok:
        return False, REASON_NOT_FINITE

    if float(upper) - float(lower) < float(min_span):
        return False, REASON_SPAN_TOO_SMALL
    return True, None


def evaluate_device_params(
    params: dict[str, Any], min_span: float
) -> tuple[bool, str | None]:
    """评估一台设备的合并后参数。

    ``params`` 中键存在即代表该项“被设置过”，即使值为 None
    （SQLite 会把 NaN 绑定成 NULL）。
    """
    lower_present = LOWER_LIMIT in params
    upper_present = UPPER_LIMIT in params
    return evaluate_limits(
        params.get(LOWER_LIMIT),
        params.get(UPPER_LIMIT),
        lower_present,
        upper_present,
        min_span,
    )


def json_safe_number(value: Any) -> float | None:
    """把非有限浮点数转成 None，保证 allow_nan=False 的 JSON 响应可渲染。"""
    if is_finite_number(value):
        return float(value)
    return None
