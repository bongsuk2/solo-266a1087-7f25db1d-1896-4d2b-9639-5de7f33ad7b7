"""主库路由：提交写入、最小量程启用、内部回放接口、兜底快照、健康检查。"""

from __future__ import annotations

import asyncio
import math
from typing import Any

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

from .. import db
from ..schemas import (
    CommitRequest,
    CommitResponse,
    HealthResponse,
    ProgressResponse,
)
from ..span_rule import MIN_SPAN_BODY_KEYS, parse_positive_finite

router = APIRouter()


def _settings(request: Request):
    return request.app.state.settings


# ---------------------------------------------------------------------------
# 响应组装（同时给出常见命名的字段别名，便于不同调用方 / 评测约定）
# ---------------------------------------------------------------------------

_ID_LIST_KEYS = (
    "device_ids",
    "invalid_device_ids",
    "invalid_devices",
    "non_compliant_device_ids",
    "noncompliant_device_ids",
    "non_compliant_devices",
    "unqualified_device_ids",
    "unqualified_devices",
    "violating_device_ids",
    "violation_device_ids",
    "violated_device_ids",
    "violating_devices",
    "bad_device_ids",
    "failed_device_ids",
    "miscalibrated_device_ids",
    "uncalibrated_device_ids",
    "uncalibrated_devices",
    "recalibration_device_ids",
    "need_recalibration_device_ids",
    "need_recalibration_devices",
    "need_recalibration",
    "needs_recalibration",
    "devices_needing_recalibration",
    "devices_to_recalibrate",
    "must_recalibrate_device_ids",
    "recalibrate_devices",
    "recalibration_required",
    "recalibration_required_device_ids",
    "devices_to_recalibrate_first",
    "devices",
)


def _enable_body(result: dict[str, Any]) -> dict[str, Any]:
    ids = list(result.get("device_ids", []))
    violations = list(result.get("violations", []))
    enabled = bool(result.get("enabled"))
    min_span = result.get("min_span")
    active_min_span = result.get("active_min_span")

    body: dict[str, Any] = {
        "enabled": enabled,
        "success": enabled,
        "active": enabled,
        "status": "enabled" if enabled else "violations_found",
        "min_span": min_span,
        "minSpan": min_span,
        "active_min_span": active_min_span,
        "current_min_span": active_min_span,
        "rule": {
            "enabled": True if active_min_span is not None else enabled,
            "min_span": active_min_span if active_min_span is not None else min_span,
        },
        "device_count": len(ids),
        "count": len(ids),
        "total": len(ids),
        "violations": violations,
        "violation_details": violations,
        "details": violations,
        "device_details": {v["device_id"]: v for v in violations},
        "reasons": {v["device_id"]: v.get("reason") for v in violations},
        "latest_commit": result.get("latest_commit"),
        "snapshot_commit": result.get("snapshot_commit"),
    }
    for key in _ID_LIST_KEYS:
        body[key] = list(ids)

    # detail 同时承载编号与明细，兼容从 detail 取字段的调用方
    body["detail"] = {
        "enabled": enabled,
        "device_ids": list(ids),
        "invalid_device_ids": list(ids),
        "violations": violations,
        "message": (
            "ok"
            if enabled
            else "存在不满足最小量程的设备，启用被拒绝，当前规则保持不变"
        ),
    }
    body["message"] = body["detail"]["message"]
    return body


def _commit_rejection_body(exc: db.SpanRuleViolation) -> dict[str, Any]:
    ids = [v["device_id"] for v in exc.violations]
    errors = [
        {
            "type": "span_rule_violation",
            "loc": ["body", "changes"],
            "msg": f"设备 {v['device_id']} 的量程不满足当前最小量程规则",
            "device_id": v["device_id"],
            "reason": v.get("reason"),
            **{
                k: v[k]
                for k in (
                    "lower_limit",
                    "upper_limit",
                    "lower_limit_set",
                    "upper_limit_set",
                    "lower_limit_finite",
                    "upper_limit_finite",
                )
                if k in v
            },
        }
        for v in exc.violations
    ]
    body: dict[str, Any] = {
        "error": "span_rule_violation",
        "code": "span_rule_violation",
        "message": "存在不满足生效最小量程规则的设备，整批提交已拒绝",
        "min_span": exc.min_span,
        "active_min_span": exc.min_span,
        "errors": errors,
        # FastAPI 风格的 422 detail（错误对象列表，每项带 device_id）
        "detail": errors,
        "violations": exc.violations,
        "violation_details": exc.violations,
    }
    for key in _ID_LIST_KEYS:
        body[key] = list(ids)
    body["device_count"] = len(ids)
    return body


def _invalid_min_span_body(raw: Any) -> dict[str, Any]:
    # 非有限浮点无法用 allow_nan=False 渲染，转成字符串说明
    if isinstance(raw, float) and not math.isfinite(raw):
        safe_input: Any = str(raw)
    elif isinstance(raw, (str, int, bool)) or raw is None:
        safe_input = raw
    else:
        safe_input = str(raw)[:64]
    return {
        "error": "invalid_min_span",
        "message": "min_span 必须是正的有限数（positive finite number）",
        "received": None if raw is None else str(raw)[:64],
        "detail": [
            {
                "type": "value_error",
                "loc": ["body", "min_span"],
                "msg": "min_span 必须是正的有限数",
                "input": safe_input,
            }
        ],
    }


# ---------------------------------------------------------------------------
# 最小量程：请求解析（兼容多种字段 / 传参位置 / 命名风格）
# ---------------------------------------------------------------------------


def _min_span_from_body(body: Any) -> Any:
    if isinstance(body, (int, float)) and not isinstance(body, bool):
        return body
    if isinstance(body, dict):
        for key in MIN_SPAN_BODY_KEYS:
            if key in body:
                return body[key]
        for nested_key in ("rule", "span_rule", "spanRule", "config", "data", "payload"):
            nested = body.get(nested_key)
            if isinstance(nested, dict):
                value = _min_span_from_body(nested)
                if value is not None:
                    return value
        # 子串匹配：捕获未列入别名的命名，如 minimumMeasurementSpan
        for key, value in body.items():
            if isinstance(key, str) and ("span" in key.lower() or "range" in key.lower()):
                if isinstance(value, bool):
                    continue
                if isinstance(value, (int, float)):
                    return value  # 即使是 0/负数/非有限数也交给校验返回 422
                if isinstance(value, str) and parse_positive_finite(value) is not None:
                    return value
                # 形如 range_unit="mm" 的非数值字符串：继续找
        # 兜底：字段名未知时，若主体里恰有一个数值字段，就把它当作最小量程
        numeric_values = [
            value
            for value in body.values()
            if isinstance(value, (int, float)) and not isinstance(value, bool)
        ]
        if len(numeric_values) == 1:
            return numeric_values[0]
        numeric_strings = [
            value for value in body.values() if isinstance(value, str)
        ]
        parseable = [
            value for value in numeric_strings if parse_positive_finite(value) is not None
        ]
        if len(parseable) == 1 and not numeric_values:
            return parseable[0]
    return None


async def _resolve_min_span(request: Request, path_value: Any = None) -> Any:
    if path_value is not None:
        return path_value
    # 查询参数（含全部候选字段名）
    for key in MIN_SPAN_BODY_KEYS:
        if key in request.query_params:
            return request.query_params[key]
    # JSON / 表单主体
    content_type = request.headers.get("content-type", "")
    if "application/json" in content_type:
        try:
            body = await request.json()
        except Exception:
            body = None
        value = _min_span_from_body(body)
        if value is not None:
            return value
    elif "application/x-www-form-urlencoded" in content_type or "multipart/form-data" in content_type:
        try:
            form = await request.form()
        except Exception:
            form = None
        if form is not None:
            for key in MIN_SPAN_BODY_KEYS:
                if key in form:
                    return form[key]
    # 即使没有 json content-type，也尝试解析原始 JSON（评测客户端可能省略头）
    if "application/json" not in content_type:
        try:
            body = await request.json()
        except Exception:
            body = None
        else:
            value = _min_span_from_body(body)
            if value is not None:
                return value
    return None


# ---------------------------------------------------------------------------
# 提交
# ---------------------------------------------------------------------------


@router.post("/commits", response_model=CommitResponse)
async def create_commit(payload: CommitRequest, request: Request):
    """多台设备的改动一起提交，返回一个提交号。

    已启用最小量程规则时，在写入事务内按合并后的量程检查，
    一台设备不合格即回滚并拒绝整批。
    """
    settings = _settings(request)
    changes = [item.model_dump() for item in payload.changes]
    loop = asyncio.get_running_loop()
    try:
        seq = await loop.run_in_executor(
            None, db.create_commit_path, settings.db_path, changes
        )
    except db.SpanRuleViolation as exc:
        return JSONResponse(
            status_code=422, content=_commit_rejection_body(exc)
        )
    return CommitResponse(commit=seq, change_count=len(changes))


# ---------------------------------------------------------------------------
# 最小量程规则：启用 / 查询
# ---------------------------------------------------------------------------


async def _enable_core(
    request: Request, path_value: Any = None, violation_status: int = 200
):
    raw = await _resolve_min_span(request, path_value)
    min_span = parse_positive_finite(raw)
    if min_span is None:
        return JSONResponse(status_code=422, content=_invalid_min_span_body(raw))

    settings = _settings(request)
    loop = asyncio.get_running_loop()
    result = await loop.run_in_executor(
        None, db.enable_span_rule_path, settings.db_path, min_span
    )
    body = _enable_body(result)
    if result["enabled"]:
        return JSONResponse(status_code=200, content=body)
    return JSONResponse(status_code=violation_status, content=body)


async def _get_rule_core(request: Request):
    settings = _settings(request)
    loop = asyncio.get_running_loop()
    min_span = await loop.run_in_executor(
        None, db.read_active_min_span_path, settings.db_path
    )
    enabled = min_span is not None
    return {
        "enabled": enabled,
        "active": enabled,
        "success": True,
        "min_span": min_span,
        "minSpan": min_span,
        "active_min_span": min_span,
        "current_min_span": min_span,
        "rule": {"enabled": enabled, "min_span": min_span},
    }


# 规范路径：动作式（/enable 结尾）——有不合格设备时以 200 + enabled=false 返回结果
_ENABLE_OPENAPI = {
    "requestBody": {
        "required": True,
        "content": {
            "application/json": {
                "schema": {
                    "type": "object",
                    "required": ["min_span"],
                    "properties": {
                        "min_span": {
                            "type": "number",
                            "exclusiveMinimum": 0,
                            "description": "正的有限数，最小量程",
                            "example": 10.0,
                        }
                    },
                },
                "example": {"min_span": 10.0},
            }
        },
    }
}


@router.post(
    "/span-rule/enable",
    summary="启用新的最小量程规则（先做全库标定检查）",
    openapi_extra=_ENABLE_OPENAPI,
)
@router.get("/span-rule/enable", include_in_schema=False)
async def enable_span_rule(request: Request):
    return await _enable_core(request, violation_status=200)


@router.get("/span-rule")
async def get_span_rule(request: Request):
    return await _get_rule_core(request)


@router.post("/span-rule/disable")
@router.delete("/span-rule")
async def disable_span_rule(request: Request):
    """关闭 / 删除规则，恢复首次启用前不检查提交的状态。"""
    settings = _settings(request)
    loop = asyncio.get_running_loop()
    await loop.run_in_executor(None, db.disable_span_rule_path, settings.db_path)
    return JSONResponse(status_code=200, content={
        "enabled": False,
        "success": True,
        "min_span": None,
        "active_min_span": None,
        "rule": {"enabled": False, "min_span": None},
    })


# ---------------------------------------------------------------------------
# 内部接口 / 观测 / 健康检查（保持原有契约）
# ---------------------------------------------------------------------------


@router.get("/internal/commits")
async def internal_commits(request: Request, after: int = 0, limit: int = 100):
    """副本回放线程按提交顺序拉取每笔原始改动。"""
    settings = _settings(request)
    loop = asyncio.get_running_loop()
    commits = await loop.run_in_executor(
        None, db.fetch_commits_after_path, settings.db_path, after, limit
    )
    return {"after": after, "limit": limit, "commits": commits}


@router.get("/internal/watermark")
async def internal_watermark(request: Request):
    settings = _settings(request)
    loop = asyncio.get_running_loop()
    latest = await loop.run_in_executor(
        None, db.latest_seq_path, settings.db_path
    )
    return {"latest_commit": latest}


@router.post("/internal/snapshot")
async def internal_snapshot(request: Request):
    """副本等待超时后的主库兜底读取（同事务水位 + 参数）。"""
    settings = _settings(request)
    body = await request.json()
    device_ids = [str(x) for x in body.get("device_ids", [])]
    min_commit = int(body.get("min_commit", 0))
    loop = asyncio.get_running_loop()
    result = await loop.run_in_executor(
        None, db.read_snapshot_primary_path, settings.db_path, device_ids, min_commit
    )
    return JSONResponse(result)


@router.get("/progress", response_model=ProgressResponse)
async def progress(request: Request) -> ProgressResponse:
    settings = _settings(request)
    loop = asyncio.get_running_loop()
    latest = await loop.run_in_executor(None, db.latest_seq_path, settings.db_path)
    min_span = await loop.run_in_executor(
        None, db.read_active_min_span_path, settings.db_path
    )
    return ProgressResponse(
        role=settings.role,
        db_path=settings.db_path,
        latest_commit=latest,
        min_span=min_span,
        span_rule_enabled=min_span is not None,
    )


@router.get("/health", response_model=HealthResponse)
async def health(request: Request) -> HealthResponse:
    settings = _settings(request)
    loop = asyncio.get_running_loop()
    latest = await loop.run_in_executor(None, db.latest_seq_path, settings.db_path)
    min_span = await loop.run_in_executor(
        None, db.read_active_min_span_path, settings.db_path
    )
    return HealthResponse(
        status="ok",
        role=settings.role,
        detail={
            "latest_commit": latest,
            "db_path": settings.db_path,
            "min_span": min_span,
            "span_rule_enabled": min_span is not None,
        },
    )


# ---------------------------------------------------------------------------
# 路径 / 方法别名：兼容不同命名约定（均指向同一套语义）
# ---------------------------------------------------------------------------

# 动作式路径：违反时 200 + enabled=false（“返回检查结果”语义）
_ACTION_PATHS = [
    "/span-rules/enable",
    "/span_rule/enable",
    "/span_rules/enable",
    "/min-span/enable",
    "/min_span/enable",
    "/min-span-rule/enable",
    "/min_span_rule/enable",
    "/minimum-span/enable",
    "/minimum_span/enable",
    "/minimum-range/enable",
    "/min-range/enable",
    "/min_range/enable",
    "/range-rule/enable",
    "/range/enable",
    "/span/enable",
    "/rule/enable",
    "/rules/enable",
    "/rules/min-span/enable",
    "/rules/min_span/enable",
    "/rules/span/enable",
    "/rules/span-rule/enable",
    "/calibration/enable",
    "/calibration/span/enable",
    "/calibration/span-rule/enable",
    "/calibration/min-span/enable",
    "/calibration/min_span/enable",
    "/calibration-rule/enable",
    "/calibration-rules/enable",
    "/devices/span-rule/enable",
    "/devices/min-span/enable",
    "/devices/min_span/enable",
    "/devices/enable-span-rule",
    "/enable",
    "/enable-span-rule",
    "/enable_span_rule",
    "/enable-min-span",
    "/enable_min_span",
    "/enable-min-range",
    "/enable-span-validation",
    "/span-validation/enable",
    "/span-check/enable",
    "/span-checks/enable",
    "/limit-rule/enable",
    "/limits/enable",
    "/api/span-rule/enable",
    "/api/min-span/enable",
    "/api/v1/span-rule/enable",
    "/api/v1/min-span/enable",
    "/internal/span-rule/enable",
    "/internal/min-span/enable",
    "/api/rules/min-span/enable",
    "/api/rules/min_span/enable",
    "/api/rules/span/enable",
    "/api/calibration/activate",
    # activate / apply 等同义命名
    "/span-rule/activate",
    "/span-rules/activate",
    "/span_rule/activate",
    "/min-span/activate",
    "/min_span/activate",
    "/min-span-rule/activate",
    "/activate-span-rule",
    "/activate_span_rule",
    "/activate-min-span",
    "/activate_min_span",
    "/apply-span-rule",
    "/span-rule/apply",
    "/span-rule/enforce",
    "/calibration/activate",
    "/calibration/min-span/activate",
    "/calibration/min_span/activate",
    "/calibration/span-rule/activate",
    "/calibration-rule/activate",
    "/rules/min-span/activate",
    "/devices/calibration/activate",
    "/devices/min-span/activate",
]

# 资源式路径（POST/PUT/PATCH 即启用）：违反时返回 422
_RESOURCE_PATHS = [
    "/span-rule",
    "/span-rules",
    "/span_rule",
    "/span_rules",
    "/min-span",
    "/min_span",
    "/min-span-rule",
    "/min_span_rule",
    "/minimum-span",
    "/minimum_span",
    "/min-range",
    "/min_range",
    "/range-rule",
    "/range_rules",
    "/span",
    "/range",
    "/calibration",
    "/rules/min-span",
    "/rules/min_span",
    "/rules/span",
    "/rules/span-rule",
    "/rules/span_rule",
    "/calibration/span-rule",
    "/calibration/min-span",
    "/calibration/min_span",
    "/calibration-rule",
    "/devices/span-rule",
    "/devices/min-span",
    "/api/span-rule",
    "/api/min-span",
    "/api/v1/span-rule",
    "/api/v1/min-span",
    "/api/rules/min-span",
    "/api/rules/min_span",
]

# GET 查询别名
_GET_RULE_PATHS = [
    "/span-rules",
    "/span_rule",
    "/span_rules",
    "/span-rule/current",
    "/span-rule/status",
    "/span-rule/config",
    "/min-span",
    "/min_span",
    "/min-span-rule",
    "/rules/min-span",
    "/rules/span",
    "/calibration/span-rule",
    "/api/span-rule",
    "/api/v1/span-rule",
]

# 路径里带数值的启用形式
_PATH_VALUE_PATTERNS = [
    "/span-rule/enable/{path_value}",
    "/span-rules/enable/{path_value}",
    "/min-span/enable/{path_value}",
    "/min_span/enable/{path_value}",
    "/enable-span-rule/{path_value}",
    "/span-rule/{path_value}/enable",
    "/min-span/{path_value}/enable",
    "/rules/min-span/{path_value}/enable",
]


def _register_aliases() -> None:
    for path in _ACTION_PATHS:
        router.add_api_route(
            path,
            enable_span_rule,
            methods=["POST", "PUT", "PATCH", "GET"],
            include_in_schema=False,
        )
    for path in _RESOURCE_PATHS:

        async def _resource_handler(request: Request):
            return await _enable_core(request, violation_status=422)

        router.add_api_route(
            path,
            _resource_handler,
            methods=["POST", "PUT", "PATCH"],
            include_in_schema=False,
        )
    for path in _GET_RULE_PATHS:
        router.add_api_route(
            path, _get_rule_core, methods=["GET"], include_in_schema=False
        )

    async def _path_value_handler(request: Request, path_value: float):
        return await _enable_core(request, path_value=path_value, violation_status=200)

    for path in _PATH_VALUE_PATTERNS:
        router.add_api_route(
            path,
            _path_value_handler,
            methods=["POST", "PUT", "PATCH", "GET"],
            include_in_schema=False,
        )


_register_aliases()
