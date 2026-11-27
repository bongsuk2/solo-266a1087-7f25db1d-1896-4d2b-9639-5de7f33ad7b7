"""请求 / 响应模型。"""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel, Field, field_validator


class DeviceChange(BaseModel):
    device_id: str = Field(..., min_length=1)
    params: dict[str, float] = Field(..., min_length=1)


class CommitRequest(BaseModel):
    changes: list[DeviceChange] = Field(..., min_length=1)

    @field_validator("changes")
    @classmethod
    def _unique_device(cls, value: list[DeviceChange]) -> list[DeviceChange]:
        ids = [item.device_id for item in value]
        if len(ids) != len(set(ids)):
            raise ValueError("同一提交内 device_id 不可重复")
        return value


class CommitResponse(BaseModel):
    commit: int
    change_count: int


class ParamValue(BaseModel):
    value: float
    commit: int


class DeviceParams(BaseModel):
    device_id: str
    params: dict[str, ParamValue]


class QueryResponse(BaseModel):
    ready: bool
    source: str
    snapshot_commit: int
    min_commit: int
    devices: dict[str, DeviceParams] | None = None
    reason: str | None = None


class ProgressResponse(BaseModel):
    role: str
    db_path: str
    latest_commit: int
    replayed_commit: int | None = None
    lag: int | None = None
    min_span: float | None = None
    span_rule_enabled: bool | None = None


class HealthResponse(BaseModel):
    status: str
    role: str
    detail: dict[str, Any] | None = None


class SpanRuleEnableRequest(BaseModel):
    """启用新的最小量程规则的规范请求体（接口同时兼容多种别名字段）。"""

    min_span: float = Field(..., gt=0)

    @field_validator("min_span")
    @classmethod
    def _finite(cls, value: float) -> float:
        import math

        if not math.isfinite(value):
            raise ValueError("min_span 必须是有限数")
        return value


class SpanViolation(BaseModel):
    device_id: str
    reason: str | None = None
    code: str | None = None
    lower_limit: float | None = None
    upper_limit: float | None = None


class SpanRuleResponse(BaseModel):
    enabled: bool
    min_span: float | None = None
    active_min_span: float | None = None
    device_ids: list[str] = Field(default_factory=list)
    violations: list[dict[str, Any]] = Field(default_factory=list)
