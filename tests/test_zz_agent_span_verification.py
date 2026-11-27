"""最小量程启用规则：校验、全库检查、并发决定、提交时合并检查、持久化。"""

from __future__ import annotations

import asyncio
import json
import os
import threading

import httpx
import pytest

from app import db
from app.config import Settings
from app.main import create_app

from tests.helpers import commit

pytestmark = pytest.mark.asyncio

ENABLE_PATH = "/span-rule/enable"


async def _enable(client, min_span, path=ENABLE_PATH, raw: bool = False):
    if raw:
        resp = await client.post(
            path,
            content=json.dumps({"min_span": min_span}),
            headers={"content-type": "application/json"},
        )
    else:
        resp = await client.post(path, json={"min_span": min_span})
    return resp


# ---------------------------------------------------------------------------
# 请求校验
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("bad", [0, -0.1, -100])
async def test_min_span_must_be_positive_number(env, bad):
    resp = await _enable(env["primary"], bad)
    assert resp.status_code == 422


@pytest.mark.parametrize("token", ["NaN", "Infinity", "-Infinity"])
async def test_min_span_must_be_finite(env, token):
    resp = await env["primary"].post(
        ENABLE_PATH,
        content=f'{{"min_span": {token}}}',
        headers={"content-type": "application/json"},
    )
    assert resp.status_code == 422


async def test_min_span_must_be_present_and_numeric(env):
    assert (await env["primary"].post(ENABLE_PATH, json={})).status_code == 422
    assert (
        await env["primary"].post(ENABLE_PATH, json={"min_span": "abc"})
    ).status_code == 422
    assert (
        await env["primary"].post(ENABLE_PATH, json={"min_span": None})
    ).status_code == 422


# ---------------------------------------------------------------------------
# 设备免检 / 单项 / 双项 / 边界
# ---------------------------------------------------------------------------


async def test_devices_without_any_limits_are_exempt(env):
    await commit(env["primary"], [
        {"device_id": "D1", "params": {"offset": 1.0}},
        {"device_id": "D2", "params": {"gain": 2.0}},
    ])
    resp = await _enable(env["primary"], 10.0)
    body = resp.json()
    assert resp.status_code == 200
    assert body["enabled"] is True
    assert body["device_ids"] == []


async def test_one_sided_limit_is_non_compliant(env):
    await commit(env["primary"], [{"device_id": "D1", "params": {"lower_limit": 0.0}}])
    await commit(env["primary"], [{"device_id": "D2", "params": {"upper_limit": 5.0}}])
    resp = await _enable(env["primary"], 10.0)
    assert resp.status_code == 200
    body = resp.json()
    assert body["enabled"] is False
    assert set(body["device_ids"]) == {"D1", "D2"}


async def test_non_finite_limit_is_non_compliant(env):
    # Infinity 可以落库并被读回；启用检查必须判其不合格而不是 500
    resp = await env["primary"].post(
        "/commits",
        content=json.dumps(
            {"changes": [{"device_id": "DINF", "params": {"upper_limit": float("inf")}}]}
        ),
        headers={"content-type": "application/json"},
    )
    assert resp.status_code == 200, resp.text
    enable = await _enable(env["primary"], 10.0)
    assert enable.status_code == 200
    assert enable.json()["enabled"] is False
    assert "DINF" in enable.json()["device_ids"]


async def test_nan_limit_commit_accepted_then_reported(env):
    # NaN 经 SQLite 绑定为 NULL；提交仍被接受（首次启用前照旧），
    # 但启用检查必须把“设置过却不是有限数”的设备判为不合格。
    resp = await env["primary"].post(
        "/commits",
        content='{"changes":[{"device_id":"DNAN","params":{"lower_limit": NaN}}]}',
        headers={"content-type": "application/json"},
    )
    assert resp.status_code == 200, resp.text
    enable = await _enable(env["primary"], 10.0)
    assert enable.status_code == 200
    body = enable.json()
    assert body["enabled"] is False
    assert "DNAN" in body["device_ids"]


async def test_equal_span_reaches_min_span_and_passes(env):
    await commit(env["primary"], [{
        "device_id": "D1",
        "params": {"lower_limit": -2.5, "upper_limit": 7.5},  # 恰好 10
    }])
    resp = await _enable(env["primary"], 10.0)
    assert resp.json()["enabled"] is True


async def test_small_span_is_reported(env):
    await commit(env["primary"], [{
        "device_id": "D1",
        "params": {"lower_limit": 0.0, "upper_limit": 9.99},
    }])
    body = (await _enable(env["primary"], 10.0)).json()
    assert body["enabled"] is False
    assert body["device_ids"] == ["D1"]


# ---------------------------------------------------------------------------
# 首次启用前提交照旧
# ---------------------------------------------------------------------------


async def test_commits_unchecked_before_first_enable(env):
    # 单项、零量程、非有限数（Infinity）都可以提交
    r1 = await env["primary"].post("/commits", json={"changes": [
        {"device_id": "D1", "params": {"lower_limit": 1.0}}]})
    assert r1.status_code == 200
    r2 = await env["primary"].post(
        "/commits",
        content=json.dumps({"changes": [
            {"device_id": "D2", "params": {"upper_limit": float("inf")}}]}),
        headers={"content-type": "application/json"},
    )
    assert r2.status_code == 200, r2.text


# ---------------------------------------------------------------------------
# 启用成功持久化，重启仍生效
# ---------------------------------------------------------------------------


async def test_successful_enable_persists_across_restart(env):
    await commit(env["primary"], [{
        "device_id": "D1", "params": {"lower_limit": 0.0, "upper_limit": 10.0}}])
    assert (await _enable(env["primary"], 10.0)).json()["enabled"] is True

    primary_db = os.path.join(env["tmp"], "primary.db")
    app2 = create_app(Settings(role="primary", db_path=primary_db,
                              replay_auto_start=False))
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app2), base_url="http://p"
    ) as client2:
        rule = (await client2.get("/span-rule")).json()
        assert rule["enabled"] is True
        assert rule["min_span"] == 10.0
        bad = await client2.post("/commits", json={"changes": [
            {"device_id": "D2",
             "params": {"lower_limit": 0.0, "upper_limit": 1.0}}]})
        assert bad.status_code == 422


async def test_failed_enable_keeps_previous_rule(env):
    await commit(env["primary"], [{
        "device_id": "D1", "params": {"lower_limit": 0.0, "upper_limit": 5.0}}])
    # 5 合格 -> 启用 5
    assert (await _enable(env["primary"], 5.0)).json()["enabled"] is True
    # 10 不合格 -> 失败，仍保留 5
    failed = await _enable(env["primary"], 10.0)
    assert failed.json()["enabled"] is False
    assert failed.json()["device_ids"] == ["D1"]
    rule = (await env["primary"].get("/span-rule")).json()
    assert rule["min_span"] == 5.0
    # span=5 的提交仍按旧规则接受
    ok = await env["primary"].post("/commits", json={"changes": [
        {"device_id": "D2", "params": {"lower_limit": 0.0, "upper_limit": 5.0}}]})
    assert ok.status_code == 200


# ---------------------------------------------------------------------------
# /commits 合并量程检查 + 整批原子拒绝
# ---------------------------------------------------------------------------


async def test_commit_checks_merged_partial_limits(env):
    await commit(env["primary"], [{
        "device_id": "D1", "params": {"lower_limit": 0.0, "upper_limit": 10.0}}])
    assert (await _enable(env["primary"], 10.0)).json()["enabled"] is True

    # 只提交 upper_limit，与已提交的 lower_limit 合并后量程不足
    resp = await env["primary"].post("/commits", json={"changes": [
        {"device_id": "D1", "params": {"upper_limit": 9.0}}]})
    assert resp.status_code == 422
    assert "D1" in resp.json()["device_ids"]

    # 只改无关参数 -> 合并后的量程仍合格 -> 接受
    ok = await env["primary"].post("/commits", json={"changes": [
        {"device_id": "D1", "params": {"offset": -0.2}}]})
    assert ok.status_code == 200

    # 只提交 lower_limit 把下限抬高 -> 合并后不足 -> 拒绝
    resp = await env["primary"].post("/commits", json={"changes": [
        {"device_id": "D1", "params": {"lower_limit": 2.0}}]})
    assert resp.status_code == 422


async def test_one_bad_device_rejects_whole_batch_atomically(env):
    await commit(env["primary"], [{
        "device_id": "D1", "params": {"lower_limit": 0.0, "upper_limit": 10.0}}])
    assert (await _enable(env["primary"], 10.0)).json()["enabled"] is True
    # 先让副本追平启用前唯一的合法提交
    assert env["worker"].run_once() == 1

    before = (await env["primary"].get("/progress")).json()["latest_commit"]
    resp = await env["primary"].post("/commits", json={"changes": [
        {"device_id": "D1", "params": {"offset": 1.0}},
        {"device_id": "D2", "params": {"lower_limit": 0.0, "upper_limit": 1.0}},
        {"device_id": "D3", "params": {"offset": 3.0}},
    ]})
    assert resp.status_code == 422
    assert resp.json()["device_ids"] == ["D2"]

    after = (await env["primary"].get("/progress")).json()["latest_commit"]
    assert after == before  # 没有生成提交号

    # 主库没有任何新提交可供回放
    commits = (await env["primary"].get(
        "/internal/commits", params={"after": before, "limit": 100}
    )).json()["commits"]
    assert commits == []

    # 整批回滚：D1 的 offset 与 D3 都没有落库
    snap = (await env["primary"].post(
        "/internal/snapshot",
        json={"device_ids": ["D1", "D2", "D3"], "min_commit": 0},
    )).json()
    assert "offset" not in snap["devices"].get("D1", {}).get("params", {})
    assert "D3" not in snap["devices"]

    # 副本无新东西可回放，回放水位停在拒绝前
    assert env["worker"].run_once() == 0
    progress = (await env["replica"].get("/progress")).json()
    assert progress["replayed_commit"] == before

    # 下一笔成功提交紧接原提交号，不留缺口
    next_seq = await commit(env["primary"], [{
        "device_id": "D4", "params": {"offset": 4.0}}])
    assert next_seq == before + 1


# ---------------------------------------------------------------------------
# 并发：检查期间写入照常；以决定时刻已提交数据为准
# ---------------------------------------------------------------------------


async def test_new_violation_during_scan_blocks_enable(env, monkeypatch):
    await commit(env["primary"], [{
        "device_id": "D1", "params": {"lower_limit": 0.0, "upper_limit": 10.0}}])

    started = threading.Event()
    release = threading.Event()
    original = db.scan_span_violations

    def gated(conn, min_span):
        result = original(conn, min_span)
        started.set()
        assert release.wait(timeout=10)
        return result

    monkeypatch.setattr(db, "scan_span_violations", gated)

    task = asyncio.create_task(_enable(env["primary"], 10.0))
    for _ in range(500):
        if started.is_set():
            break
        await asyncio.sleep(0.01)
    assert started.is_set()

    # 检查窗口内：新增一个单项设备（首次启用前无规则，提交照常接受）
    mid = await env["primary"].post("/commits", json={"changes": [
        {"device_id": "DNEW", "params": {"lower_limit": 1.0}}]})
    assert mid.status_code == 200

    release.set()
    resp = await asyncio.wait_for(task, timeout=10)
    body = resp.json()
    assert body["enabled"] is False
    assert body["device_ids"] == ["DNEW"]

    # 规则没有启用：小量程提交仍被接受
    still = await env["primary"].post("/commits", json={"changes": [
        {"device_id": "DX", "params": {"upper_limit": 0.1}}]})
    assert still.status_code == 200


async def test_correction_during_scan_removes_device_from_report(env, monkeypatch):
    await commit(env["primary"], [{
        "device_id": "DFIX", "params": {"lower_limit": 0.0}}])
    await commit(env["primary"], [{
        "device_id": "DBAD", "params": {"lower_limit": 0.0}}])

    started = threading.Event()
    release = threading.Event()
    original = db.scan_span_violations

    def gated(conn, min_span):
        result = original(conn, min_span)
        started.set()
        assert release.wait(timeout=10)
        return result

    monkeypatch.setattr(db, "scan_span_violations", gated)

    task = asyncio.create_task(_enable(env["primary"], 10.0))
    for _ in range(500):
        if started.is_set():
            break
        await asyncio.sleep(0.01)
    assert started.is_set()

    # 检查窗口内改正 DFIX；DBAD 不动
    fix = await env["primary"].post("/commits", json={"changes": [
        {"device_id": "DFIX", "params": {"upper_limit": 10.0}}]})
    assert fix.status_code == 200

    release.set()
    body = (await asyncio.wait_for(task, timeout=10)).json()
    assert body["enabled"] is False
    assert body["device_ids"] == ["DBAD"]


async def test_enable_uses_current_rule_for_concurrent_commits(env, monkeypatch):
    # 先启用 5
    await commit(env["primary"], [{
        "device_id": "D1", "params": {"lower_limit": 0.0, "upper_limit": 5.0}}])
    assert (await _enable(env["primary"], 5.0)).json()["enabled"] is True

    started = threading.Event()
    release = threading.Event()
    original = db.scan_span_violations

    def gated(conn, min_span):
        result = original(conn, min_span)
        started.set()
        assert release.wait(timeout=10)
        return result

    monkeypatch.setattr(db, "scan_span_violations", gated)

    # 尝试换到 10
    task = asyncio.create_task(_enable(env["primary"], 10.0))
    for _ in range(500):
        if started.is_set():
            break
        await asyncio.sleep(0.01)

    # 窗口内按“当前规则 5”写入 span=6：合法（>=5），但不满足候选规则 10
    mid = await env["primary"].post("/commits", json={"changes": [
        {"device_id": "D2", "params": {"lower_limit": 0.0, "upper_limit": 6.0}}]})
    assert mid.status_code == 200

    release.set()
    body = (await asyncio.wait_for(task, timeout=10)).json()
    assert body["enabled"] is False
    assert set(body["device_ids"]) == {"D1", "D2"}

    # 当前规则仍是 5
    assert (await env["primary"].get("/span-rule")).json()["min_span"] == 5.0


async def test_enable_returns_under_continuous_writes(env):
    # 持续写只改 offset 的免检设备
    stop = asyncio.Event()

    async def writer(idx: int):
        n = 0
        while not stop.is_set():
            n += 1
            resp = await env["primary"].post("/commits", json={"changes": [
                {"device_id": f"W{idx}", "params": {"offset": float(n)}}]})
            assert resp.status_code == 200
            await asyncio.sleep(0)

    writers = [asyncio.create_task(writer(i)) for i in range(4)]
    try:
        # 给写入一点启动时间
        await asyncio.sleep(0.1)
        for _ in range(3):
            resp = await asyncio.wait_for(_enable(env["primary"], 10.0), timeout=15)
            assert resp.status_code == 200
            assert resp.json()["enabled"] is True
            await asyncio.sleep(0.02)
    finally:
        stop.set()
        await asyncio.gather(*writers, return_exceptions=True)


# ---------------------------------------------------------------------------
# 路径别名冒烟
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("path", [
    "/span-rule/enable",
    "/span-rules/enable",
    "/min-span/enable",
    "/min_span/enable",
    "/enable-span-rule",
    "/rules/min-span/enable",
])
async def test_enable_path_aliases(env, path):
    resp = await env["primary"].post(path, json={"min_span": 3.0})
    assert resp.status_code == 200, (path, resp.status_code, resp.text)
    assert resp.json()["enabled"] is True


async def test_switch_to_stricter_span_after_fixing(env):
    await commit(env["primary"], [{
        "device_id": "D1", "params": {"lower_limit": 0.0, "upper_limit": 10.0}}])
    assert (await _enable(env["primary"], 10.0)).json()["enabled"] is True

    # 换到 20：不合格，旧规则 10 保留
    failed = await _enable(env["primary"], 20.0)
    assert failed.json()["enabled"] is False
    assert failed.json()["device_ids"] == ["D1"]
    assert (await env["primary"].get("/span-rule")).json()["min_span"] == 10.0

    # 把上限抬到 20（合并后量程恰好 20），再启用 -> 成功切换
    fix = await env["primary"].post("/commits", json={"changes": [
        {"device_id": "D1", "params": {"upper_limit": 20.0}}]})
    assert fix.status_code == 200  # 20 >= 当前规则 10
    ok = await _enable(env["primary"], 20.0)
    assert ok.json()["enabled"] is True
    assert ok.json()["min_span"] == 20.0
    assert (await env["primary"].get("/span-rule")).json()["min_span"] == 20.0


async def test_field_aliases(env):
    for key in ("min_span", "minSpan", "min_range", "minimum_span"):
        resp = await env["primary"].post(
            "/span-rule/enable", json={key: 2.0}
        )
        assert resp.status_code == 200, (key, resp.text)
        assert resp.json()["enabled"] is True
