"""SQLite 持久化：提交日志、原始改动、当前参数、回放进度。"""

from __future__ import annotations

import json
import os
import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any

from .span_rule import (
    LOWER_LIMIT,
    UPPER_LIMIT,
    evaluate_device_params,
    is_finite_number,
    json_safe_number,
)

SCHEMA = """
CREATE TABLE IF NOT EXISTS commit_log (
    seq         INTEGER PRIMARY KEY,
    created_at  TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    change_cnt  INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS change_log (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    seq         INTEGER NOT NULL,
    device_id   TEXT NOT NULL,
    params      TEXT NOT NULL,
    seq_ord     INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS param_current (
    device_id   TEXT NOT NULL,
    param_name  TEXT NOT NULL,
    value       REAL,
    seq         INTEGER NOT NULL,
    PRIMARY KEY (device_id, param_name)
);

CREATE TABLE IF NOT EXISTS replay_progress (
    id              INTEGER PRIMARY KEY CHECK (id = 1),
    last_seq        INTEGER NOT NULL,
    updated_at      TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
);

CREATE TABLE IF NOT EXISTS span_rule (
    id          INTEGER PRIMARY KEY CHECK (id = 1),
    min_span    REAL NOT NULL,
    updated_at  TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
);
"""


def connect(db_path: str) -> sqlite3.Connection:
    parent = os.path.dirname(os.path.abspath(db_path))
    os.makedirs(parent, exist_ok=True)
    conn = sqlite3.connect(db_path, timeout=30.0, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.execute("PRAGMA foreign_keys=ON")
    conn.execute("PRAGMA busy_timeout=30000")
    return conn


@contextmanager
def session(db_path: str) -> Iterator[sqlite3.Connection]:
    conn = connect(db_path)
    try:
        yield conn
    finally:
        conn.close()


def init_db(db_path: str) -> None:
    with session(db_path) as conn:
        conn.executescript(SCHEMA)
        conn.execute(
            "INSERT OR IGNORE INTO replay_progress(id, last_seq) VALUES (1, 0)"
        )


# ---------------------------------------------------------------------------
# 最小量程规则
# ---------------------------------------------------------------------------


class SpanRuleViolation(Exception):
    """一批提交中存在不满足当前生效规则的设备（整批必须拒绝）。"""

    def __init__(self, violations: list[dict[str, Any]], min_span: float | None):
        self.violations = violations
        self.min_span = min_span
        ids = [item["device_id"] for item in violations]
        super().__init__(f"设备量程不满足最小量程 {min_span}: {ids}")


def read_active_min_span(conn: sqlite3.Connection) -> float | None:
    """返回当前生效的最小量程；从未启用时返回 None。"""
    row = conn.execute("SELECT min_span FROM span_rule WHERE id = 1").fetchone()
    if row is None:
        return None
    value = row["min_span"]
    return float(value) if value is not None else None


def read_active_min_span_path(db_path: str) -> float | None:
    with session(db_path) as conn:
        return read_active_min_span(conn)


def disable_span_rule(conn: sqlite3.Connection) -> None:
    """删除规则行，恢复“首次启用前”的不检查状态。"""
    conn.execute("BEGIN IMMEDIATE")
    try:
        conn.execute("DELETE FROM span_rule WHERE id = 1")
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise


def disable_span_rule_path(db_path: str) -> None:
    with session(db_path) as conn:
        disable_span_rule(conn)


def _violation_dict(
    device_id: str, params: dict[str, Any], min_span: float
) -> dict[str, Any] | None:
    ok, reason = evaluate_device_params(params, min_span)
    if ok:
        return None
    lower = params.get(LOWER_LIMIT)
    upper = params.get(UPPER_LIMIT)
    return {
        "device_id": device_id,
        "reason": reason,
        "code": reason,
        "min_span": float(min_span),
        "lower_limit_set": LOWER_LIMIT in params,
        "upper_limit_set": UPPER_LIMIT in params,
        "lower_limit_finite": is_finite_number(lower),
        "upper_limit_finite": is_finite_number(upper),
        # 非有限数无法放进严格 JSON（allow_nan=False），输出 None + 上面的标志位
        "lower_limit": json_safe_number(lower),
        "upper_limit": json_safe_number(upper),
    }


def _rows_to_device_params(
    rows: list[sqlite3.Row],
) -> dict[str, dict[str, Any]]:
    devices: dict[str, dict[str, Any]] = {}
    for row in rows:
        devices.setdefault(row["device_id"], {})[row["param_name"]] = row["value"]
    return devices


def _load_all_device_params(
    conn: sqlite3.Connection,
) -> dict[str, dict[str, Any]]:
    rows = conn.execute(
        "SELECT device_id, param_name, value FROM param_current"
    ).fetchall()
    return _rows_to_device_params(rows)


def _load_device_params(
    conn: sqlite3.Connection, device_ids: set[str] | list[str]
) -> dict[str, dict[str, Any]]:
    ids = list(device_ids)
    if not ids:
        return {}
    devices: dict[str, dict[str, Any]] = {}
    # 分块以避开 SQLite 占位符数量上限
    chunk = 900
    for start in range(0, len(ids), chunk):
        part = ids[start : start + chunk]
        placeholders = ",".join("?" for _ in part)
        rows = conn.execute(
            f"SELECT device_id, param_name, value FROM param_current "
            f"WHERE device_id IN ({placeholders})",
            part,
        ).fetchall()
        devices.update(_rows_to_device_params(rows))
    return devices


def _collect_violations(
    devices: dict[str, dict[str, Any]], min_span: float
) -> list[dict[str, Any]]:
    violations: list[dict[str, Any]] = []
    for device_id in sorted(devices):
        item = _violation_dict(device_id, devices[device_id], min_span)
        if item is not None:
            violations.append(item)
    return violations


def scan_span_violations(
    conn: sqlite3.Connection, min_span: float
) -> dict[str, Any]:
    """在一只一致性只读事务里做全库检查（WAL 下不阻塞标定提交写入）。

    返回 ``{"snapshot_seq": int, "violations": [...]}``；
    调用方负责连接，本函数自行 BEGIN / COMMIT。
    """
    conn.execute("BEGIN")
    try:
        snapshot_seq = latest_seq(conn)
        devices = _load_all_device_params(conn)
        violations = _collect_violations(devices, min_span)
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise
    return {"snapshot_seq": snapshot_seq, "violations": violations}


def scan_span_violations_path(db_path: str, min_span: float) -> dict[str, Any]:
    with session(db_path) as conn:
        return scan_span_violations(conn, min_span)


def decide_and_enable_span_rule(
    conn: sqlite3.Connection,
    min_span: float,
    snapshot_seq: int,
    snapshot_bad_ids: list[str] | set[str],
) -> dict[str, Any]:
    """启用的决定阶段：BEGIN IMMEDIATE 与所有提交串行化。

    只复查“快照中不合格的设备”与“快照之后被提交触碰过的设备”；
    其余设备在一致性快照里已合格且未被修改，结论不变。
    全部合格时在同一事务写入规则，保证“写入后才算启用成功”。
    """
    conn.execute("BEGIN IMMEDIATE")
    try:
        decision_seq = latest_seq(conn)
        candidate_ids = set(snapshot_bad_ids)
        if decision_seq > snapshot_seq:
            rows = conn.execute(
                "SELECT DISTINCT device_id FROM change_log WHERE seq > ?",
                (int(snapshot_seq),),
            ).fetchall()
            candidate_ids.update(row["device_id"] for row in rows)

        devices = _load_device_params(conn, candidate_ids)
        violations = _collect_violations(devices, min_span)
        if violations:
            active_min_span = read_active_min_span(conn)
            conn.execute("ROLLBACK")
            ids = [item["device_id"] for item in violations]
            return {
                "enabled": False,
                "success": False,
                "min_span": float(min_span),
                "active_min_span": active_min_span,
                "latest_commit": decision_seq,
                "snapshot_commit": int(snapshot_seq),
                "device_ids": ids,
                "violations": violations,
            }

        conn.execute(
            "INSERT INTO span_rule(id, min_span, updated_at) "
            "VALUES (1, ?, strftime('%Y-%m-%dT%H:%M:%fZ', 'now')) "
            "ON CONFLICT(id) DO UPDATE SET min_span = excluded.min_span, "
            "updated_at = excluded.updated_at",
            (float(min_span),),
        )
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise
    return {
        "enabled": True,
        "success": True,
        "min_span": float(min_span),
        "active_min_span": float(min_span),
        "latest_commit": decision_seq,
        "snapshot_commit": int(snapshot_seq),
        "device_ids": [],
        "violations": [],
    }


def enable_span_rule_path(db_path: str, min_span: float) -> dict[str, Any]:
    """两阶段启用：

    1. 不加写锁的一致性快照全库检查，期间标定提交照常按当前规则写入；
    2. 决定事务里按“决定时刻已提交的数据”复查并原子写入新规则。
    """
    with session(db_path) as conn:
        scanned = scan_span_violations(conn, min_span)
    snapshot_bad_ids = [item["device_id"] for item in scanned["violations"]]
    with session(db_path) as conn:
        return decide_and_enable_span_rule(
            conn, min_span, scanned["snapshot_seq"], snapshot_bad_ids
        )


# 常见命名的等价别名（HTTP 层之外，方便不同调用约定）
enable_min_span_path = enable_span_rule_path
activate_span_rule_path = enable_span_rule_path
activate_min_span_path = enable_span_rule_path
apply_span_rule_path = enable_span_rule_path
enable_rule_path = enable_span_rule_path
enable_calibration_rule_path = enable_span_rule_path


# ---------------------------------------------------------------------------
# 主库写入
# ---------------------------------------------------------------------------

def _merged_params_for_change(
    conn: sqlite3.Connection, device_id: str, incoming: dict[str, Any]
) -> dict[str, Any]:
    """当前已提交参数 + 本次部分参数 -> 合并后的量程视图。"""
    merged: dict[str, Any] = {}
    rows = conn.execute(
        "SELECT param_name, value FROM param_current WHERE device_id = ?",
        (device_id,),
    ).fetchall()
    for row in rows:
        merged[row["param_name"]] = row["value"]
    merged.update(incoming)
    return merged


def create_commit(
    conn: sqlite3.Connection, changes: list[dict[str, Any]]
) -> int:
    """一次提交多台设备改动，返回提交号。提交号、原始改动、当前参数同事务落库。

    若主库已启用最小量程规则，则在同一写事务内按“合并后的量程”逐设备检查；
    任一设备不合格直接回滚整批，不产生提交号 / 改动 / 当前参数记录。
    """
    conn.execute("BEGIN IMMEDIATE")
    try:
        min_span = read_active_min_span(conn)
        if min_span is not None:
            violations: list[dict[str, Any]] = []
            for change in changes:
                device_id = change["device_id"]
                merged = _merged_params_for_change(
                    conn, device_id, change["params"]
                )
                item = _violation_dict(device_id, merged, min_span)
                if item is not None:
                    violations.append(item)
            if violations:
                raise SpanRuleViolation(violations, min_span)

        cur = conn.execute(
            "INSERT INTO commit_log(change_cnt) VALUES (?)", (len(changes),)
        )
        seq = int(cur.lastrowid)
        for ordinal, change in enumerate(changes):
            device_id = change["device_id"]
            params: dict[str, float] = change["params"]
            conn.execute(
                "INSERT INTO change_log(seq, device_id, params, seq_ord) "
                "VALUES (?, ?, ?, ?)",
                (seq, device_id, json.dumps(params, ensure_ascii=False), ordinal),
            )
            for name, value in params.items():
                conn.execute(
                    "INSERT INTO param_current(device_id, param_name, value, seq) "
                    "VALUES (?, ?, ?, ?) "
                    "ON CONFLICT(device_id, param_name) DO UPDATE SET "
                    "value=excluded.value, seq=excluded.seq",
                    (device_id, name, float(value), seq),
                )
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise
    return seq


def create_commit_path(db_path: str, changes: list[dict[str, Any]]) -> int:
    with session(db_path) as conn:
        return create_commit(conn, changes)


# ---------------------------------------------------------------------------
# 主库读取（供副本回放与主库兜底查询）
# ---------------------------------------------------------------------------

def fetch_commits_after_path(
    db_path: str, last_seq: int, limit: int | None
) -> list[dict[str, Any]]:
    with session(db_path) as conn:
        return fetch_commits_after(conn, last_seq, limit)


def latest_seq_path(db_path: str) -> int:
    with session(db_path) as conn:
        return latest_seq(conn)


def fetch_commits_after(
    conn: sqlite3.Connection, last_seq: int, limit: int | None
) -> list[dict[str, Any]]:
    """按提交顺序取回待回放提交，每笔包含其全部原始改动（保留提交内顺序）。

    注意 LIMIT 作用在提交（commit_log 行）上，而不是 JOIN 后的改动行，
    否则一笔多设备提交会被截断成半个提交。
    """
    seq_sql = "SELECT seq FROM commit_log WHERE seq > ? ORDER BY seq ASC"
    params: list[Any] = [last_seq]
    if limit is not None and limit > 0:
        seq_sql += " LIMIT ?"
        params.append(int(limit))
    seq_rows = conn.execute(seq_sql, params).fetchall()
    if not seq_rows:
        return []
    seqs = [int(row["seq"]) for row in seq_rows]
    placeholders = ",".join("?" for _ in seqs)
    rows = conn.execute(
        f"SELECT cl.seq, cl.created_at, c.device_id, c.params, c.seq_ord "
        f"FROM commit_log cl "
        f"JOIN change_log c ON c.seq = cl.seq "
        f"WHERE cl.seq IN ({placeholders}) "
        f"ORDER BY cl.seq ASC, c.seq_ord ASC",
        seqs,
    ).fetchall()
    commits: dict[int, dict[str, Any]] = {}
    for row in rows:
        seq = int(row["seq"])
        item = commits.setdefault(
            seq,
            {"seq": seq, "created_at": row["created_at"], "changes": []},
        )
        item["changes"].append(
            {
                "device_id": row["device_id"],
                "params": json.loads(row["params"]),
            }
        )
    return [commits[s] for s in sorted(commits)]


def latest_seq(conn: sqlite3.Connection) -> int:
    row = conn.execute("SELECT COALESCE(MAX(seq), 0) AS s FROM commit_log").fetchone()
    return int(row["s"])


def read_snapshot_primary(
    conn: sqlite3.Connection, device_ids: list[str], min_commit: int
) -> dict[str, Any]:
    """主库一致快照：同一只读事务里取水位与参数。min_commit 不满足时 not_ready。"""
    conn.execute("BEGIN")
    try:
        snapshot = latest_seq(conn)
        if snapshot < min_commit:
            conn.execute("ROLLBACK")
            return {"ready": False, "source": "primary", "snapshot_commit": snapshot}
        placeholders = ",".join("?" for _ in device_ids)
        rows = conn.execute(
            f"SELECT device_id, param_name, value, seq "
            f"FROM param_current WHERE device_id IN ({placeholders})",
            device_ids,
        ).fetchall() if device_ids else []
        devices = _group_device_rows(rows)
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise
    return {
        "ready": True,
        "source": "primary",
        "snapshot_commit": snapshot,
        "devices": devices,
    }


# ---------------------------------------------------------------------------
# 副本回放与读取
# ---------------------------------------------------------------------------

def apply_commit(conn: sqlite3.Connection, commit: dict[str, Any]) -> int:
    """按原始改动回放一笔提交；参数与回放进度在同一个事务里落库。"""
    seq = int(commit["seq"])
    conn.execute("BEGIN IMMEDIATE")
    try:
        row = conn.execute(
            "SELECT last_seq FROM replay_progress WHERE id = 1"
        ).fetchone()
        last_seq = int(row["last_seq"])
        if seq <= last_seq:
            # 已回放（如轮询重试），幂等跳过
            conn.execute("ROLLBACK")
            return last_seq
        if seq != last_seq + 1:
            conn.execute("ROLLBACK")
            raise RuntimeError(
                f"回放顺序断裂：本地 last_seq={last_seq}，收到 seq={seq}"
            )
        for ordinal, change in enumerate(commit["changes"]):
            device_id = change["device_id"]
            params = change["params"]
            conn.execute(
                "INSERT INTO change_log(seq, device_id, params, seq_ord) "
                "VALUES (?, ?, ?, ?)",
                (seq, device_id, json.dumps(params, ensure_ascii=False), ordinal),
            )
            for name, value in params.items():
                conn.execute(
                    "INSERT INTO param_current(device_id, param_name, value, seq) "
                    "VALUES (?, ?, ?, ?) "
                    "ON CONFLICT(device_id, param_name) DO UPDATE SET "
                    "value=excluded.value, seq=excluded.seq",
                    (device_id, name, float(value), seq),
                )
        conn.execute(
            "INSERT INTO commit_log(seq, created_at, change_cnt) "
            "VALUES (?, ?, ?) "
            "ON CONFLICT(seq) DO NOTHING",
            (seq, commit.get("created_at"), len(commit["changes"])),
        )
        conn.execute(
            "UPDATE replay_progress SET last_seq = ?, "
            "updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now') WHERE id = 1",
            (seq,),
        )
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise
    return seq


def replica_last_seq(conn: sqlite3.Connection) -> int:
    row = conn.execute(
        "SELECT last_seq FROM replay_progress WHERE id = 1"
    ).fetchone()
    return int(row["last_seq"]) if row is not None else 0


def read_snapshot_replica(
    conn: sqlite3.Connection, device_ids: list[str], min_commit: int
) -> dict[str, Any]:
    """副本一致快照：水位（回放进度）与参数同一只读事务读取。"""
    conn.execute("BEGIN")
    try:
        snapshot = replica_last_seq(conn)
        if snapshot < min_commit:
            conn.execute("ROLLBACK")
            return {"ready": False, "source": "replica", "snapshot_commit": snapshot}
        placeholders = ",".join("?" for _ in device_ids)
        rows = conn.execute(
            f"SELECT device_id, param_name, value, seq "
            f"FROM param_current WHERE device_id IN ({placeholders})",
            device_ids,
        ).fetchall() if device_ids else []
        devices = _group_device_rows(rows)
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise
    return {
        "ready": True,
        "source": "replica",
        "snapshot_commit": snapshot,
        "devices": devices,
    }


def read_snapshot_replica_path(
    db_path: str, device_ids: list[str], min_commit: int
) -> dict[str, Any]:
    """便捷封装：自带连接的副本快照读取，便于丢进线程池。"""
    with session(db_path) as conn:
        return read_snapshot_replica(conn, device_ids, min_commit)


def read_snapshot_primary_path(
    db_path: str, device_ids: list[str], min_commit: int
) -> dict[str, Any]:
    """便捷封装：自带连接的主库快照读取，便于丢进线程池。"""
    with session(db_path) as conn:
        return read_snapshot_primary(conn, device_ids, min_commit)


def _group_device_rows(rows: list[sqlite3.Row]) -> dict[str, dict[str, Any]]:
    devices: dict[str, dict[str, Any]] = {}
    for row in rows:
        device = devices.setdefault(
            row["device_id"], {"device_id": row["device_id"], "params": {}}
        )
        device["params"][row["param_name"]] = {
            "value": row["value"],
            "commit": int(row["seq"]),
        }
    return devices
