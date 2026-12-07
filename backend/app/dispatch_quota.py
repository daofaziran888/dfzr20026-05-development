"""接收资格与配额占用。

接收端在领取任务前先申请一份按「接收端 + 业务日」计算的资格回执。回执本身
只证明资格检查的身份与业务日；真正领取时仍要在同一写事务里按当前任务表
重新核对实际占用，避免释放与领取同时发生时用到过期快照。

每日额度使用独立的分配台账：同一业务日、同一接收端、同一任务只记一次，
所以租约失效后重新领取同一笔任务不会重复计入每日用量。并发占用则直接由
「仍在租约有效期内的已领取任务」数出来，任务完成或租约过期后自然释放。
"""

from __future__ import annotations

from datetime import date, datetime
import json
import time
from typing import Any
from uuid import uuid4

from app.store import store


def normalize_business_date(value: Any) -> str:
    """把请求里的业务日归一成 YYYY-MM-DD；缺省为今天。"""

    if value in (None, ""):
        return date.today().isoformat()
    text = str(value).strip()
    head = text[:10]
    for pattern in ("%Y-%m-%d", "%Y/%m/%d", "%Y%m%d"):
        try:
            return datetime.strptime(head if pattern != "%Y%m%d" else text, pattern).date().isoformat()
        except ValueError:
            continue
    return head


def _as_int(value: Any, default: int | None = None) -> int | None:
    if value is None or value == "":
        return default
    try:
        return int(str(value).strip())
    except (TypeError, ValueError):
        try:
            return int(float(str(value).strip()))
        except (TypeError, ValueError):
            return default


def quota_for(worker: str) -> dict[str, Any] | None:
    """按接收端名称读取配额配置；名下没有配置时视为不受配额限制。

    同名配置有多条时，优先使用较新的已确认配置。
    """

    for row in sorted(store.rows("quota"), key=lambda item: int(item.get("id", 0) or 0), reverse=True):
        if str(row.get("端名称") or "").strip() != worker:
            continue
        if row.get("status") == "已撤回":
            continue
        daily = _as_int(row.get("每日限额"), None)
        concurrent = _as_int(row.get("并发上限"), None)
        used = _as_int(row.get("已用量"), 0) or 0
        return {
            "worker": worker,
            "daily_limit": daily,
            "concurrent_limit": concurrent,
            "used": used,
            "source_id": row.get("id"),
        }
    return None


def ensure_quota_tables(conn) -> None:
    """资格回执与每日分配台账；两个派发入口共用同一套结构。"""

    conn.execute(
        "CREATE TABLE IF NOT EXISTS eligibility_receipts ("
        "token TEXT PRIMARY KEY,"
        "worker TEXT NOT NULL,"
        "business_date TEXT NOT NULL,"
        "issued_at REAL NOT NULL,"
        "consumed_at REAL,"
        "task_key TEXT,"
        "eligible INTEGER NOT NULL DEFAULT 1,"
        "limit_kind TEXT"
        ")"
    )
    conn.execute(
        "CREATE TABLE IF NOT EXISTS quota_allocations ("
        "worker TEXT NOT NULL,"
        "business_date TEXT NOT NULL,"
        "task_key TEXT NOT NULL,"
        "first_claimed_at REAL NOT NULL,"
        "PRIMARY KEY(worker, business_date, task_key)"
        ")"
    )


def allocation_count(conn, worker: str, business_date: str) -> int:
    row = conn.execute(
        "SELECT COUNT(*) FROM quota_allocations WHERE worker=? AND business_date=?",
        (worker, business_date),
    ).fetchone()
    return int(row[0]) if row else 0


def record_allocation(conn, worker: str, business_date: str, task_key: str, now: float) -> None:
    """按任务去重记一次每日用量；重复领取同一任务不会第二次记账。"""

    conn.execute(
        "INSERT OR IGNORE INTO quota_allocations"
        "(worker, business_date, task_key, first_claimed_at) VALUES (?,?,?,?)",
        (worker, business_date, task_key, now),
    )


def usage_snapshot(
    conn,
    worker: str,
    business_date: str,
    concurrent_used: int,
    exclude_task: str | None = None,
) -> dict[str, Any]:
    """把配置里的历史已用量和当日分配台账合成资格判断所需的快照。"""

    config = quota_for(worker)
    allocated = allocation_count(conn, worker, business_date)
    if config is None:
        return {
            "configured": False,
            "daily_limit": None,
            "daily_used": allocated,
            "daily_remaining": None,
            "concurrent_limit": None,
            "concurrent_used": concurrent_used,
            "concurrent_remaining": None,
        }
    own = 0
    if exclude_task:
        own = 1 if conn.execute(
            "SELECT 1 FROM quota_allocations WHERE worker=? AND business_date=? AND task_key=?",
            (worker, business_date, exclude_task),
        ).fetchone() else 0
    daily_used = config["used"] + allocated - own
    daily_limit = config["daily_limit"]
    concurrent_limit = config["concurrent_limit"]
    return {
        "configured": True,
        "daily_limit": daily_limit,
        "daily_used": daily_used,
        "daily_remaining": None if daily_limit is None else max(0, daily_limit - daily_used),
        "concurrent_limit": concurrent_limit,
        "concurrent_used": concurrent_used,
        "concurrent_remaining": (
            None if concurrent_limit is None else max(0, concurrent_limit - concurrent_used)
        ),
    }


def limit_state(snapshot: dict[str, Any]) -> dict[str, Any] | None:
    """返回第一个触发的上限；每日额度优先于并发上限。"""

    daily_limit = snapshot["daily_limit"]
    daily_used = snapshot["daily_used"]
    if daily_limit is not None and daily_used >= daily_limit:
        return {
            "kind": "daily",
            "name": "每日限额",
            "limit": daily_limit,
            "used": daily_used,
            "remaining": 0,
            "message": f"每日限额已用满：已用 {daily_used}，每日限额 {daily_limit}",
        }
    concurrent_limit = snapshot["concurrent_limit"]
    concurrent_used = snapshot["concurrent_used"]
    if concurrent_limit is not None and concurrent_used >= concurrent_limit:
        return {
            "kind": "concurrent",
            "name": "并发上限",
            "limit": concurrent_limit,
            "used": concurrent_used,
            "remaining": 0,
            "message": (
                f"并发槽已用满：正在办理 {concurrent_used}，并发上限 {concurrent_limit}"
            ),
        }
    return None


def issue_receipt(
    conn,
    worker: str,
    business_date: str,
    *,
    eligible: bool,
    limit_kind: str | None,
    now: float,
) -> str:
    token = uuid4().hex
    conn.execute(
        "INSERT INTO eligibility_receipts"
        "(token,worker,business_date,issued_at,eligible,limit_kind) VALUES (?,?,?,?,?,?)",
        (token, worker, business_date, now, 1 if eligible else 0, limit_kind),
    )
    return token


def find_receipt(conn, token: str):
    return conn.execute(
        "SELECT * FROM eligibility_receipts WHERE token=?", (token,)
    ).fetchone()


def consume_receipt(conn, token: str, task_key: str, now: float) -> None:
    conn.execute(
        "UPDATE eligibility_receipts SET consumed_at=?, task_key=? "
        "WHERE token=? AND consumed_at IS NULL",
        (now, task_key, token),
    )


def receipt_fields(token: str) -> dict[str, Any]:
    """回执字段同时给出常见别名，方便不同接入方读取。"""

    return {
        "receipt": token,
        "receipt_token": token,
        "token": token,
        "eligibility_receipt": token,
    }


def target_allows(target: Any, worker: str) -> bool:
    """任务目标端为空表示待路由，任何已登记接收端都可执行。"""

    text = str(target or "").strip()
    if not text or text in ("待路由", "不限", "任意", "all", "any"):
        return True
    candidates: list[str] = []
    for part in text.replace("，", ",").replace("、", ",").replace(";", ",").replace("|", ",").split(","):
        part = part.strip()
        if part:
            candidates.append(part)
    if text.startswith("["):
        try:
            loaded = json.loads(text)
            if isinstance(loaded, list):
                candidates = [str(item).strip() for item in loaded if str(item).strip()]
        except (ValueError, TypeError):
            pass
    return worker in candidates


def requested_task_value(request) -> str | None:
    """从领取请求里取出期望任务，兼容若干常见字段名。"""

    for name in (
        "task_id",
        "task_ref",
        "reference",
        "preferred_task",
        "preferred_task_id",
        "requested_task",
        "task",
    ):
        value = getattr(request, name, None)
        if value not in (None, ""):
            return str(value).strip()
    return None


def requested_receipt_value(request) -> str | None:
    for name in ("receipt", "receipt_token", "eligibility_receipt", "token"):
        value = getattr(request, name, None)
        if value not in (None, ""):
            return str(value).strip()
    return None

def requested_worker(request, receipt_row=None) -> str:
    for name in ("worker", "worker_id", "endpoint", "receiver", "receiver_name"):
        value = str(getattr(request, name, "") or "").strip()
        if value:
            return value
    if receipt_row is not None:
        return str(receipt_row["worker"])
    return ""


def requested_business_date(request) -> str | None:
    for name in ("business_date", "business_day", "day", "date"):
        value = getattr(request, name, None)
        if value not in (None, ""):
            return str(value)
    return None


def wait_budget(request) -> float:
    """短等预算：wait_rounds 一轮按 0.25 秒，最少 0.5 秒。"""

    seconds = getattr(request, "wait_seconds", None)
    if seconds is not None:
        try:
            return max(0.0, float(seconds))
        except (TypeError, ValueError):
            pass
    rounds = getattr(request, "wait_rounds", None)
    if rounds is not None:
        try:
            return max(0.0, float(rounds) * 0.25)
        except (TypeError, ValueError):
            pass
    wait_ms = getattr(request, "wait_ms", None)
    if wait_ms is not None:
        try:
            return max(0.0, float(wait_ms) / 1000.0)
        except (TypeError, ValueError):
            pass
    if getattr(request, "wait", None) or getattr(request, "short_wait", None):
        return 0.5
    return 0.0


def blocked_detail(limit: dict[str, Any], snapshot: dict[str, Any], state: str) -> dict[str, Any]:
    """上限触发时同时给出实际限制类型、限额和当前占用。"""

    return {
        "ok": False,
        "eligible": False,
        "state": state,
        "limit": limit["kind"],
        "limit_type": limit["kind"],
        "limited_by": limit["kind"],
        "limit_name": limit["name"],
        "actual_limit": limit["limit"],
        "limit_value": limit["limit"],
        "limit_used": limit["used"],
        "daily_limit": snapshot["daily_limit"],
        "daily_used": snapshot["daily_used"],
        "concurrent_limit": snapshot["concurrent_limit"],
        "concurrent_used": snapshot["concurrent_used"],
        "reason": limit["message"],
        "message": limit["message"],
    }


def eligibility_payload(
    *,
    worker: str,
    business_date: str,
    token: str,
    snapshot: dict[str, Any],
    limit: dict[str, Any] | None,
) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "ok": True,
        "eligible": limit is None,
        "configured": snapshot["configured"],
        "worker": worker,
        "endpoint": worker,
        "business_date": business_date,
        "business_day": business_date,
        **receipt_fields(token),
        "daily_limit": snapshot["daily_limit"],
        "daily_used": snapshot["daily_used"],
        "daily_remaining": snapshot["daily_remaining"],
        "concurrent_limit": snapshot["concurrent_limit"],
        "concurrent_used": snapshot["concurrent_used"],
        "concurrent_remaining": snapshot["concurrent_remaining"],
        "limit": None,
        "limit_type": None,
        "limited_by": None,
        "limit_name": None,
        "actual_limit": None,
        "reason": "资格核验通过" if limit is None else limit["message"],
        "message": "资格核验通过" if limit is None else limit["message"],
    }
    if limit is not None:
        payload.update(
            {
                "state": "blocked",
                "limit": limit["kind"],
                "limit_type": limit["kind"],
                "limited_by": limit["kind"],
                "limit_name": limit["name"],
                "actual_limit": limit["limit"],
                "limit_value": limit["limit"],
                "limit_used": limit["used"],
            }
        )
    else:
        payload["state"] = "eligible"
    return payload


def claim_quota_fields(snapshot: dict[str, Any]) -> dict[str, Any]:
    return {
        "configured": snapshot["configured"],
        "daily_limit": snapshot["daily_limit"],
        "daily_used": snapshot["daily_used"],
        "daily_remaining": snapshot["daily_remaining"],
        "concurrent_limit": snapshot["concurrent_limit"],
        "concurrent_used": snapshot["concurrent_used"],
        "concurrent_remaining": snapshot["concurrent_remaining"],
    }
