"""接收资格回执与配额占用的回归测试。"""

import os
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

os.environ.setdefault("WORKBENCH_DB", str(Path(tempfile.mkdtemp()) / "workbench.sqlite3"))

from fastapi.testclient import TestClient

from app.main import app
from app.store import store


class QuotaCase(unittest.TestCase):
    """每个用例使用独立队列库和独立接收端名，互不影响。"""

    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.enterContext(temp)
        self.enterContext(
            patch.dict(os.environ, {"DISPATCH_DB": str(Path(temp.name) / "dispatch.sqlite3")})
        )
        self.worker = f"端-{uuid4().hex[:8]}"
        self._quota_ids = []
        self.client = TestClient(app)

    def tearDown(self):
        if self._quota_ids:
            with store.edit("quota"):
                rows = store.rows("quota")
                rows[:] = [row for row in rows if row.get("id") not in self._quota_ids]

    def configure_quota(self, daily: int, concurrent: int, worker: str | None = None):
        worker = worker or self.worker
        with store.edit("quota"):
            rows = store.rows("quota")
            entry = {
                "id": max((int(row.get("id", 0)) for row in rows), default=0) + 1,
                "status": "已确认",
                "pending": False,
                "abnormal": False,
                "端名称": worker,
                "每日限额": str(daily),
                "并发上限": str(concurrent),
                "已用量": "0",
                "重置周期": "每日",
            }
            rows.append(entry)
            self._quota_ids.append(entry["id"])
        return worker

    def configure_end(self, daily: int, concurrent: int) -> str:
        return self.configure_quota(daily, concurrent, worker=f"端-{uuid4().hex[:8]}")

    def dispatch(self, ref: str, endpoints: list[str] | None = None, **extra):
        payload = {"task_type": "故障报修", "task_ref": ref, "message": ref, **extra}
        if endpoints:
            payload["target_endpoints"] = endpoints
        resp = self.client.post("/api/business/dispatch", json=payload)
        self.assertEqual(resp.status_code, 200, resp.text)
        return resp.json()["task_id"]

    def eligibility(self, worker: str | None = None, day: str = "2026-12-07", **extra):
        resp = self.client.post(
            "/api/business/eligibility",
            json={"worker": worker or self.worker, "business_date": day, **extra},
        )
        self.assertEqual(resp.status_code, 200, resp.text)
        return resp.json()

    def claim(self, worker: str | None = None, day: str = "2026-12-07", **extra):
        body = {"worker": worker or self.worker, "business_date": day, **extra}
        return self.client.post("/api/business/claim", json=body)

    def ack(self, token: str):
        return self.client.post("/api/business/ack", json={"token": token})


class EligibilityTests(QuotaCase):
    def test_receipt_reports_both_limits(self):
        self.configure_quota(daily=5, concurrent=2)
        payload = self.eligibility()
        self.assertTrue(payload["eligible"])
        self.assertEqual(payload["daily_limit"], 5)
        self.assertEqual(payload["concurrent_limit"], 2)
        self.assertIn("receipt", payload)
        self.assertEqual(payload["business_date"], "2026-12-07")

    def test_daily_limit_blocks_with_actual_limit(self):
        self.configure_quota(daily=1, concurrent=10)
        self.dispatch("A")
        first = self.claim().json()
        self.assertEqual(first["task_id"].startswith("TASK-"), True)
        balance = self.eligibility()
        self.assertFalse(balance["eligible"])
        self.assertEqual(balance["limit_type"], "daily")
        self.assertEqual(balance["actual_limit"], 1)
        self.assertIn("每日限额", balance["reason"])
        blocked = self.claim()
        self.assertEqual(blocked.status_code, 409)
        detail = blocked.json()["detail"]
        self.assertEqual(detail["limit_type"], "daily")
        self.assertEqual(detail["actual_limit"], 1)

    def test_concurrent_limit_blocks_and_points_at_concurrency(self):
        self.configure_quota(daily=99, concurrent=1)
        self.dispatch("A")
        self.dispatch("B")
        self.claim(preferred_task="A")
        blocked = self.claim(preferred_task="B")
        self.assertEqual(blocked.status_code, 409)
        detail = blocked.json()["detail"]
        self.assertEqual(detail["limit_type"], "concurrent")
        self.assertEqual(detail["actual_limit"], 1)
        self.assertIn("并发", detail["reason"])


class ClaimLifecycleTests(QuotaCase):
    def test_ack_frees_concurrent_slot(self):
        self.configure_quota(daily=99, concurrent=1)
        self.dispatch("A")
        self.dispatch("B")
        first = self.claim(preferred_task="A").json()
        blocked = self.claim(preferred_task="B")
        self.assertEqual(blocked.status_code, 409)
        self.ack(first["token"])
        retry = self.claim(preferred_task="B")
        self.assertEqual(retry.status_code, 200)
        self.assertEqual(retry.json()["concurrent_used"], 1)

    def test_duplicate_ack_does_not_release_other_slots(self):
        self.configure_quota(daily=99, concurrent=2)
        first = self.claim(preferred_task=self.dispatch("A")).json()
        second = self.claim(preferred_task=self.dispatch("B")).json()
        self.ack(first["token"])
        replay = self.ack(first["token"])
        self.assertEqual(replay.status_code, 200)
        self.assertTrue(replay.json().get("replayed"))
        # 第二次任务仍在执行中，重复回执没有把它释放掉。
        tasks = self.client.get("/api/business/tasks").json()
        statuses = {row["task_ref"]: row["status"] for row in tasks}
        self.assertEqual(statuses["B"], "claimed")
        self.assertEqual(statuses["A"], "completed")

    def test_same_task_reclaim_does_not_double_count_daily(self):
        self.configure_quota(daily=3, concurrent=9)
        task = self.dispatch("A")
        first = self.claim(preferred_task=task).json()
        self.assertEqual(first["daily_used"], 0)
        # 让租约过期后重领同一笔任务；不应再记一次日额度。
        import sqlite3

        with sqlite3.connect(os.environ["DISPATCH_DB"]) as conn:
            conn.execute(
                "UPDATE tasks SET lease_until=? WHERE task_id=?", (time.time() - 5, task)
            )
        again = self.claim(preferred_task=task).json()
        self.assertEqual(again["daily_used"], first["daily_used"])
        self.assertEqual(again["task_id"], task)
        other = self.dispatch("B")
        later = self.claim(preferred_task=other).json()
        self.assertEqual(later["daily_used"], 1)
        third = self.dispatch("C")
        final = self.claim(preferred_task=third)
        self.assertEqual(final.json()["daily_used"], 2)
        overflow = self.claim(preferred_task=self.dispatch("D"))
        self.assertEqual(overflow.status_code, 409)
        self.assertEqual(overflow.json()["detail"]["limit_type"], "daily")

    def test_endpoints_have_independent_concurrency(self):
        first_end = self.configure_end(99, 1)
        second_end = self.configure_end(99, 1)
        task_x = self.dispatch("X", endpoints=[first_end, second_end])
        task_y = self.dispatch("Y", endpoints=[first_end, second_end])
        self.claim(first_end, preferred_task=task_x)
        blocked = self.claim(first_end, preferred_task=task_y)
        self.assertEqual(blocked.status_code, 409)
        allowed = self.claim(second_end, preferred_task=task_y)
        self.assertEqual(allowed.status_code, 200)
        self.assertEqual(allowed.json()["task_id"], task_y)

    def test_short_wait_acquires_released_task(self):
        end = self.configure_quota(daily=99, concurrent=1)
        old = self.dispatch("OLD", endpoints=[end])
        x = self.dispatch("X", endpoints=[end])
        holder = self.claim(end, preferred_task=old).json()
        result = {}

        def release():
            time.sleep(0.2)
            self.ack(holder["token"])

        thread = threading.Thread(target=release)
        thread.start()
        result = self.claim(end, preferred_task=x, wait_rounds=4)
        thread.join()
        self.assertEqual(result.status_code, 200)
        self.assertEqual(result.json()["task_id"], x)

    def test_race_yields_x_to_one_end_and_fallback_to_other(self):
        first_end = self.configure_end(99, 1)
        second_end = self.configure_end(99, 9)
        old = self.dispatch("OLD", endpoints=[first_end, second_end])
        x = self.dispatch("X", endpoints=[first_end, second_end])
        spare = self.dispatch("SPARE", endpoints=[first_end, second_end])
        holder = self.claim(first_end, preferred_task=old).json()
        outcomes = {}

        def claim(end, label):
            outcomes[label] = self.claim(end, preferred_task=x, wait_rounds=4)

        def release():
            time.sleep(0.2)
            self.ack(holder["token"])

        threads = [
            threading.Thread(target=claim, args=(first_end, "甲")),
            threading.Thread(target=claim, args=(second_end, "乙")),
            threading.Thread(target=release),
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        got_x = [
            label for label, response in outcomes.items()
            if response.status_code == 200 and response.json()["task_id"] == x
        ]
        self.assertEqual(len(got_x), 1, outcomes)

    def test_preferred_task_taken_falls_back_to_own_eligible_task(self):
        end = self.configure_end(99, 9)
        other = self.configure_end(99, 9)
        preferred = self.dispatch("B", endpoints=[end, other])
        own = self.dispatch("A", endpoints=[end])
        stolen = self.claim(other, preferred_task=preferred)
        self.assertEqual(stolen.status_code, 200)
        result = self.claim(end, preferred_task=preferred, receipt=self.eligibility(end)["receipt"])
        self.assertEqual(result.status_code, 200)
        self.assertEqual(result.json()["task_id"], own)
        self.assertEqual(result.json()["worker"], end)
        self.assertEqual(result.json()["daily_used"], 0)

    def test_receipt_from_other_end_rejected(self):
        first_end = self.configure_end(9, 9)
        second_end = self.configure_end(9, 9)
        receipt = self.eligibility(second_end)["receipt"]
        self.dispatch("A")
        result = self.claim(first_end, receipt=receipt)
        self.assertEqual(result.status_code, 409)
        self.assertIn("不属于", result.json()["detail"])

    def test_unknown_end_has_no_configured_limit(self):
        payload = self.eligibility()
        self.assertTrue(payload["eligible"])
        self.assertIsNone(payload["daily_limit"])
        self.assertFalse(payload["configured"])


class HandoffQueueTests(QuotaCase):
    def test_queue_requires_eligibility_before_claim(self):
        from app.dispatch_feature import Delivery, Lease, claim, enqueue

        enqueue(Delivery(reference="X", message="X", target_endpoints=[self.worker]))
        token = self.eligibility()["receipt"]
        result = claim(Lease(worker=self.worker, receipt=token, reference="X"))
        self.assertEqual(result["reference"], "X")
        self.assertEqual(result["receipt"], token)

    def test_queue_race_gives_each_end_one_delivery(self):
        from app.dispatch_feature import Delivery, Eligibility, Lease, claim, enqueue, eligibility

        end_a = self.configure_end(99, 9)
        end_b = self.configure_end(99, 9)
        enqueue(Delivery(reference="X", message="X", target_endpoints=[end_a, end_b]))
        enqueue(Delivery(reference="W", message="W", target_endpoints=[end_a, end_b]))
        receipt_a = eligibility(Eligibility(worker=end_a))["receipt"]
        receipt_b = eligibility(Eligibility(worker=end_b))["receipt"]
        outcomes = {}

        def take(name, receipt):
            outcomes[name] = claim(Lease(worker=name, receipt=receipt, reference="X"))

        threads = [
            threading.Thread(target=take, args=(end_a, receipt_a)),
            threading.Thread(target=take, args=(end_b, receipt_b)),
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertNotEqual(outcomes[end_a]["reference"], outcomes[end_b]["reference"])
        self.assertEqual({outcomes[end_a]["reference"], outcomes[end_b]["reference"]}, {"X", "W"})

    def test_queue_replay_ack_keeps_other_delivery_leased(self):
        from app.dispatch_feature import (
            Delivery,
            Lease,
            Receipt,
            acknowledge,
            claim,
            enqueue,
        )

        enqueue(Delivery(reference="A", message="A", target_endpoints=[self.worker]))
        enqueue(Delivery(reference="B", message="B", target_endpoints=[self.worker]))
        receipt = self.eligibility()["receipt"]
        first = claim(Lease(worker=self.worker, receipt=receipt, reference="A"))
        second = claim(Lease(worker=self.worker, reference="B"))
        acknowledge(first["id"], Receipt(token=first["token"]))
        replay = acknowledge(first["id"], Receipt(token=first["token"]))
        self.assertTrue(replay["replayed"])
        from app.dispatch_feature import jobs

        states = {row["reference"]: row["state"] for row in jobs()}
        self.assertEqual(states["A"], "已完成")
        self.assertEqual(states["B"], "执行中")
