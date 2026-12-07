"""Cutover scenarios: migration, crash replay, dual-entry receipts and rollback."""

import os
from pathlib import Path
import tempfile
import time
import unittest
from unittest.mock import patch

from app import dispatch_store
from fastapi import HTTPException


def migrate(batch=None, references=None):
    return dispatch_store.migrate_deliveries(
        batch or dispatch_store.DEFAULT_BATCH, references
    )


class CutoverTests(unittest.TestCase):
    def setUp(self):
        temp = self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(
            patch.dict(os.environ, {"DISPATCH_DB": str(Path(temp) / "deliveries.db")})
        )

    def tasks_for(self, reference):
        return dispatch_store.list_tasks(reference=reference, limit=100)

    def legacy(self, reference):
        return dispatch_store.get_delivery(reference)

    # -- 首批三种记录 -----------------------------------------------------

    def test_first_batch_keeps_completed_unclaimed_and_leased(self):
        with dispatch_store.transaction() as conn:
            conn.execute(
                "INSERT INTO deliveries(reference,message,done,worker,created_at)"
                " VALUES ('DONE-1','已完成',1,'甲',?)",
                (time.time() - 100,),
            )
            conn.execute(
                "INSERT INTO deliveries(reference,message,created_at)"
                " VALUES ('OPEN-1','未领取',?)",
                (time.time() - 100,),
            )
            conn.execute(
                "INSERT INTO deliveries(reference,message,worker,token,expires,"
                "created_at) VALUES ('HELD-1','被甲领取','甲','held-token',?,?)",
                (time.time() + 3600, time.time() - 100),
            )

        result = migrate()
        links = {item["reference"]: item for item in result["links"]}

        self.assertEqual(set(links), {"DONE-1", "OPEN-1", "HELD-1"})
        self.assertEqual(links["DONE-1"]["status"], "completed")
        self.assertEqual(links["DONE-1"]["original"]["done"], True)
        self.assertIsNone(links["DONE-1"]["original_completed_at"])  # no invention
        self.assertEqual(links["OPEN-1"]["status"], "pending")
        self.assertEqual(links["HELD-1"]["status"], "claimed")
        self.assertEqual(links["HELD-1"]["original"]["worker"], "甲")
        self.assertEqual(links["HELD-1"]["original"]["token"], "held-token")
        self.assertEqual(result["completed"], ["DONE-1"])
        self.assertEqual(sorted(result["reclaimable"]), ["OPEN-1"])  # HELD still live

        # 旧引用找回实际业务任务以及当时的领取端。
        detail = dispatch_store.find_link("HELD-1")
        self.assertIsNotNone(detail["task"])
        self.assertEqual(detail["task_id"], links["HELD-1"]["task_id"])
        self.assertEqual(detail["original"]["worker"], "甲")
        self.assertEqual(detail["task"]["legacy_worker"], "甲")
        self.assertEqual(detail["task"]["message"], "被甲领取")
        self.assertFalse(links["DONE-1"]["reclaimable"])

    # -- 新任务编号已写入但未返回时重启 -----------------------------------

    def test_crash_after_task_insert_replays_to_single_task(self):
        dispatch_store.enqueue_delivery("CRASH-1", "崩溃重放")
        first = dispatch_store.migrate_deliveries("batch-a")
        # Simulate the process dying after the task+link committed but before
        # the legacy row was stamped as migrated.
        with dispatch_store.transaction() as conn:
            conn.execute(
                "UPDATE deliveries SET migrated_task=NULL,migrated_batch=NULL "
                "WHERE reference='CRASH-1'"
            )
        original_task = next(
            item for item in first["links"] if item["reference"] == "CRASH-1"
        )["task_id"]

        replay = dispatch_store.migrate_deliveries(
            dispatch_store.DEFAULT_BATCH, ["CRASH-1"]
        )
        refs = {item["reference"]: item for item in replay["links"]}
        self.assertEqual(refs["CRASH-1"]["task_id"], original_task)
        self.assertEqual(len(self.tasks_for("CRASH-1")), 1)
        self.assertEqual(replay["replayed"][0]["task_id"], original_task)
        self.assertTrue(self.legacy("CRASH-1")["migrated"])

    def test_restart_while_new_task_id_written_but_not_returned(self):
        """A restart after the insert committed adopts the task; a claim works only once."""
        dispatch_store.enqueue_delivery("HALF-1", "半次迁移")
        with dispatch_store.transaction() as conn:
            row = conn.execute(
                "SELECT * FROM deliveries WHERE reference='HALF-1'"
            ).fetchone()
            dispatch_store._create_task_from_delivery(
                conn, row, dispatch_store.LIVE_BATCH, time.time()
            )
        # The response with the new task id was lost; both queues still agree.
        self.assertTrue(self.legacy("HALF-1")["migrated"])
        first = dispatch_store.claim_task("乙")
        self.assertEqual(first["task_id"], self.legacy("HALF-1")["task_id"])
        # The old entry cannot hand out the same job again.
        with self.assertRaises(HTTPException) as error:
            dispatch_store.claim_delivery("甲")
        self.assertEqual(error.exception.status_code, 409)
        # Re-running the migration batch adopts the existing task.
        replay = dispatch_store.migrate_deliveries(
            dispatch_store.DEFAULT_BATCH, ["HALF-1"]
        )
        self.assertEqual(len(self.tasks_for("HALF-1")), 1)
        self.assertEqual(replay["replayed"][0]["task_id"], first["task_id"])

    def test_crash_before_commit_leaves_nothing_and_replay_migrates(self):
        dispatch_store.enqueue_delivery("LOST-1", "未提交")
        with self.assertRaises(RuntimeError):
            with dispatch_store.transaction() as conn:
                row = conn.execute(
                    "SELECT * FROM deliveries WHERE reference='LOST-1'"
                ).fetchone()
                dispatch_store._create_task_from_delivery(
                    conn, row, "batch-x", time.time()
                )
                raise RuntimeError("power loss")
        self.assertEqual(self.tasks_for("LOST-1"), [])
        self.assertIsNone(dispatch_store.find_link("LOST-1"))  # nothing visible

        result = dispatch_store.migrate_deliveries("batch-x", ["LOST-1"])
        self.assertEqual(
            result["migrated"][0]["task_id"],
            self.tasks_for("LOST-1")[0]["task_id"],
        )

    # -- 甲的旧完成回执与乙的新领取相遇 -----------------------------------

    def test_old_receipt_landed_then_new_claim_does_not_redo(self):
        dispatch_store.enqueue_delivery("RACE-1", "旧回执已落库")
        migrate()
        lease = dispatch_store.claim_delivery("甲")
        self.assertEqual(self.legacy("RACE-1")["id"], lease["id"])
        # 甲的旧回执先落库。
        dispatch_store.acknowledge_delivery(lease["id"], lease["token"])

        with self.assertRaises(HTTPException) as error:
            dispatch_store.claim_task("乙")
        self.assertEqual(error.exception.status_code, 409)
        tasks = self.tasks_for("RACE-1")
        self.assertEqual(len(tasks), 1)
        self.assertEqual(tasks[0]["status"], "completed")
        self.assertEqual(tasks[0]["completed_by"], "甲")
        self.assertEqual(tasks[0]["worker"], "甲")  # 留在原办理链
        self.assertFalse(tasks[0]["reclaimable"])
        legacy = self.legacy("RACE-1")
        self.assertEqual(legacy["state"], "已完成")
        self.assertEqual(legacy["worker"], "甲")
        # 重复旧回执返回原完成记录，不再办理。
        again = dispatch_store.acknowledge_delivery(lease["id"], lease["token"])
        self.assertTrue(again.get("replayed"))
        self.assertEqual(again["completed_at"], tasks[0]["completed_at"])

    def test_old_receipt_not_landed_yet_then_new_claim_takes_over_once(self):
        dispatch_store.enqueue_delivery("RACE-2", "乙先领")
        migrate()
        # 甲曾持有旧租约但未回执。
        with dispatch_store.transaction() as conn:
            conn.execute(
                "UPDATE deliveries SET worker='甲',token='old-token',expires=0 "
                "WHERE reference='RACE-2'"
            )
        lease_b = dispatch_store.claim_task("乙")
        tasks = self.tasks_for("RACE-2")
        self.assertEqual(len(tasks), 1)
        self.assertEqual(tasks[0]["status"], "claimed")
        self.assertEqual(tasks[0]["worker"], "乙")

        # 甲的过期回执不能完成乙的租约。
        with self.assertRaises(HTTPException) as error:
            dispatch_store.acknowledge_delivery(
                self.legacy("RACE-2")["id"], "old-token"
            )
        self.assertEqual(error.exception.status_code, 409)

        # 乙续约手上凭证，然后只办理一次。
        renewed = dispatch_store.renew_task_lease(lease_b["token"], 30)
        self.assertEqual(renewed["token"], lease_b["token"])
        dispatch_store.acknowledge_delivery(
            self.legacy("RACE-2")["id"], lease_b["token"]
        )
        final = self.tasks_for("RACE-2")[0]
        self.assertEqual(final["status"], "completed")
        self.assertEqual(final["completed_by"], "乙")
        self.assertEqual(len(self.tasks_for("RACE-2")), 1)

    def test_old_lease_confirmed_by_old_client_and_new_client_renews(self):
        dispatch_store.enqueue_delivery("BOTH-1", "双端")
        migrate()
        lease = dispatch_store.claim_delivery("甲")
        # 新端续约；原凭证继续有效，现场无需丢弃合法租约。
        renewed = dispatch_store.renew_task_lease(lease["token"], 30)
        self.assertEqual(renewed["token"], lease["token"])
        # 旧端用原凭证确认。
        ack = dispatch_store.acknowledge_delivery(lease["id"], lease["token"])
        self.assertEqual(ack["completed_by"], "甲")
        # 两端重复回执都得到同一完成时刻，且不新增办理记录。
        replayed_legacy = dispatch_store.acknowledge_delivery(
            lease["id"], lease["token"]
        )
        replayed_new = dispatch_store.acknowledge_task(lease["token"])
        self.assertEqual(replayed_legacy["completed_at"], ack["completed_at"])
        self.assertEqual(replayed_new["completed_at"], ack["completed_at"])
        self.assertTrue(replayed_legacy.get("replayed"))
        self.assertTrue(replayed_new.get("replayed"))
        self.assertEqual(len(self.tasks_for("BOTH-1")), 1)

    # -- 回退旧入口并重送同一批次 ----------------------------------------

    def test_rollback_keeps_references_claimants_and_completion_time(self):
        with dispatch_store.transaction() as conn:
            conn.execute(
                "INSERT INTO deliveries(reference,message,created_at)"
                " VALUES ('RB-1','回退',?)",
                (time.time() - 200,),
            )
            conn.execute(
                "INSERT INTO deliveries(reference,message,created_at)"
                " VALUES ('RB-2','回退二',?)",
                (time.time() - 100,),
            )

        first = migrate()
        rb1 = next(i for i in first["links"] if i["reference"] == "RB-1")
        rb2 = next(i for i in first["links"] if i["reference"] == "RB-2")

        # RB-1 在新队列完成。
        lease = dispatch_store.claim_task("乙")
        while dispatch_store.find_task(lease["task_id"])["reference"] != "RB-1":
            lease = dispatch_store.claim_task("乙")
        ack = dispatch_store.acknowledge_task(lease["token"], "完成", "业务端")
        completed_at = ack["completed_at"]

        result = dispatch_store.rollback(dispatch_store.DEFAULT_BATCH)
        self.assertEqual(result["mode"], "legacy")
        self.assertTrue(result["history_retained"])
        links = {item["reference"]: item for item in dispatch_store.list_links()}
        self.assertEqual(links["RB-1"]["task_id"], rb1["task_id"])        # 原引用
        self.assertEqual(links["RB-1"]["completed_by"], "乙")              # 实际完成端
        self.assertEqual(links["RB-1"]["completed_at"], completed_at)       # 完成时刻
        self.assertEqual(links["RB-1"]["original"]["worker"],
                         rb1["original"]["worker"])
        self.assertIn("RB-2", result["reclaimable"])                       # 可重领范围
        self.assertNotIn("RB-1", result["reclaimable"])

        # 重送同一迁移批次：原引用、完成记录均不变，不产生新任务。
        replay = migrate()
        refs = {item["reference"]: item for item in replay["links"]}
        self.assertEqual(refs["RB-1"]["task_id"], rb1["task_id"])
        self.assertEqual(refs["RB-1"]["completed_at"], completed_at)
        self.assertEqual(refs["RB-2"]["task_id"], rb2["task_id"])
        self.assertEqual(len(self.tasks_for("RB-1")), 1)

        # 已完成的 RB-1 不能被重新领取，只能办理 RB-2。
        claim = dispatch_store.claim_delivery("旧端")
        self.assertEqual(claim["id"], self.legacy("RB-2")["id"])
        dispatch_store.acknowledge_delivery(claim["id"], claim["token"])
        self.assertEqual(self.tasks_for("RB-2")[0]["status"], "completed")
        self.assertEqual(len(self.tasks_for("RB-2")), 1)
        with self.assertRaises(HTTPException):
            dispatch_store.claim_delivery("旧端")

    def test_same_message_distinct_references_are_independent(self):
        dispatch_store.enqueue_delivery("REF-A", "同样的消息")
        dispatch_store.enqueue_delivery("REF-B", "同样的消息")
        migrate()
        first = dispatch_store.claim_task("端一")
        second = dispatch_store.claim_task("端二")
        self.assertNotEqual(first["task_id"], second["task_id"])

        # 分别查询：两个引用指向各自任务。
        task_a = dispatch_store.find_task("REF-A")
        task_b = dispatch_store.find_task("REF-B")
        self.assertEqual(task_a["task_id"], first["task_id"])
        self.assertEqual(task_b["task_id"], second["task_id"])

        # 分别续办：只续持租约的第二条；第一条照常回执。
        dispatch_store.renew_task_lease(second["token"], 30)
        dispatch_store.acknowledge_task(first["token"], "完成", "第一")
        self.assertEqual(self.tasks_for("REF-A")[0]["status"], "completed")
        self.assertEqual(self.tasks_for("REF-B")[0]["status"], "claimed")
        self.assertEqual(len(self.tasks_for("REF-A")), 1)
        self.assertEqual(len(self.tasks_for("REF-B")), 1)
        # Only the un-renewed claim expired; the renewed one keeps its path.
        dispatch_store.auto_release_expired()
        self.assertEqual(self.tasks_for("REF-B")[0]["status"], "claimed")
        self.assertEqual(self.tasks_for("REF-B")[0]["worker"], "端二")

    def test_new_only_completed_task_survives_rollback(self):
        created = dispatch_store.create_task("故障报修", "NEW-ONLY", "新端独有", 1)
        token = dispatch_store.claim_task("新端")["token"]
        ack = dispatch_store.acknowledge_task(token, "完成", "新端独有完成")
        self.assertEqual(ack["status"], "completed")

        result = dispatch_store.rollback(dispatch_store.DEFAULT_BATCH)
        self.assertIn(ack["task_id"], result["tasks_exclusive_completed"])
        listed = {item["reference"]: item for item in dispatch_store.list_deliveries()}
        self.assertIn("NEW-ONLY", listed)
        # 回退后的旧列表仍反映其已完成状态，不给出可重领的假象。
        self.assertEqual(listed["NEW-ONLY"]["state"], "已完成")
        self.assertEqual(listed["NEW-ONLY"]["task_id"], created["task_id"])
        # 任务本身及完成端仍在历史里可查。
        detail = dispatch_store.find_task(ack["task_id"])
        self.assertEqual(detail["status"], "completed")
        self.assertEqual(detail["completed_by"], "新端")


if __name__ == "__main__":
    unittest.main()
