"""后继发布（排队接棒）测试。

覆盖：
1. 为进行中的发布排队后继：独立规则与批次，前版终结前只能预备；
2. 前版收尾 / 回退后的接棒，接棒后按既定批次切换（批次闸门）；
3. 冲突只影响后继切换资格，登记仍按前版当前阶段校验，且登记/改名/注销
   引起的冲突增减持续反映到预备结果；
4. 后继回退恢复各网关接棒时实际生效的版本，保留已接受的登记变更；
5. 发布器与网关分别重启后，队列、预备结果与切换资格的恢复；
6. 接棒后的切换/回退实际处理的登记与派生记录数保持次线性（常数行）。
"""

from __future__ import annotations

import io
import json
import unittest
from contextlib import redirect_stderr, redirect_stdout

from gwpub.cli_pub import main as pub_main
from gwpub.http_client import RemoteError
from gwpub.rules import compile_rules
from gwpub.store_pub import PublisherStore

from helpers import GatewayClusterTest

RULES_V1 = [{"pattern": r"^svc-(.+)-v\d+$", "replacement": r"\1"}]
RULES_V2 = [
    {"pattern": r"^svc-(.+)-v\d+$", "replacement": r"\1"},
    {"pattern": r"^svc-([a-z0-9-]+)-(canary|stable)$", "replacement": r"\1"},
]
# V3 在 V2 基础上再剥离 -blue/-green 后缀，用于区分三个版本。
RULES_V3 = [
    {"pattern": r"^svc-(.+)-v\d+$", "replacement": r"\1"},
    {"pattern": r"^svc-([a-z0-9-]+)-(canary|stable)$", "replacement": r"\1"},
    {"pattern": r"^svc-([a-z0-9-]+)-(blue|green)$", "replacement": r"\1"},
]
V1_ID = compile_rules(RULES_V1).ruleset_id
V2_ID = compile_rules(RULES_V2).ruleset_id
V3_ID = compile_rules(RULES_V3).ruleset_id


class SuccessorTestBase(GatewayClusterTest):
    def setUp(self) -> None:
        super().setUp()
        # 所有网关先以 V1 收尾一份基线发布，模拟现网版本。
        for gw_id in self.gateway_ids:
            client = self.gw(gw_id).client
            client.post(
                "/admin/prepare",
                {"term": 1, "release_id": "rel_bootstrap",
                 "ruleset_id": V1_ID, "rules": RULES_V1},
            )
            client.post("/admin/switch", {"term": 1, "release_id": "rel_bootstrap"})
            client.post(
                "/admin/finalize", {"term": 1, "release_id": "rel_bootstrap"}
            )
        for gw_id in self.gateway_ids:
            self._pub(
                "add-gateway", "--gateway-id", gw_id,
                "--url", f"http://127.0.0.1:{self.gw(gw_id).port}",
            )
        self.v1 = V1_ID
        self.v2 = self._pub("add-ruleset", "--file", self._write_rules(RULES_V2))[
            "ruleset_id"
        ]
        self.v3 = self._pub("add-ruleset", "--file", self._write_rules(RULES_V3))[
            "ruleset_id"
        ]

    def _write_rules(self, payload) -> str:
        import tempfile

        path = tempfile.NamedTemporaryFile(
            mode="w", suffix=".json", delete=False, dir=self.tmpdir
        )
        json.dump(payload, path)
        path.close()
        return path.name

    def _pub(self, *args) -> dict:
        buf = io.StringIO()
        with redirect_stdout(buf):
            code = pub_main(["--db", self.pub_db, "--json", *list(args)])
        self.assertEqual(code, 0, buf.getvalue())
        return json.loads(buf.getvalue())

    def _pub_expect_failure(self, *args) -> str:
        buf = io.StringIO()
        with redirect_stderr(buf):
            code = pub_main(["--db", self.pub_db, "--json", *list(args)])
        self.assertNotEqual(code, 0)
        return buf.getvalue()

    def _report(self) -> dict:
        store = PublisherStore(self.pub_db)
        try:
            return store.status_report()
        finally:
            store.close()

    def _reconcile_until(self, predicate, max_rounds: int = 12) -> dict:
        for _ in range(max_rounds):
            self._pub("reconcile")
            report = self._report()
            if predicate(report):
                return report
        raise AssertionError(f"对账未达预期: {json.dumps(report, ensure_ascii=False)}")

    def _create_v2_release(self, batches: str) -> str:
        return self._pub(
            "create-release", "--ruleset-id", self.v2, "--batches", batches
        )["release_id"]

    def _queue_v3_successor(self, batches: str) -> str:
        return self._pub(
            "queue-successor", "--ruleset-id", self.v3, "--batches", batches
        )["release_id"]

    def _gw_states(self, report: dict, release_key: str = "active_release") -> dict:
        return {
            g["gateway_id"]: g["state"]
            for b in report[release_key]["batches"]
            for g in b["gateways"]
        }


class QueueValidationTest(SuccessorTestBase):
    gateway_ids = ("gw-a",)

    def test_queue_successor_requires_active_release_and_single_queue(self):
        # 没有进行中的发布：不能排队后继。
        message = self._pub_expect_failure(
            "queue-successor", "--ruleset-id", self.v3, "--batches", '[["gw-a"]]'
        )
        self.assertIn("没有进行中的发布", message)

        self._create_v2_release('[["gw-a"]]')
        # 未登记的网关 / 不存在的规则集：拒绝。
        message = self._pub_expect_failure(
            "queue-successor", "--ruleset-id", self.v3, "--batches", '[["gw-x"]]'
        )
        self.assertIn("尚未登记", message)
        message = self._pub_expect_failure(
            "queue-successor", "--ruleset-id", "rs_missing", "--batches",
            '[["gw-a"]]',
        )
        self.assertIn("不存在", message)

        succ_id = self._queue_v3_successor('[["gw-a"]]')
        report = self._report()
        self.assertEqual(report["queued_successor"]["id"], succ_id)
        self.assertEqual(
            report["queued_successor"]["predecessor_id"],
            report["active_release"]["id"],
        )
        # 同一时刻只支持一个排队后继。
        message = self._pub_expect_failure(
            "queue-successor", "--ruleset-id", self.v3, "--batches", '[["gw-a"]]'
        )
        self.assertIn("已在排队", message)

    def test_paused_successor_does_not_prepare_until_resumed(self):
        self._create_v2_release('[["gw-a"]]')
        succ_id = self._queue_v3_successor('[["gw-a"]]')
        self._pub("pause", "--release-id", succ_id)
        self._pub("reconcile")
        # 前版照常推进，暂停的后继不下发预备。
        self.assertEqual(
            self._gw_states(self._report(), "queued_successor"), {"gw-a": "idle"}
        )
        self.assertIsNone(self.gw("gw-a").client.get("/status")["next_release_id"])
        self._pub("resume", "--release-id", succ_id)
        self._pub("reconcile")
        self.assertEqual(
            self._gw_states(self._report(), "queued_successor"), {"gw-a": "staged"}
        )
        self.assertEqual(
            self.gw("gw-a").client.get("/status")["next_release_id"], succ_id
        )


class HandoverAfterFinalizeTest(SuccessorTestBase):
    gateway_ids = ("gw-a", "gw-b", "gw-c")

    def test_prepare_in_advance_then_batched_handover_after_finalize(self):
        pred_id = self._create_v2_release('[["gw-a"],["gw-b","gw-c"]]')
        self._pub("reconcile")  # 第一批 gw-a 启用
        self.assertEqual(self.gw("gw-a").client.get("/status")["phase"], "limbo")

        # 排队后继：独立规则 V3、独立批次（与前版不同分组）。
        succ_id = self._queue_v3_successor('[["gw-c"],["gw-a","gw-b"]]')
        self._pub("reconcile")
        self._pub("reconcile")

        # 前版推进到待确认；后继已在全部目标网关完成预备（只预备）。
        report = self._report()
        self.assertEqual(report["active_release"]["state"], "awaiting_confirmation")
        succ = report["queued_successor"]
        self.assertEqual(
            self._gw_states(report, "queued_successor"),
            {"gw-a": "staged", "gw-b": "staged", "gw-c": "staged"},
        )
        # 前版未终结：后继不具备切换资格。
        self.assertFalse(succ["switch_eligible"])
        self.assertTrue(
            any("尚未在所有网关收尾或回退" in r for r in succ["ineligible_reasons"])
        )
        # 网关侧：在途仍是前版，后继排在后继槽，生效规则仍是 V1/V2。
        for gw_id in self.gateway_ids:
            status = self.gw(gw_id).client.get("/status")
            self.assertEqual(status["release_id"], pred_id)
            self.assertEqual(status["next_release_id"], succ_id)
            self.assertEqual(status["phase"], "limbo")
        # 前版终结前后继只能预备：直接对网关下发后继切换被 fencing 拒绝。
        with self.assertRaises(RemoteError) as cm:
            self.gw("gw-a").client.post(
                "/admin/switch", {"term": 999, "release_id": succ_id}
            )
        self.assertEqual(cm.exception.code, "STALE_RELEASE")

        # 值班人员确认收尾前版 -> 后继接棒。
        result = self._pub("finalize", "--release-id", pred_id)
        self.assertEqual(result["state"], "finalized")
        self.assertEqual(result["successor_promoted"], succ_id)
        for gw_id in self.gateway_ids:
            status = self.gw(gw_id).client.get("/status")
            self.assertEqual(status["release_id"], succ_id)
            self.assertEqual(status["phase"], "staged")
            self.assertIsNone(status["next_release_id"])
            self.assertEqual(status["active_ruleset_id"], self.v2)

        # 接棒后按既定批次切换：第一轮只启用第一批 gw-c。
        self._pub("reconcile")
        states = self._gw_states(self._report())
        self.assertEqual(states["gw-c"], "enabled")
        self.assertNotEqual(states["gw-a"], "enabled")
        self.assertNotEqual(states["gw-b"], "enabled")
        self.assertEqual(
            self.gw("gw-c").client.get("/status")["active_ruleset_id"], self.v3
        )
        self.assertEqual(
            self.gw("gw-a").client.get("/status")["active_ruleset_id"], self.v2
        )

        # 继续对账直到全部启用，随后收尾后继。
        self._reconcile_until(
            lambda r: r["active_release"]["state"] == "awaiting_confirmation"
        )
        # 生效版本已是 V3：-blue 后缀被剥离。
        self.register("gw-c", "svc-web-blue", "h:1")
        self.assertEqual(
            self.gw("gw-c").client.get("/lookup?alias=web")["endpoint"], "h:1"
        )
        result = self._pub("finalize", "--release-id", succ_id)
        self.assertEqual(result["state"], "finalized")
        for gw_id in self.gateway_ids:
            status = self.gw(gw_id).client.get("/status")
            self.assertIsNone(status["release_id"])
            self.assertEqual(status["active_ruleset_id"], self.v3)


class HandoverAfterRollbackTest(SuccessorTestBase):
    gateway_ids = ("gw-a", "gw-b")

    def test_successor_never_prepared_before_handover(self):
        # 后继刚排队、尚未在任何网关预备，前版就被回退：接棒后由对账从头预备。
        pred_id = self._create_v2_release('[["gw-a"]]')
        self._pub("reconcile")
        succ_id = self._queue_v3_successor('[["gw-a"]]')
        result = self._pub("rollback", "--release-id", pred_id)
        self.assertEqual(result["successor_promoted"], succ_id)
        self.assertIsNone(self.gw("gw-a").client.get("/status")["next_release_id"])
        self._reconcile_until(
            lambda r: r["active_release"]["state"] == "awaiting_confirmation"
        )
        self.assertEqual(
            self.gw("gw-a").client.get("/status")["active_ruleset_id"], self.v3
        )

    def test_handover_after_predecessor_rollback_then_successor_rollback(self):
        pred_id = self._create_v2_release('[["gw-a"],["gw-b"]]')
        self._pub("reconcile")
        succ_id = self._queue_v3_successor('[["gw-a"],["gw-b"]]')
        self._pub("reconcile")
        report = self._report()
        self.assertEqual(
            self._gw_states(report, "queued_successor"),
            {"gw-a": "staged", "gw-b": "staged"},
        )

        # 前版回退 -> 后继接棒；各网关接棒时实际生效的是回退后的 V1。
        result = self._pub("rollback", "--release-id", pred_id)
        self.assertEqual(result["state"], "rolled_back")
        self.assertEqual(result["successor_promoted"], succ_id)
        for gw_id in self.gateway_ids:
            status = self.gw(gw_id).client.get("/status")
            self.assertEqual(status["release_id"], succ_id)
            self.assertEqual(status["active_ruleset_id"], self.v1)

        # 接棒后按批次切换，V3 生效。
        self._reconcile_until(
            lambda r: r["active_release"]["state"] == "awaiting_confirmation"
        )
        self.register("gw-a", "svc-mq-green", "h:7")
        self.assertEqual(
            self.gw("gw-a").client.get("/lookup?alias=mq")["endpoint"], "h:7"
        )

        # 后继回退：恢复接棒时实际生效的版本（V1），已接受登记保留。
        result = self._pub("rollback", "--release-id", succ_id)
        self.assertEqual(result["state"], "rolled_back")
        status = self.gw("gw-a").client.get("/status")
        self.assertEqual(status["active_ruleset_id"], V1_ID)
        self.assertEqual(
            self.gw("gw-a").client.get("/lookup?alias=svc-mq-green")["endpoint"],
            "h:7",
        )
        with self.assertRaises(RemoteError) as cm:
            self.gw("gw-a").client.get("/lookup?alias=mq")
        self.assertEqual(cm.exception.code, "NOT_FOUND")


class ConflictTrackingTest(SuccessorTestBase):
    gateway_ids = ("gw-a", "gw-b")

    def test_conflicts_gate_only_switch_and_track_registration_changes(self):
        pred_id = self._create_v2_release('[["gw-a"],["gw-b"]]')
        self._pub("reconcile")  # gw-a 启用 V2
        # gw-b 仍是 V1：登记一对只在 V3 下冲突的名字。
        self.register("gw-b", "svc-pay-blue", "h:1")
        self.register("gw-b", "svc-pay-green", "h:2")

        succ_id = self._queue_v3_successor('[["gw-b"]]')
        self._pub("reconcile")  # gw-b 推进前版到 limbo；后继在 gw-b 预备
        # 预备结果立即反映既有冲突。
        succ = self._report()["queued_successor"]
        gw_b = succ["batches"][0]["gateways"][0]
        self.assertEqual(gw_b["state"], "conflicted")
        self.assertIn("别名冲突", gw_b["blocked_reason"])
        self.assertFalse(succ["switch_eligible"])
        gw_status = self.gw("gw-b").client.get("/status")
        self.assertEqual(gw_status["next_release_id"], succ_id)
        self.assertEqual(gw_status["next_conflict_count"], 1)

        # 冲突不阻塞登记：再登记一对只在 V3 下冲突的名字，仍被受理
        # （登记按前版 limbo 阶段的双规则校验，V1/V2 下它们都唯一）。
        self.register("gw-b", "svc-tax-blue", "h:3")
        self.register("gw-b", "svc-tax-green", "h:4")
        # 但前版当前阶段（limbo：V2+V1 双规则）下的冲突依然被拒绝。
        self.register("gw-b", "svc-order-v1-canary", "h:5")
        with self.assertRaises(RemoteError) as cm:
            self.register("gw-b", "svc-order-v1-stable", "h:6")
        self.assertEqual(cm.exception.code, "ALIAS_CONFLICT")

        # 冲突增减持续反映到预备结果：对账后冲突数增加到 2。
        self._pub("reconcile")
        gw_status = self.gw("gw-b").client.get("/status")
        self.assertEqual(gw_status["next_conflict_count"], 2)
        # 注销一条 -> 冲突减少；改名消解另一条 -> 预备恢复无冲突。
        self.gw("gw-b").client.post("/deregister", {"name": "svc-pay-green"})
        self.gw("gw-b").client.post(
            "/rename",
            {"old_name": "svc-tax-green", "new_name": "svc-treasury-v1"},
        )
        self._pub("reconcile")
        gw_status = self.gw("gw-b").client.get("/status")
        self.assertEqual(gw_status["next_conflict_count"], 0)
        succ = self._report()["queued_successor"]
        self.assertEqual(succ["batches"][0]["gateways"][0]["state"], "staged")
        # 仍不具备切换资格：唯一剩下的原因是前版未终结。
        self.assertFalse(succ["switch_eligible"])
        self.assertEqual(len(succ["ineligible_reasons"]), 1)
        self.assertIn("尚未在所有网关收尾或回退", succ["ineligible_reasons"][0])

        # 前版收尾 -> 接棒 -> 切换 -> V3 生效。
        self._pub("finalize", "--release-id", pred_id)
        self._reconcile_until(
            lambda r: r["active_release"]["state"] == "awaiting_confirmation"
        )
        self.assertEqual(
            self.gw("gw-b").client.get("/lookup?alias=pay")["endpoint"], "h:1"
        )
        self.assertEqual(
            self.gw("gw-b").client.get("/lookup?alias=tax")["endpoint"], "h:3"
        )
        self._pub("finalize", "--release-id", succ_id)


class PerGatewayHandoverVersionTest(SuccessorTestBase):
    gateway_ids = ("gw-a", "gw-b")

    def test_successor_rollback_restores_each_gateways_handover_version(self):
        # 前版只覆盖 gw-a（推进到 V2）；gw-b 留在 V1。
        pred_id = self._create_v2_release('[["gw-a"]]')
        self._reconcile_until(
            lambda r: r["active_release"]["state"] == "awaiting_confirmation"
        )
        # 后继覆盖 gw-a 与 gw-b：两网关接棒时实际生效的版本不同。
        succ_id = self._queue_v3_successor('[["gw-a"],["gw-b"]]')
        self._pub("reconcile")
        self.assertEqual(
            self._gw_states(self._report(), "queued_successor"),
            {"gw-a": "staged", "gw-b": "staged"},
        )
        self._pub("finalize", "--release-id", pred_id)
        self._reconcile_until(
            lambda r: r["active_release"]["state"] == "awaiting_confirmation"
        )
        for gw_id in self.gateway_ids:
            self.assertEqual(
                self.gw(gw_id).client.get("/status")["active_ruleset_id"], self.v3
            )
        # limbo 期间各接受一条登记（在 V3 与各自接棒版本下都唯一）。
        self.register("gw-a", "svc-api-v2", "h:1")
        self.register("gw-b", "svc-web-blue", "h:2")
        self.assertEqual(
            self.gw("gw-a").client.get("/lookup?alias=api")["endpoint"], "h:1"
        )
        self.assertEqual(
            self.gw("gw-b").client.get("/lookup?alias=web")["endpoint"], "h:2"
        )

        # 后继回退：gw-a 恢复接棒时的 V2，gw-b 恢复接棒时的 V1，登记全保留。
        result = self._pub("rollback", "--release-id", succ_id)
        self.assertEqual(result["state"], "rolled_back")
        self.assertEqual(
            self.gw("gw-a").client.get("/status")["active_ruleset_id"], self.v2
        )
        self.assertEqual(
            self.gw("gw-b").client.get("/status")["active_ruleset_id"], V1_ID
        )
        # gw-a：V2 下 svc-api-v2 的别名是 api。
        self.assertEqual(
            self.gw("gw-a").client.get("/lookup?alias=api")["endpoint"], "h:1"
        )
        # gw-b：V1 下 svc-web-blue 的别名是其全名，web 不再可查。
        self.assertEqual(
            self.gw("gw-b").client.get("/lookup?alias=svc-web-blue")["endpoint"],
            "h:2",
        )
        with self.assertRaises(RemoteError) as cm:
            self.gw("gw-b").client.get("/lookup?alias=web")
        self.assertEqual(cm.exception.code, "NOT_FOUND")


class RestartRecoveryTest(SuccessorTestBase):
    gateway_ids = ("gw-a", "gw-b")

    def test_reconcile_recovers_terminal_state_lost_in_crash_window(self):
        # 模拟崩溃窗口：网关侧前版已收尾、后继已接棒，但发布器库里的
        # 前版终态与后继接棒记录在落库前丢失。
        pred_id = self._create_v2_release('[["gw-a"],["gw-b"]]')
        succ_id = self._queue_v3_successor('[["gw-a"],["gw-b"]]')
        self._reconcile_until(
            lambda r: r["active_release"]["state"] == "awaiting_confirmation"
        )
        self._pub("finalize", "--release-id", pred_id)
        store = PublisherStore(self.pub_db)
        store.conn.execute(
            "UPDATE releases SET state='awaiting_confirmation' WHERE id=?",
            (pred_id,),
        )
        store.conn.execute(
            "UPDATE releases SET state='queued' WHERE id=?", (succ_id,)
        )
        store.close()
        # 对账按各网关实际状态补齐：前版判定收尾、后继接棒并推进到待确认。
        report = self._reconcile_until(
            lambda r: r["active_release"] is not None
            and r["active_release"]["id"] == succ_id
            and r["active_release"]["state"] == "awaiting_confirmation"
        )
        store = PublisherStore(self.pub_db)
        pred_state = store.conn.execute(
            "SELECT state FROM releases WHERE id=?", (pred_id,)
        ).fetchone()[0]
        store.close()
        self.assertEqual(pred_state, "finalized")
        for gw_id in self.gateway_ids:
            self.assertEqual(
                self.gw(gw_id).client.get("/status")["active_ruleset_id"], self.v3
            )

    def test_restarts_recover_queue_prepare_results_and_eligibility(self):
        pred_id = self._create_v2_release('[["gw-a"],["gw-b"]]')
        self._pub("reconcile")
        self.register("gw-b", "svc-pay-blue", "h:1")
        self.register("gw-b", "svc-pay-green", "h:2")
        succ_id = self._queue_v3_successor('[["gw-b"]]')
        self._pub("reconcile")
        # 基线：后继已预备且带冲突，不具备切换资格。
        succ = self._report()["queued_successor"]
        self.assertEqual(succ["batches"][0]["gateways"][0]["state"], "conflicted")
        self.assertFalse(succ["switch_eligible"])

        # 网关 kill -9 重启：队列（后继槽）、预备结果（冲突）完整恢复。
        self.gw("gw-b").restart()
        status = self.gw("gw-b").client.get("/status")
        self.assertEqual(status["release_id"], pred_id)
        self.assertEqual(status["next_release_id"], succ_id)
        self.assertEqual(status["next_conflict_count"], 1)
        self.assertEqual(status["next_conflicts"][0]["alias"], "pay")
        self.gw("gw-a").restart()
        self.assertEqual(
            self.gw("gw-a").client.get("/status")["release_id"], pred_id
        )

        # 发布器重启（新进程开同一库）：队列、预备结果与切换资格原样恢复。
        report = self._report()
        succ = report["queued_successor"]
        self.assertEqual(succ["id"], succ_id)
        self.assertEqual(succ["batches"][0]["gateways"][0]["state"], "conflicted")
        self.assertFalse(succ["switch_eligible"])
        self.assertTrue(
            any("别名冲突" in r for r in succ["ineligible_reasons"])
        )

        # 修正冲突后前版收尾：接棒；网关再次重启后接棒状态与切换资格仍在。
        self.gw("gw-b").client.post("/deregister", {"name": "svc-pay-green"})
        self._pub("reconcile")
        self.assertEqual(
            self._report()["queued_successor"]["batches"][0]["gateways"][0]["state"],
            "staged",
        )
        self._pub("finalize", "--release-id", pred_id)
        self.gw("gw-b").restart()
        status = self.gw("gw-b").client.get("/status")
        self.assertEqual(status["release_id"], succ_id)
        self.assertEqual(status["phase"], "staged")
        self.assertEqual(status["conflict_count"], 0)

        # 发布器再次重启后继续推进：后继切换生效并收尾。
        self._reconcile_until(
            lambda r: r["active_release"]["state"] == "awaiting_confirmation"
        )
        self.assertEqual(
            self.gw("gw-b").client.get("/status")["active_ruleset_id"], self.v3
        )
        result = self._pub("finalize", "--release-id", succ_id)
        self.assertEqual(result["state"], "finalized")


class SuccessorSublinearityTest(SuccessorTestBase):
    gateway_ids = ("gw-perf",)

    def test_handover_switch_and_rollback_touch_constant_rows(self):
        # 大库夹具：3000 条登记。
        self.bulk_load(
            "gw-perf",
            [
                {"name": f"svc-svc{i:06d}-v1", "endpoint": f"10.1.{i % 255}.1:80"}
                for i in range(3000)
            ],
        )
        pred_id = self._create_v2_release('[["gw-perf"]]')
        self._reconcile_until(
            lambda r: r["active_release"]["state"] == "awaiting_confirmation"
        )
        succ_id = self._queue_v3_successor('[["gw-perf"]]')
        self._pub("reconcile")  # 后继预备（一次性 O(n)，不计入热路径）
        self._pub("finalize", "--release-id", pred_id)

        # 接棒后的切换：响应前只触碰常数行（指针翻转 + 冲突探测）。
        client = self.gw("gw-perf").client
        client.post("/debug/counters", {"reset": True})
        self._pub("reconcile")
        counters = client.get("/debug/counters")
        self.assertLessEqual(counters.get("switch_rows", 0), 2)
        self.assertEqual(counters.get("write_rows", 0), 0)
        self.assertEqual(client.get("/status")["active_ruleset_id"], self.v3)

        # 后继回退：同样常数行，3000 条登记全部保留。
        client.post("/debug/counters", {"reset": True})
        self._pub("rollback", "--release-id", succ_id)
        counters = client.get("/debug/counters")
        self.assertLessEqual(counters.get("rollback_rows", 0), 2)
        status = client.get("/status")
        self.assertEqual(status["registration_count"], 3000)
        self.assertEqual(status["active_ruleset_id"], self.v2)


if __name__ == "__main__":
    unittest.main(verbosity=2)
