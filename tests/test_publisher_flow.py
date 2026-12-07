"""发布器编排测试：批次闸门、暂停语义、冲突修正、回退/收尾、重启接手。"""

from __future__ import annotations

import unittest

from gwpub.cli_pub import main as pub_main
from gwpub.http_client import RemoteError
from gwpub.store_pub import PublisherStore

from helpers import GatewayClusterTest

RULES_V1 = [{"pattern": r"^svc-(.+)-v\d+$", "replacement": r"\1"}]
# 两条规则匹配互斥模式，避免替换结果被后续规则再次命中。
RULES_V2 = [
    {"pattern": r"^svc-(.+)-v\d+$", "replacement": r"\1"},
    {"pattern": r"^svc-([a-z0-9-]+)-(canary|stable)$", "replacement": r"\1"},
]
RULES_CONFLICT = [
    {"pattern": r"^svc-(.+?)-(canary|stable)(-v\d+)?$", "replacement": r"\1"},
]


class PublisherFlowTest(GatewayClusterTest):
    gateway_ids = ("gw-a", "gw-b", "gw-c")

    def _pub(self, *args) -> dict:
        return self._run_pub(list(args))

    def _pub_expect_failure(self, *args) -> str:
        import io
        from contextlib import redirect_stderr

        buf = io.StringIO()
        with redirect_stderr(buf):
            code = pub_main(["--db", self.pub_db, "--json", *args])
        self.assertNotEqual(code, 0)
        return buf.getvalue()

    def _run_pub(self, args: list[str]) -> dict:
        import io
        import json
        from contextlib import redirect_stdout

        buf = io.StringIO()
        with redirect_stdout(buf):
            code = pub_main(["--db", self.pub_db, "--json", *args])
        self.assertEqual(code, 0, buf.getvalue())
        return json.loads(buf.getvalue())

    def _bootstrap_gateway_v1(self) -> None:
        from gwpub.rules import compile_rules

        v1_id = compile_rules(RULES_V1).ruleset_id
        for gw_id in self.gateway_ids:
            client = self.gw(gw_id).client
            client.post(
                "/admin/prepare",
                {"term": 1, "release_id": "rel_bootstrap",
                 "ruleset_id": v1_id, "rules": RULES_V1},
            )
            client.post("/admin/switch", {"term": 1, "release_id": "rel_bootstrap"})
            client.post("/admin/finalize", {"term": 1, "release_id": "rel_bootstrap"})

    def _setup_publisher(self) -> str:
        for gw_id in self.gateway_ids:
            self._pub(
                "add-gateway",
                "--gateway-id", gw_id,
                "--url", f"http://127.0.0.1:{self.gw(gw_id).port}",
            )
        ruleset_id = self._pub("add-ruleset", "--file", self._write_rules(RULES_V2))[
            "ruleset_id"
        ]
        return ruleset_id

    def _write_rules(self, payload) -> str:
        import json
        import tempfile

        path = tempfile.NamedTemporaryFile(
            mode="w", suffix=".json", delete=False, dir=self.tmpdir
        )
        json.dump(payload, path)
        path.close()
        return path.name

    def _reconcile_until(self, predicate, max_rounds: int = 12) -> dict:
        last = {}
        for _ in range(max_rounds):
            last = self._pub("reconcile")
            report = PublisherStore(self.pub_db).status_report()
            if predicate(report):
                return report
        raise AssertionError(f"对账未达预期，最后状态: {last}")

    def test_full_batched_release_with_gating_and_finalize(self):
        self._bootstrap_gateway_v1()
        ruleset_id = self._setup_publisher()
        release_id = self._pub(
            "create-release",
            "--ruleset-id", ruleset_id,
            "--batches", '[["gw-a"],["gw-b","gw-c"]]',
        )["release_id"]

        # 第一轮对账：第一批 gw-a 收敛到启用；批次闸门保证第二批不得开始。
        self._pub("reconcile")
        store = PublisherStore(self.pub_db)
        detail = store.status_report()["active_release"]
        states = {g["gateway_id"]: g["state"] for b in detail["batches"] for g in b["gateways"]}
        self.assertEqual(states["gw-a"], "enabled")
        self.assertEqual(states["gw-b"], "idle")
        self.assertEqual(states["gw-c"], "idle")
        store.close()

        # gw-a 已按新版生效：canary/stable 后缀被新版规则剥离。
        self.register("gw-a", "svc-order-v1-stable", "h:1")
        self.assertEqual(
            self.gw("gw-a").client.get("/lookup?alias=order-v1")["name"],
            "svc-order-v1-stable",
        )
        # 第二批仍按旧规则（v1 不剥离 canary/stable 后缀）。
        self.register("gw-b", "svc-order-v1-stable", "h:2")
        self.assertEqual(
            self.gw("gw-b").client.get(
                "/lookup?alias=svc-order-v1-stable"
            )["name"],
            "svc-order-v1-stable",
        )

        # 继续对账直到全部启用并进入待确认。
        report = self._reconcile_until(
            lambda r: r["active_release"]["state"] == "awaiting_confirmation"
        )
        states = {
            g["gateway_id"]: g["state"]
            for b in report["active_release"]["batches"] for g in b["gateways"]
        }
        self.assertEqual(states, {"gw-a": "enabled", "gw-b": "enabled", "gw-c": "enabled"})

        # 未全部启用前 finalize 必须失败（状态机闸门，这里已全部启用，先验证收尾成功）。
        result = self._pub("finalize", "--release-id", release_id)
        self.assertEqual(result["state"], "finalized")
        for gw_id in self.gateway_ids:
            status = self.gw(gw_id).client.get("/status")
            self.assertIsNone(status["release_id"])
            self.assertEqual(status["active_ruleset_id"], ruleset_id)

    def test_pause_stops_new_switches_but_prepare_and_inflight_continue(self):
        self._bootstrap_gateway_v1()
        ruleset_id = self._setup_publisher()
        release_id = self._pub(
            "create-release",
            "--ruleset-id", ruleset_id,
            "--batches", '[["gw-a","gw-b"]]',
        )["release_id"]

        # 先暂停再对账：预备可以下发，但切换必须挂起，网关停在 staged。
        self._pub("pause", "--release-id", release_id)
        self._pub("reconcile")
        for gw_id in ("gw-a", "gw-b"):
            self.assertEqual(
                self.gw(gw_id).client.get("/status")["phase"], "staged"
            )

        # 暂停后反复对账：状态停留在 staged，绝不切换。
        for _ in range(3):
            self._pub("reconcile")
        for gw_id in ("gw-a", "gw-b"):
            self.assertEqual(
                self.gw(gw_id).client.get("/status")["phase"], "staged"
            )

        # 暂停期间登记变更照常按当前规则受理（选一个与预备数据不冲突的名字）。
        self.register("gw-a", "svc-zzz-ops-v7", "h:9")
        self.assertEqual(
            self.gw("gw-a").client.get("/lookup?alias=zzz-ops")["endpoint"],
            "h:9",
        )

        # 继续后，对账把挂起的切换下发并生效；批内网关全部实际启用后
        # 自动进入待确认（可能在同一轮收敛完成，也可能下一轮才观察到）。
        self._pub("resume", "--release-id", release_id)
        for _ in range(4):
            self._pub("reconcile")
            if (
                PublisherStore(self.pub_db)
                .status_report()["active_release"]["state"]
                == "awaiting_confirmation"
            ):
                break
        self.assertEqual(
            PublisherStore(self.pub_db)
            .status_report()["active_release"]["state"],
            "awaiting_confirmation",
        )
        for gw_id in ("gw-a", "gw-b"):
            self.assertEqual(
                self.gw(gw_id).client.get("/status")["phase"], "limbo"
            )

    def test_inflight_switch_is_booked_by_actual_result_when_paused(self):
        # 暂停只阻止“新的”切换；暂停前已经在途（网关实际已 limbo）的切换，
        # 对账必须按网关实际结果入账为已启用，而不是被暂停撤销。
        self._bootstrap_gateway_v1()
        ruleset_id = self._setup_publisher()
        release_id = self._pub(
            "create-release",
            "--ruleset-id", ruleset_id,
            "--batches", '[["gw-a"]]',
        )["release_id"]
        self._pub("reconcile")  # gw-a 已实际 limbo
        self.assertEqual(self.gw("gw-a").client.get("/status")["phase"], "limbo")

        self._pub("pause", "--release-id", release_id)
        self._pub("reconcile")  # 暂停后的对账不得回滚在途结果
        report = PublisherStore(self.pub_db).status_report()
        gw_a = report["active_release"]["batches"][0]["gateways"][0]
        self.assertEqual(gw_a["state"], "enabled")
        self.assertEqual(
            self.gw("gw-a").client.get("/status")["phase"], "limbo"
        )

    def test_conflicted_gateway_stays_on_old_version_until_fixed(self):
        self._bootstrap_gateway_v1()
        # gw-b 上构造一对 v1 下唯一、新规则下冲突的登记。
        self.register("gw-b", "svc-user-canary-v1", "h:1")
        self.register("gw-b", "svc-user-stable-v1", "h:2")
        conflict_id = self._pub(
            "add-ruleset", "--file", self._write_rules(RULES_CONFLICT)
        )["ruleset_id"]
        ruleset_id = self._setup_publisher()
        self._pub(
            "create-release",
            "--ruleset-id", conflict_id,
            "--batches", '[["gw-a","gw-b"]]',
        )
        self._pub("reconcile")
        # gw-a 已切换，gw-b 冲突阻塞，第二批整体不得推进。
        self.assertEqual(self.gw("gw-a").client.get("/status")["phase"], "limbo")
        report = PublisherStore(self.pub_db).status_report()
        gw_b = next(
            g
            for b in report["active_release"]["batches"]
            for g in b["gateways"]
            if g["gateway_id"] == "gw-b"
        )
        self.assertEqual(gw_b["state"], "conflicted")
        self.assertIn("别名冲突", gw_b["blocked_reason"])
        # gw-b 仍在原版（仅完成预备，切换被冲突闸门挡住）。
        self.assertEqual(self.gw("gw-b").client.get("/status")["phase"], "staged")

        # 值班人员修正登记后，继续对账即可发布。
        self.gw("gw-b").client.post(
            "/deregister", {"name": "svc-user-canary-v1"}
        )
        self._reconcile_until(
            lambda r: r["active_release"]["state"] == "awaiting_confirmation"
        )
        self.assertEqual(self.gw("gw-b").client.get("/status")["phase"], "limbo")

    def test_rollback_keeps_accepted_registration_changes(self):
        self._bootstrap_gateway_v1()
        ruleset_id = self._setup_publisher()
        release_id = self._pub(
            "create-release",
            "--ruleset-id", ruleset_id,
            "--batches", '[["gw-a"]]',
        )["release_id"]
        self._reconcile_until(
            lambda r: r["active_release"]["state"] == "awaiting_confirmation"
        )
        # limbo 期间接受的登记。
        self.register("gw-a", "svc-late-v4", "h:77")
        result = self._pub("rollback", "--release-id", release_id)
        self.assertEqual(result["state"], "rolled_back")
        status = self.gw("gw-a").client.get("/status")
        self.assertIsNone(status["release_id"])
        # 旧规则恢复，变更保留。
        self.assertEqual(
            self.gw("gw-a").client.get("/lookup?alias=late")["name"], "svc-late-v4"
        )
        # 发布已终结，迟到的同发布切换被 fencing 拒绝。
        with self.assertRaises(RemoteError) as cm:
            self.gw("gw-a").client.post(
                "/admin/switch", {"term": 9999, "release_id": release_id}
            )
        self.assertEqual(cm.exception.code, "STALE_RELEASE")

    def test_finalize_blocked_until_all_gateways_enabled(self):
        self._bootstrap_gateway_v1()
        ruleset_id = self._setup_publisher()
        release_id = self._pub(
            "create-release",
            "--ruleset-id", ruleset_id,
            "--batches", '[["gw-a"],["gw-b","gw-c"]]',
        )["release_id"]
        self._pub("reconcile")  # 仅第一批完成
        message = self._pub_expect_failure(
            "finalize", "--release-id", release_id
        )
        self.assertIn("所有网关实际启用", message)

    def test_publisher_restart_takes_over_from_persisted_state(self):
        self._bootstrap_gateway_v1()
        ruleset_id = self._setup_publisher()
        release_id = self._pub(
            "create-release",
            "--ruleset-id", ruleset_id,
            "--batches", '[["gw-a"],["gw-b","gw-c"]]',
        )["release_id"]
        term_before = PublisherStore(self.pub_db).status_report()["term"]
        self._pub("reconcile")

        # “发布器重启”= 新进程打开同一个库；term 继续单调递增，状态无损接手。
        report = PublisherStore(self.pub_db).status_report()
        self.assertGreater(report["term"], term_before)
        self.assertEqual(report["active_release"]["id"], release_id)

        self._reconcile_until(
            lambda r: r["active_release"]["state"] == "awaiting_confirmation"
        )
        result = self._pub("finalize", "--release-id", release_id)
        self.assertEqual(result["state"], "finalized")


if __name__ == "__main__":
    unittest.main(verbosity=2)
