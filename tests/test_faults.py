"""可复现的故障测试。

覆盖：
1. 网关在预备/limbo 各阶段被 kill -9，重启后状态、term、登记完整恢复；
2. 切换 ACK 丢失：发布器依据网关实际生效结果继续推进，不重复破坏状态；
3. 旧发布进程的迟到操作在接手者决定后被 fencing 拒绝，重启后依然拒绝；
4. 发布器随时“重启”（新进程开同一库），发布可继续、可回退。
"""

from __future__ import annotations

import io
import json
import unittest
from contextlib import redirect_stdout

from gwpub.cli_pub import main as pub_main
from gwpub.http_client import RemoteError
from gwpub.store_pub import PublisherStore

from helpers import GatewayClusterTest

RULES_V1 = [{"pattern": r"^svc-(.+)-v\d+$", "replacement": r"\1"}]
RULES_V2 = [
    {"pattern": r"^svc-(.+)-v\d+$", "replacement": r"\1"},
    {"pattern": r"^svc-([a-z0-9-]+)-(canary|stable)$", "replacement": r"\1"},
]


class FaultInjectionTest(GatewayClusterTest):
    gateway_ids = ("gw-a", "gw-b")

    def setUp(self) -> None:
        super().setUp()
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
            self.bulk_load(
                gw_id,
                [
                    {"name": f"svc-svc{i:04d}-v1", "endpoint": f"10.0.0.{i % 250}:80"}
                    for i in range(50)
                ],
            )
        for gw_id in self.gateway_ids:
            self._pub(
                "add-gateway", "--gateway-id", gw_id,
                "--url", f"http://127.0.0.1:{self.gw(gw_id).port}",
            )
        self.ruleset_id = self._pub(
            "add-ruleset", "--file", self._write_rules(RULES_V2)
        )["ruleset_id"]

    def _write_rules(self, payload) -> str:
        import tempfile

        path = tempfile.NamedTemporaryFile(
            mode="w", suffix=".json", delete=False, dir=self.tmpdir
        )
        json.dump(payload, path)
        path.close()
        return path.name

    def _pub(self, *args):
        buf = io.StringIO()
        with redirect_stdout(buf):
            code = pub_main(["--db", self.pub_db, "--json", *list(args)])
        self.assertEqual(code, 0, buf.getvalue())
        return json.loads(buf.getvalue())

    def test_gateway_kill_during_staged_and_limbo(self):
        release_id = self._pub(
            "create-release", "--ruleset-id", self.ruleset_id,
            "--batches", '[["gw-a"],["gw-b"]]',
        )["release_id"]
        self._pub("reconcile")  # gw-a: staged -> enabled
        self.assertEqual(self.gw("gw-a").client.get("/status")["phase"], "limbo")

        # 故障 1：limbo 中的 gw-a 被 kill -9。
        self.gw("gw-a").restart()
        status = self.gw("gw-a").client.get("/status")
        self.assertEqual(status["phase"], "limbo")
        self.assertEqual(status["release_id"], release_id)
        self.assertEqual(status["registration_count"], 50)
        # 重启后 limbo 双规则约束仍然有效：canary 与已存在的同基名登记
        # 在新版规则下别名相同。
        self.gw("gw-a").client.post(
            "/register",
            {"name": "svc-svc0001-v1-stable", "endpoint": "h:0"},
        )
        with self.assertRaises(RemoteError) as cm:
            self.gw("gw-a").client.post(
                "/register",
                {"name": "svc-svc0001-v1-canary", "endpoint": "h:1"},
            )
        self.assertEqual(cm.exception.code, "ALIAS_CONFLICT")

        # 故障 2：gw-b 完成预备（staged）后、切换前被 kill -9。
        # 直接驱动网关进入预备，避免对账把整个批次一次性推进到 limbo。
        from gwpub.rules import compile_rules

        v2_id = compile_rules(RULES_V2).ruleset_id
        term = PublisherStore(self.pub_db).status_report()["term"] + 1
        self.gw("gw-b").client.post(
            "/admin/prepare",
            {"term": term, "release_id": release_id,
             "ruleset_id": v2_id, "rules": RULES_V2},
        )
        self.assertEqual(self.gw("gw-b").client.get("/status")["phase"], "staged")
        self.gw("gw-b").restart()
        # 重启后预备状态完整恢复，发布器侧仍认为它待切换。
        self.assertEqual(self.gw("gw-b").client.get("/status")["phase"], "staged")
        PublisherStore(self.pub_db).conn.execute(
            "UPDATE release_gateways SET state='staged' WHERE release_id=? "
            "AND gateway_id='gw-b'",
            (release_id,),
        )

        # 发布器继续对账，依据网关实际生效结果把发布推进完成。
        for _ in range(6):
            self._pub("reconcile")
            report = PublisherStore(self.pub_db).status_report()
            if report["active_release"]["state"] == "awaiting_confirmation":
                break
        else:  # pragma: no cover
            self.fail("重启后发布未能继续完成")
        self._pub("finalize", "--release-id", release_id)

    def test_switch_ack_lost_publisher_continues_from_actual_state(self):
        release_id = self._pub(
            "create-release", "--ruleset-id", self.ruleset_id,
            "--batches", '[["gw-a"]]',
        )["release_id"]
        self._pub("reconcile")
        term_now = PublisherStore(self.pub_db).status_report()["term"]
        # 模拟“ACK 丢失”：网关其实已 limbo，发布器再发一次同发布 switch
        # （新 term）。网关幂等返回，状态不被破坏。
        status = self.gw("gw-a").client.post(
            "/admin/switch", {"term": term_now + 1, "release_id": release_id}
        )
        self.assertEqual(status["phase"], "limbo")
        # 发布器侧对账观察到实际启用，直接进入待确认。
        self._pub("reconcile")
        report = PublisherStore(self.pub_db).status_report()
        self.assertEqual(
            report["active_release"]["state"], "awaiting_confirmation"
        )

    def test_old_incarnation_late_commands_are_fenced_after_takeover(self):
        release_id = self._pub(
            "create-release", "--ruleset-id", self.ruleset_id,
            "--batches", '[["gw-a"]]',
        )["release_id"]
        self._pub("reconcile")
        old_term = PublisherStore(self.pub_db).status_report()["term"]

        # 接手者（新 term）决定回退。
        self._pub("rollback", "--release-id", release_id)
        self.assertIsNone(self.gw("gw-a").client.get("/status")["release_id"])

        # 旧发布进程“迟到”的切换/收尾：发布已在网关侧终结，一律 STALE_RELEASE，
        # 无论新旧 term 都不能再改变该网关的生效状态。
        for term in (old_term, old_term + 50):
            with self.assertRaises(RemoteError) as cm:
                self.gw("gw-a").client.post(
                    "/admin/switch",
                    {"term": term, "release_id": release_id},
                )
            self.assertIn(cm.exception.code, ("STALE_TERM", "STALE_RELEASE"))
            with self.assertRaises(RemoteError) as cm:
                self.gw("gw-a").client.post(
                    "/admin/finalize",
                    {"term": term, "release_id": release_id},
                )
            self.assertIn(cm.exception.code, ("STALE_TERM", "STALE_RELEASE"))

        # 网关重启后 fencing 判定依然成立。
        self.gw("gw-a").restart()
        with self.assertRaises(RemoteError) as cm:
            self.gw("gw-a").client.post(
                "/admin/switch",
                {"term": old_term + 99, "release_id": release_id},
            )
        self.assertEqual(cm.exception.code, "STALE_RELEASE")
        # 生效规则仍是回退后的旧规则。
        self.assertEqual(
            self.gw("gw-a").client.get("/lookup?alias=svc0001")["name"],
            "svc-svc0001-v1",
        )

    def test_publisher_repeated_restarts_complete_release(self):
        release_id = self._pub(
            "create-release", "--ruleset-id", self.ruleset_id,
            "--batches", '[["gw-a"],["gw-b"]]',
        )["release_id"]
        terms = []
        for _ in range(4):
            self._pub("reconcile")
            terms.append(PublisherStore(self.pub_db).status_report()["term"])
        self.assertEqual(terms, sorted(terms))
        self.assertEqual(len(set(terms)), len(terms))  # term 严格递增
        for _ in range(6):
            self._pub("reconcile")
            if (
                PublisherStore(self.pub_db)
                .status_report()["active_release"]["state"]
                == "awaiting_confirmation"
            ):
                break
        result = self._pub("finalize", "--release-id", release_id)
        self.assertEqual(result["state"], "finalized")


if __name__ == "__main__":
    unittest.main(verbosity=2)
