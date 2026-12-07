"""网关核心语义测试：改写、唯一别名、双规则 limbo、重启持久化、回退保留变更。"""

from __future__ import annotations

import time
import unittest

from gwpub.http_client import RemoteError
from gwpub.rules import compile_rules

from helpers import GatewayClusterTest

RULES_V1 = [
    {"pattern": r"^svc-(.+)-v\d+$", "replacement": r"\1"},
]
# 两条规则匹配互斥模式：第一条只命中带版本号的名字，第二条只命中
# canary/stable 后缀名，替换结果不会再被彼此命中。
RULES_V2 = [
    {"pattern": r"^svc-(.+)-v\d+$", "replacement": r"\1"},
    {"pattern": r"^svc-([a-z0-9-]+)-(canary|stable)$", "replacement": r"\1"},
]


def rs_id(payload):
    return compile_rules(payload).ruleset_id


class GatewayCoreTest(GatewayClusterTest):
    gateway_ids = ("gw-a",)

    def setUp(self) -> None:
        super().setUp()
        self.client = self.gw("gw-a").client
        self.rid = "rel_test01"
        self.term = 10
        # 网关初始内置 v1 规则集并使其成为生效规则（通过一个已收尾的发布完成）。
        bootstrap = "rel_bootstrap"
        self.client.post(
            "/admin/prepare",
            {
                "term": 1,
                "release_id": bootstrap,
                "ruleset_id": rs_id(RULES_V1),
                "rules": RULES_V1,
            },
        )
        self.client.post("/admin/switch", {"term": 1, "release_id": bootstrap})
        self.client.post("/admin/finalize", {"term": 1, "release_id": bootstrap})
        self.v1_id = rs_id(RULES_V1)
        self.v2_id = rs_id(RULES_V2)

    # ------------------------------------------------------------ 基础改写/唯一性

    def test_alias_rewrite_and_lookup(self):
        self.client.post(
            "/register", {"name": "svc-order-v1", "endpoint": "10.0.0.1:80"}
        )
        found = self.client.get("/lookup?alias=order")
        self.assertEqual(found["name"], "svc-order-v1")
        self.assertEqual(found["endpoint"], "10.0.0.1:80")

        # 同一别名只能对应一条登记。
        with self.assertRaises(RemoteError) as cm:
            self.client.post(
                "/register",
                {"name": "svc-order-v2", "endpoint": "10.0.0.2:80"},
            )
        self.assert_remote_code(cm, "ALIAS_CONFLICT")

    def test_rename_deregister_and_not_found(self):
        self.client.post(
            "/register", {"name": "svc-pay-v3", "endpoint": "10.0.0.3:81"}
        )
        self.client.post("/rename", {"old_name": "svc-pay-v3", "new_name": "svc-pay-v4"})
        found = self.client.get("/lookup?alias=pay")
        self.assertEqual(found["name"], "svc-pay-v4")
        with self.assertRaises(RemoteError) as cm:
            self.client.get("/lookup?alias=svc-pay-v3")
        self.assert_remote_code(cm, "NOT_FOUND")

        self.client.post("/deregister", {"name": "svc-pay-v4"})
        with self.assertRaises(RemoteError) as cm:
            self.client.get("/lookup?alias=pay")
        self.assert_remote_code(cm, "NOT_FOUND")

    # ------------------------------------------------------------ 预备/冲突/切换

    def test_prepare_conflict_blocks_switch_then_resolves(self):
        # v1 下两个不同别名；v2 会把它们都改写成同一别名 -> 冲突。
        self.client.post(
            "/register", {"name": "svc-user-v1-canary", "endpoint": "h1:1"}
        )
        self.client.post(
            "/register", {"name": "svc-user-v1-stable", "endpoint": "h2:2"}
        )
        self.client.post(
            "/admin/prepare",
            {
                "term": self.term,
                "release_id": self.rid,
                "ruleset_id": rs_id(RULES_V2),
                "rules": RULES_V2,
            },
        )
        status = self.client.get("/status")
        self.assertEqual(status["phase"], "staged")
        self.assertGreaterEqual(status["conflict_count"], 1)

        # 冲突未修正前切换被网关自身拒绝。
        with self.assertRaises(RemoteError) as cm:
            self.client.post(
                "/admin/switch", {"term": self.term, "release_id": self.rid}
            )
        self.assert_remote_code(cm, "CONFLICT_BLOCKED")

        # 预备期网关继续按当前规则受理变更；注销其中一条后冲突消解。
        self.client.post("/deregister", {"name": "svc-user-v1-canary"})
        status = self.client.get("/status")
        self.assertEqual(status["conflict_count"], 0)
        self.client.post("/admin/switch", {"term": self.term, "release_id": self.rid})
        found = self.client.get("/lookup?alias=user-v1")
        self.assertEqual(found["name"], "svc-user-v1-stable")
    def test_prepare_does_not_change_active_rules(self):
        self.client.post(
            "/register", {"name": "svc-cart-v2", "endpoint": "h:9"}
        )
        self.client.post(
            "/admin/prepare",
            {
                "term": self.term,
                "release_id": self.rid,
                "ruleset_id": rs_id(RULES_V2),
                "rules": RULES_V2,
            },
        )
        # 预备期间查找仍按当前规则（v1: cart，而非 v2 的 cart-prod）。
        found = self.client.get("/lookup?alias=cart")
        self.assertEqual(found["name"], "svc-cart-v2")
        with self.assertRaises(RemoteError) as cm:
            self.client.get("/lookup?alias=cart-prod")
        self.assert_remote_code(cm, "NOT_FOUND")

    # ------------------------------------------------------------ limbo 双规则

    def test_limbo_requires_uniqueness_under_both_rulesets(self):
        self.client.post(
            "/register", {"name": "svc-auth-v1-stable", "endpoint": "h:1"}
        )
        self.client.post(
            "/admin/prepare",
            {
                "term": self.term,
                "release_id": self.rid,
                "ruleset_id": self.v2_id,
                "rules": RULES_V2,
            },
        )
        self.client.post("/admin/switch", {"term": self.term, "release_id": self.rid})

        # limbo：新登记在发布前规则下与既有条目别名冲突（auth），拒绝。
        with self.assertRaises(RemoteError) as cm:
            self.client.post(
                "/register",
                {"name": "svc-auth-v1-canary", "endpoint": "h:2"},
            )
        self.assert_remote_code(cm, "ALIAS_CONFLICT")

        # 不冲突的变更正常受理：billing 在两套规则下别名相同。
        ok = self.client.post(
            "/register", {"name": "svc-billing-v9", "endpoint": "h:3"}
        )
        self.assertEqual(ok["alias"], "billing")
        # 回退后该登记仍可按发布前规则的别名查到。
        self.client.post(
            "/admin/rollback", {"term": self.term, "release_id": self.rid}
        )
        self.assertEqual(
            self.client.get("/lookup?alias=billing")["name"], "svc-billing-v9"
        )

    # ------------------------------------------------------------ 回退保留变更

    def test_rollback_restores_old_rules_keeps_changes(self):
        self.client.post(
            "/register", {"name": "svc-notify-v1", "endpoint": "h:1"}
        )
        self.client.post(
            "/admin/prepare",
            {
                "term": self.term,
                "release_id": self.rid,
                "ruleset_id": rs_id(RULES_V2),
                "rules": RULES_V2,
            },
        )
        self.client.post("/admin/switch", {"term": self.term, "release_id": self.rid})
        # limbo 期间受理的变更。
        self.client.post(
            "/register", {"name": "svc-inbox-v2", "endpoint": "h:2"}
        )
        self.client.post(
            "/admin/rollback", {"term": self.term, "release_id": self.rid}
        )
        # 旧规则恢复：notify 用旧别名可查；limbo 中接受的登记全部保留。
        self.assertEqual(
            self.client.get("/lookup?alias=notify")["name"], "svc-notify-v1"
        )
        self.assertEqual(
            self.client.get("/lookup?alias=inbox")["name"], "svc-inbox-v2"
        )
        status = self.client.get("/status")
        self.assertIsNone(status["release_id"])
        self.assertEqual(status["active_ruleset_id"], self.v1_id)

    def test_finalize_then_only_current_rules_apply(self):
        self.client.post(
            "/register", {"name": "svc-search-v1", "endpoint": "h:1"}
        )
        self.client.post(
            "/admin/prepare",
            {
                "term": self.term,
                "release_id": self.rid,
                "ruleset_id": rs_id(RULES_V2),
                "rules": RULES_V2,
            },
        )
        self.client.post("/admin/switch", {"term": self.term, "release_id": self.rid})
        self.client.post(
            "/admin/finalize", {"term": self.term, "release_id": self.rid}
        )
        status = self.client.get("/status")
        self.assertIsNone(status["release_id"])
        self.assertEqual(status["active_ruleset_id"], self.v2_id)
        # 收尾后变更只按当前规则校验：v2 下 canary/stable 同基名即别名冲突。
        self.client.post(
            "/register", {"name": "svc-media-v1-canary", "endpoint": "h:2"}
        )
        with self.assertRaises(RemoteError) as cm:
            self.client.post(
                "/register", {"name": "svc-media-v1-stable", "endpoint": "h:3"}
            )
        self.assert_remote_code(cm, "ALIAS_CONFLICT")

    # ------------------------------------------------------------ 重启持久化

    def test_gateway_restart_preserves_state(self):
        self.client.post(
            "/register", {"name": "svc-store-v1", "endpoint": "h:1"}
        )
        self.client.post(
            "/admin/prepare",
            {
                "term": self.term,
                "release_id": self.rid,
                "ruleset_id": rs_id(RULES_V2),
                "rules": RULES_V2,
            },
        )
        self.client.post("/admin/switch", {"term": self.term, "release_id": self.rid})

        self.gw("gw-a").restart()
        # 重启后 limbo 状态、term 与登记全部恢复。
        status = self.client.get("/status")
        self.assertEqual(status["phase"], "limbo")
        self.assertEqual(status["max_term"], self.term)
        self.assertEqual(
            self.client.get("/lookup?alias=store")["name"], "svc-store-v1"
        )

    # ------------------------------------------------------------ fencing

    def test_stale_term_and_late_operations_rejected(self):
        self.client.post(
            "/admin/prepare",
            {
                "term": self.term,
                "release_id": self.rid,
                "ruleset_id": rs_id(RULES_V2),
                "rules": RULES_V2,
            },
        )
        # 迟到的旧 term 操作。
        with self.assertRaises(RemoteError) as cm:
            self.client.post(
                "/admin/switch",
                {"term": self.term - 5, "release_id": self.rid},
            )
        self.assert_remote_code(cm, "STALE_TERM")

        # 接手者用更高 term 完成切换与回退。
        self.client.post(
            "/admin/switch", {"term": self.term + 1, "release_id": self.rid}
        )
        self.client.post(
            "/admin/rollback", {"term": self.term + 1, "release_id": self.rid}
        )
        # 发布已终结：旧发布的任何迟到操作都不能再改变生效状态。
        # 同 term 的命令先撞上发布关闭判定，更高 term 的命令则由发布关闭判定拒绝。
        with self.assertRaises(RemoteError) as cm:
            self.client.post(
                "/admin/switch",
                {"term": self.term + 1, "release_id": self.rid},
            )
        self.assert_remote_code(cm, "STALE_RELEASE")
        with self.assertRaises(RemoteError) as cm:
            self.client.post(
                "/admin/rollback",
                {"term": self.term + 100, "release_id": self.rid},
            )
        self.assert_remote_code(cm, "STALE_RELEASE")

        # 网关重启后 fencing 依然有效。
        self.gw("gw-a").restart()
        with self.assertRaises(RemoteError) as cm:
            self.client.post(
                "/admin/switch",
                {"term": self.term + 100, "release_id": self.rid},
            )
        self.assert_remote_code(cm, "STALE_RELEASE")

    def test_idempotent_replay_after_lost_ack(self):
        self.client.post(
            "/admin/prepare",
            {
                "term": self.term,
                "release_id": self.rid,
                "ruleset_id": rs_id(RULES_V2),
                "rules": RULES_V2,
            },
        )
        # 模拟 ACK 丢失后发布器重发：同 term 同发布的 prepare/switch 幂等。
        self.client.post(
            "/admin/prepare",
            {
                "term": self.term,
                "release_id": self.rid,
                "ruleset_id": rs_id(RULES_V2),
                "rules": RULES_V2,
            },
        )
        self.client.post("/admin/switch", {"term": self.term, "release_id": self.rid})
        self.client.post("/admin/switch", {"term": self.term, "release_id": self.rid})
        self.assertEqual(self.client.get("/status")["phase"], "limbo")


if __name__ == "__main__":
    unittest.main(verbosity=2)
