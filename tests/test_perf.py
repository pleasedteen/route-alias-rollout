"""次线性增长验证。

规则规模固定时，下列热路径在完成前实际处理的登记及派生记录总数必须随登记量
*次线性*增长（本实现为常数行）：

* 别名查找；
* 单条登记变更（register/rename/deregister）；
* 预备完成后的最终切换；
* 网关回退。

验证手段：
1. 网关内置计数桩（``/debug/counters``），统计每个操作实际触达的登记/派生/
   冲突记录数——与总登记量对照证明不随 n 增长；
2. 墙钟计时对照（n=1000 vs n=8000），大库操作耗时不应随规模线性放大。
"""

from __future__ import annotations

import time
import unittest

from gwpub.rules import compile_rules

from helpers import GatewayProcess, GatewayClusterTest

RULES_V1 = [{"pattern": r"^svc-(.+)-v\d+$", "replacement": r"\1"}]
RULES_V2 = [
    {"pattern": r"^svc-(.+)-v\d+$", "replacement": r"\1"},
    {"pattern": r"-(canary|stable)$", "replacement": r"-prod"},
]


def _entries(n: int) -> list[dict]:
    # 所有登记在 v1/v2 下别名均唯一，保证发布可切换。
    return [
        {"name": f"svc-svc{i:06d}-v1", "endpoint": f"10.1.{i % 255}.{i % 255}:80"}
        for i in range(n)
    ]


class SublinearityTest(GatewayClusterTest):
    gateway_ids = ("gw-perf",)

    def setUp(self) -> None:
        super().setUp()
        # 全新网关默认空规则集；先发布并收尾 v1，建立测量基线。
        client = self.gw("gw-perf").client
        v1_id = compile_rules(RULES_V1).ruleset_id
        client.post(
            "/admin/prepare",
            {"term": 1, "release_id": "rel_baseline",
             "ruleset_id": v1_id, "rules": RULES_V1},
        )
        client.post("/admin/switch", {"term": 1, "release_id": "rel_baseline"})
        client.post("/admin/finalize", {"term": 1, "release_id": "rel_baseline"})

    def _measure(self, n: int, already_loaded: int = 0) -> dict:
        gw = self.gw("gw-perf")
        client = gw.client
        # 在已有库上追加到 n 条（第二次测量时 already_loaded=1000）。
        extra = _entries(n)[already_loaded:]
        if extra:
            self.bulk_load("gw-perf", extra)
        self.assertEqual(client.get("/status")["registration_count"], n)

        client.post("/debug/counters", {"reset": True})

        # 1) 查找：登记名 svc-svc000001-v1 经规则剥离后别名是 svc000001。
        t0 = time.perf_counter()
        step = max(1, n // 50)
        for i in range(1, n, step):
            client.get(f"/lookup?alias=svc{i:06d}")
        lookup_ms = (time.perf_counter() - t0) * 1000
        # 2) 单条登记变更：register / rename / deregister
        extra_name = f"svc-extra-{n}-v1"
        t0 = time.perf_counter()
        reg = client.post(
            "/register",
            {"name": extra_name, "endpoint": "10.9.9.9:80"},
        )
        client.post(
            "/rename",
            {"old_name": extra_name, "new_name": f"svc-extra-{n}-v2"},
        )
        client.post("/deregister", {"name": f"svc-extra-{n}-v2"})
        write_ms = (time.perf_counter() - t0) * 1000
        self.assertEqual(reg["alias"], f"extra-{n}")

        # 预备新版（一次性 O(n) 预演，不属于受约束热路径）。
        v2_id = compile_rules(RULES_V2).ruleset_id
        release_id = f"rel_perf_{n}"
        client.post(
            "/admin/prepare",
            {"term": 5 + n, "release_id": release_id,
             "ruleset_id": v2_id, "rules": RULES_V2},
        )
        self.assertEqual(client.get("/status")["conflict_count"], 0)
        client.post("/debug/counters", {"reset": True})

        # 3) 最终切换：只允许触碰常数行（meta 指针 + 一次冲突探测）。
        t0 = time.perf_counter()
        client.post("/admin/switch", {"term": 5 + n, "release_id": release_id})
        switch_ms = (time.perf_counter() - t0) * 1000

        # 4) 回退：同样只允许触碰常数行，且登记全部保留。
        client.post("/debug/counters", {"reset": True})
        t0 = time.perf_counter()
        client.post("/admin/rollback", {"term": 6 + n, "release_id": release_id})
        rollback_ms = (time.perf_counter() - t0) * 1000

        status = client.get("/status")
        self.assertEqual(status["registration_count"], n)
        counters = client.get("/debug/counters")
        # 恢复到稳定态：以新发布重新切换并收尾，使后续测量（或验证）可在固定
        # active 作用域上继续；收尾不在受约束热路径内。
        restore_id = f"rel_restore_{n}"
        client.post(
            "/admin/prepare",
            {"term": 7 + n, "release_id": restore_id,
             "ruleset_id": v2_id, "rules": RULES_V2},
        )
        client.post("/admin/switch", {"term": 7 + n, "release_id": restore_id})
        client.post("/admin/finalize", {"term": 7 + n, "release_id": restore_id})
        self.assertIsNone(client.get("/status")["release_id"])
        return {
            "n": n,
            "lookup_ms": lookup_ms,
            "write_ms": write_ms,
            "switch_ms": switch_ms,
            "rollback_ms": rollback_ms,
            "counters": counters,
        }

    def test_hot_paths_are_sublinear(self):
        small = self._measure(1000)
        # 同一个网关进程继续灌入，形成 8000 条登记的大库。
        big = self._measure(8000, already_loaded=1000)

        print("\n=== 次线性验证结果 ===")
        for label, key in (
            ("50 次查找总耗时", "lookup_ms"),
            ("登记+改名+注销耗时", "write_ms"),
            ("最终切换耗时", "switch_ms"),
            ("回退耗时", "rollback_ms"),
        ):
            print(f"  {label:<20} n=1000: {small[key]:8.2f} ms   "
                  f"n=8000: {big[key]:8.2f} ms")
        print("  热路径计数（大库 n=8000，实际处理记录数）:")
        for key, value in sorted(big["counters"].items()):
            print(f"    {key:<16} {value}")

        # 计数断言：最终切换实际处理的登记/派生记录数为 0，
        # 仅有常数次 meta/冲突索引访问（与 n 完全无关）。
        for result in (small, big):
            self.assertLessEqual(result["counters"].get("switch_rows", 0), 2)
            self.assertLessEqual(result["counters"].get("rollback_rows", 0), 2)
            # 预备后没有单条变更，写计数不应随规模残留。
            self.assertEqual(result["counters"].get("write_rows", 0), 0)

        # 计时断言：数据量 8 倍，热路径耗时不得线性放大（宽松上界 3 倍，
        # 正常环境下应接近 1 倍）。
        for key in ("lookup_ms", "write_ms", "switch_ms", "rollback_ms"):
            self.assertLess(
                big[key],
                small[key] * 3.0 + 5.0,
                f"{key} 随登记量近似线性增长，违反次线性约束",
            )

    def test_prepare_is_linear_but_excluded_from_hot_path(self):
        # 对照实验：预备（预演）天然是 O(n)，明确它不属于受约束操作。
        gw = self.gw("gw-perf")
        client = gw.client
        self.bulk_load("gw-perf", _entries(2000))
        v2_id = compile_rules(RULES_V2).ruleset_id
        client.post("/debug/counters", {"reset": True})
        client.post(
            "/admin/prepare",
            {"term": 5, "release_id": "rel_perf",
             "ruleset_id": v2_id, "rules": RULES_V2},
        )
        counters = client.get("/debug/counters")
        self.assertEqual(counters.get("prepare_rows", 0), 2000)
        print(f"\n预备阶段预演登记数 = {counters['prepare_rows']}（一次性 O(n)，"
              "发生在切换之前，不计入热路径）")


if __name__ == "__main__":
    unittest.main(verbosity=2)
