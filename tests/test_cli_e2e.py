"""通过 bin/ 启动脚本运行的端到端 CLI 集成测试。

与其他测试不同，这里完全用子进程跑 ``bin/gw-gateway`` 与 ``bin/gwpub-ctl``，
验证 README 中的启动说明与命令真实可用，而不是只测 Python 内部接口。
"""

from __future__ import annotations

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "tests"))

from helpers import free_port  # noqa: E402
from gwpub.http_client import Client  # noqa: E402


class CliEndToEndTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = Path(tempfile.mkdtemp(prefix="gwpub-cli-"))
        self.procs: list[subprocess.Popen] = []
        self.ports = {"gw-a": free_port(), "gw-b": free_port()}

    def tearDown(self) -> None:
        for proc in self.procs:
            proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()

    def _start_gateway(self, gateway_id: str) -> None:
        proc = subprocess.Popen(
            [
                str(ROOT / "bin" / "gw-gateway"),
                "--gateway-id", gateway_id,
                "--db", str(self.tmp / f"{gateway_id}.db"),
                "--port", str(self.ports[gateway_id]),
            ],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        self.procs.append(proc)
        Client(
            f"http://127.0.0.1:{self.ports[gateway_id]}", timeout=3.0, retries=40
        ).get("/status")

    def _ctl(self, *args) -> dict:
        proc = subprocess.run(
            [
                str(ROOT / "bin" / "gwpub-ctl"),
                "--db", str(self.tmp / "publisher.db"),
                "--json", *args,
            ],
            capture_output=True,
            text=True,
            check=True,
        )
        return json.loads(proc.stdout)

    def test_full_release_via_cli_scripts(self):
        self._start_gateway("gw-a")
        self._start_gateway("gw-b")
        for gw_id, port in self.ports.items():
            self._ctl(
                "add-gateway", "--gateway-id", gw_id,
                "--url", f"http://127.0.0.1:{port}",
            )
        ruleset_id = self._ctl(
            "add-ruleset", "--file", str(ROOT / "examples" / "rules-v2.json")
        )["ruleset_id"]
        release_id = self._ctl(
            "create-release", "--ruleset-id", ruleset_id,
            "--batches", '[["gw-a"],["gw-b"]]',
        )["release_id"]

        # 第一轮对账只能完成第一批。
        self._ctl("reconcile")
        report = self._ctl("status")
        states = {
            g["gateway_id"]: g["state"]
            for b in report["active_release"]["batches"] for g in b["gateways"]
        }
        self.assertEqual(states, {"gw-a": "enabled", "gw-b": "idle"})

        # 第二批完成后进入待确认，随后显式收尾。
        self._ctl("reconcile")
        self.assertEqual(self._ctl("status")["active_release"]["state"],
                         "awaiting_confirmation")
        self.assertEqual(
            self._ctl("finalize", "--release-id", release_id)["state"],
            "finalized",
        )
        for gw_id, port in self.ports.items():
            status = Client(f"http://127.0.0.1:{port}").get("/status")
            self.assertIsNone(status["release_id"])
            self.assertEqual(status["active_ruleset_id"], ruleset_id)

        # 业务面：登记后按新版规则改写别名并可查找。
        client_a = Client(f"http://127.0.0.1:{self.ports['gw-a']}")
        client_a.post(
            "/register",
            {"name": "svc-cli-v1", "endpoint": "10.2.3.4:80"},
        )
        self.assertEqual(
            client_a.get("/lookup?alias=cli")["endpoint"], "10.2.3.4:80"
        )


if __name__ == "__main__":
    unittest.main(verbosity=2)
