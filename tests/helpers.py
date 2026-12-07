"""测试夹具：管理真实网关子进程与临时数据目录。

网关以 ``python3 -I`` 子进程运行，数据落在每个测试独立的临时目录里；
发布器与网关各自独立 kill/重启，用于验证持久化与 fencing 语义。
"""

from __future__ import annotations

import os
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path

from gwpub.http_client import Client, RemoteError

ROOT = Path(__file__).resolve().parents[1]

# 全局端口游标：避免 free_port() 释放后端口被本进程其他夹具复用，
# 导致新网关请求落到前一个测试残留（或正在关闭）的监听套接字上。
_port_lock = threading.Lock()
_port_cursor = 20000


def free_port() -> int:
    global _port_cursor
    with _port_lock:
        while True:
            _port_cursor += 1
            candidate = _port_cursor
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
                try:
                    sock.bind(("127.0.0.1", candidate))
                except OSError:
                    continue
            return candidate


class GatewayProcess:
    def __init__(self, workdir: Path, gateway_id: str, port: int):
        self.workdir = workdir
        self.gateway_id = gateway_id
        self.port = port
        self.db_path = workdir / f"{gateway_id}.db"
        self.proc: subprocess.Popen | None = None

    def start(self) -> str:
        log = open(self.workdir / f"{self.gateway_id}.log", "a", encoding="utf-8")
        self.proc = subprocess.Popen(
            [
                sys.executable, "-I", "-c",
                "import sys; sys.path.insert(0, %r); "
                "from gwpub.server_gw import main; sys.exit(main(sys.argv[1:]))"
                % str(ROOT),
                "--gateway-id", self.gateway_id,
                "--db", str(self.db_path),
                "--host", "127.0.0.1",
                "--port", str(self.port),
            ],
            stdout=log,
            stderr=subprocess.STDOUT,
            cwd=str(self.workdir),
        )
        url = f"http://127.0.0.1:{self.port}"
        client = Client(url, timeout=2.0, retries=40)
        client.get("/status")  # 等待监听就绪
        return url

    def stop(self, kill: bool = False) -> None:
        if self.proc is None:
            return
        if kill:
            self.proc.kill()
        else:
            self.proc.terminate()
        try:
            self.proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            self.proc.kill()
            self.proc.wait(timeout=10)
        self.proc = None

    def restart(self) -> str:
        self.stop(kill=True)
        return self.start()

    @property
    def client(self) -> Client:
        return Client(f"http://127.0.0.1:{self.port}", timeout=5.0, retries=3)


class GatewayClusterTest(unittest.TestCase):
    gateway_ids: tuple[str, ...] = ("gw-a", "gw-b", "gw-c")

    def setUp(self) -> None:
        self.tmpdir = Path(tempfile.mkdtemp(prefix="gwpub-test-"))
        self.gateways: dict[str, GatewayProcess] = {}
        for gw_id in self.gateway_ids:
            gw = GatewayProcess(self.tmpdir, gw_id, free_port())
            gw.start()
            self.gateways[gw_id] = gw
        self.pub_db = str(self.tmpdir / "publisher.db")

    def tearDown(self) -> None:
        for gw in self.gateways.values():
            gw.stop()

    def gw(self, gateway_id: str) -> GatewayProcess:
        return self.gateways[gateway_id]

    def bulk_load(self, gateway_id: str, entries: list[dict]) -> None:
        # 每批 1000 条，避免单次 HTTP 请求体过大。
        client = self.gw(gateway_id).client
        for i in range(0, len(entries), 1000):
            client.post("/debug/bulk-load", {"entries": entries[i : i + 1000]})

    def register(self, gateway_id: str, name: str, endpoint: str) -> dict:
        return self.gw(gateway_id).client.post(
            "/register", {"name": name, "endpoint": endpoint}
        )

    def assert_remote_code(self, exc_cm, code: str) -> None:
        self.assertIsInstance(exc_cm.exception, RemoteError)
        self.assertEqual(exc_cm.exception.code, code)
