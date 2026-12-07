"""网关 HTTP 服务：对外暴露登记管理与发布控制接口。

所有请求都是本地 JSON over HTTP。写请求由进程内全局锁串行化，SQLite 自身也
以 WAL + 单连接保证持久化语义，进程崩溃后 WAL 重放即可恢复一致状态。
"""

from __future__ import annotations

import json
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs

from .rules import RuleValidationError
from .store_gw import GatewayStore, StoreError

ERROR_STATUS = {
    "BAD_REQUEST": 400,
    "BAD_RULESET": 400,
    "NOT_FOUND": 404,
    "NAME_TAKEN": 409,
    "ALIAS_CONFLICT": 409,
    "CONFLICT_BLOCKED": 409,
    "QUEUE_FULL": 409,
    "STALE_TERM": 410,
    "STALE_RELEASE": 410,
    "STATE": 409,
}


class GatewayServer:
    def __init__(self, db_path: str, gateway_id: str):
        self.gateway_id = gateway_id
        self.store = GatewayStore(db_path, gateway_id)
        self.httpd: ThreadingHTTPServer | None = None

    def shutdown(self) -> None:
        if self.httpd is not None:
            self.httpd.shutdown()
            self.httpd.server_close()
        self.store.close()


def build_handler(server: GatewayServer) -> type[BaseHTTPRequestHandler]:
    store = server.store

    class Handler(BaseHTTPRequestHandler):
        server_version = "gwpub-gateway/1.0"

        def log_message(self, fmt: str, *args) -> None:  # 静默常规访问日志
            pass

        def _send(self, status: int, body: dict) -> None:
            data = json.dumps(body, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def _read_json(self) -> dict:
            length = int(self.headers.get("Content-Length", "0"))
            if length <= 0:
                return {}
            raw = self.rfile.read(length)
            try:
                body = json.loads(raw.decode("utf-8"))
            except json.JSONDecodeError as exc:
                raise StoreError("BAD_REQUEST", f"请求体不是合法 JSON: {exc}")
            if not isinstance(body, dict):
                raise StoreError("BAD_REQUEST", "请求体必须是 JSON 对象")
            return body

        def _handle(self, fn):
            try:
                body = self._read_json()
                result = fn(body)
                self._send(200, {"ok": True, "data": result})
            except StoreError as exc:
                self._send(
                    ERROR_STATUS.get(exc.code, 500),
                    {"ok": False, "error": {"code": exc.code, "message": str(exc)}},
                )
            except RuleValidationError as exc:
                self._send(
                    400,
                    {
                        "ok": False,
                        "error": {"code": "BAD_RULESET", "message": str(exc)},
                    },
                )
            except Exception as exc:  # 防御性兜底，避免连接悬挂
                self._send(
                    500,
                    {
                        "ok": False,
                        "error": {"code": "INTERNAL", "message": repr(exc)},
                    },
                )

        def do_GET(self) -> None:  # noqa: N802
            parsed = urlparse(self.path)
            if parsed.path == "/status":
                self._handle(lambda _body: store.status())
            elif parsed.path == "/debug/counters":
                # GET 只读计数，POST 可携带 reset 清零。
                def fn(body):
                    if body.get("reset"):
                        store.reset_counters()
                    return store.get_counters()
                self._handle(fn)
            elif parsed.path == "/lookup":
                def fn(_body):
                    alias = (parse_qs(parsed.query).get("alias") or [""])[0]
                    if not alias:
                        raise StoreError("BAD_REQUEST", "缺少 alias 查询参数")
                    result = store.lookup(alias)
                    if result is None:
                        raise StoreError("NOT_FOUND", f"别名 {alias} 无登记")
                    return result
                self._handle(fn)
            else:
                self._send(404, {"ok": False, "error": {"code": "NOT_FOUND", "message": self.path}})

        def do_POST(self) -> None:  # noqa: N802
            def require(body: dict, *keys: str):
                for key in keys:
                    if key not in body or body[key] in (None, ""):
                        raise StoreError("BAD_REQUEST", f"缺少必填字段 {key}")

            def register_fn(b):
                require(b, "name", "endpoint")
                return store.register(b["name"], b["endpoint"])

            def rename_fn(b):
                require(b, "old_name", "new_name")
                return store.rename(b["old_name"], b["new_name"])

            def deregister_fn(b):
                require(b, "name")
                store.deregister(b["name"])
                return {}

            def prepare_fn(b):
                require(b, "term", "release_id", "ruleset_id", "rules")
                return store.prepare(
                    int(b["term"]), b["release_id"], b["ruleset_id"], b["rules"]
                )

            def switch_fn(b):
                require(b, "term", "release_id")
                return store.switch(int(b["term"]), b["release_id"])

            def rollback_fn(b):
                require(b, "term", "release_id")
                return store.rollback(int(b["term"]), b["release_id"])

            def finalize_fn(b):
                require(b, "term", "release_id")
                return store.finalize(int(b["term"]), b["release_id"])

            routes = {
                "/register": register_fn,
                "/rename": rename_fn,
                "/deregister": deregister_fn,
                "/admin/prepare": prepare_fn,
                "/admin/switch": switch_fn,
                "/admin/rollback": rollback_fn,
                "/admin/finalize": finalize_fn,
                "/debug/bulk-load": lambda b: (
                    require(b, "entries"),
                    {"loaded": store.bulk_load_fixture(b["entries"])},
                )[1],
                "/debug/counters": lambda b: (
                    store.reset_counters() if b.get("reset") else None,
                    store.get_counters(),
                )[1],
            }
            fn = routes.get(self.path)
            if fn is None:
                self._send(404, {"ok": False, "error": {"code": "NOT_FOUND", "message": self.path}})
                return
            self._handle(fn)

    return Handler


def serve(db_path: str, gateway_id: str, host: str, port: int) -> GatewayServer:
    server = GatewayServer(db_path, gateway_id)
    server.httpd = ThreadingHTTPServer((host, port), build_handler(server))
    return server


def main(argv: list[str]) -> int:
    import argparse

    parser = argparse.ArgumentParser(description="本地网关规则发布工具 - 网关进程")
    parser.add_argument("--gateway-id", required=True)
    parser.add_argument("--db", required=True, help="SQLite 数据库路径")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=0, help="0 表示由系统分配端口")
    parser.add_argument(
        "--print-port",
        action="store_true",
        help="启动后在首行打印实际监听端口，便于夹具捕获",
    )
    args = parser.parse_args(argv)

    server = serve(args.db, args.gateway_id, args.host, args.port)
    assert server.httpd is not None
    actual_host, actual_port = server.httpd.server_address
    if args.print_port:
        print(f"LISTENING {actual_host} {actual_port}", flush=True)
    try:
        server.httpd.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.shutdown()
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
