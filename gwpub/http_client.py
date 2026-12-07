"""极简 JSON HTTP 客户端，仅依赖标准库，带连接失败重试。"""

from __future__ import annotations

import json
import time
import urllib.error
import urllib.request
from dataclasses import dataclass


class RemoteError(Exception):
    def __init__(self, code: str, message: str, status: int):
        super().__init__(f"[{code}] {message}")
        self.code = code
        self.message = message
        self.status = status


@dataclass
class Client:
    base_url: str
    timeout: float = 5.0
    retries: int = 0  # 连接被拒时的重试次数（用于等待网关重启完成）

    def request(self, method: str, path: str, body: dict | None = None) -> dict:
        url = self.base_url.rstrip("/") + path
        data = None
        headers = {"Content-Type": "application/json; charset=utf-8"}
        if body is not None:
            data = json.dumps(body, ensure_ascii=False).encode("utf-8")
        last_error: Exception | None = None
        for attempt in range(self.retries + 1):
            req = urllib.request.Request(url, data=data, headers=headers, method=method)
            try:
                with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                    payload = json.loads(resp.read().decode("utf-8"))
                if not payload.get("ok"):
                    err = payload["error"]
                    raise RemoteError(err["code"], err["message"], resp.status)
                return payload["data"]
            except urllib.error.HTTPError as exc:
                payload = json.loads(exc.read().decode("utf-8"))
                err = payload.get("error", {"code": "HTTP", "message": str(exc)})
                raise RemoteError(err["code"], err["message"], exc.code) from exc
            except (urllib.error.URLError, ConnectionError, TimeoutError) as exc:
                last_error = exc
                if attempt >= self.retries:
                    break
                time.sleep(0.15 * (attempt + 1))
        raise RemoteError("UNREACHABLE", f"无法连接 {url}: {last_error}", 0)

    def get(self, path: str) -> dict:
        return self.request("GET", path)

    def post(self, path: str, body: dict) -> dict:
        return self.request("POST", path, body)
