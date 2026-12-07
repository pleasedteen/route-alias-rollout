"""发布器本地存储（嵌入式 SQLite）与发布状态机。

发布器自身无状态进程：每次 CLI 调用打开同一个 SQLite 库，先把单调递增的
``term`` 加一并持久化，再依据各网关的**实际生效结果**推进状态机。因此发布器
随时可以被 kill -9 并由新的进程（同一台机器上的新值班操作）接手。

term（纪元）fencing
===================
* term 只增不减，每个发布器进程启动时先持久化 term+1；
* 网关侧记录见过的最大 term，旧 term 的迟到操作被拒绝（HTTP 410）；
* 网关一旦接受新 term 的继续/回退决定，旧发布进程重放的命令无法再改变状态，
  网关重启后该判断依然成立（max_term 已落库）。
"""

from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

from .http_client import Client, RemoteError
from .rules import RuleValidationError, compile_rules

SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS rulesets (
    ruleset_id   TEXT PRIMARY KEY,
    payload_json TEXT NOT NULL,
    created_at   TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS gateways (
    gateway_id TEXT PRIMARY KEY,
    base_url   TEXT NOT NULL,
    created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS releases (
    id               TEXT PRIMARY KEY,
    ruleset_id       TEXT NOT NULL,
    state            TEXT NOT NULL,
    paused           INTEGER NOT NULL DEFAULT 0,
    created_at       TEXT NOT NULL,
    updated_at       TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS release_gateways (
    release_id   TEXT NOT NULL,
    gateway_id   TEXT NOT NULL,
    batch_no     INTEGER NOT NULL,
    state        TEXT NOT NULL,
    blocked_reason TEXT,
    last_error   TEXT,
    updated_at   TEXT NOT NULL,
    PRIMARY KEY (release_id, gateway_id)
);
CREATE TABLE IF NOT EXISTS release_events (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    ts         TEXT NOT NULL,
    release_id TEXT NOT NULL,
    kind       TEXT NOT NULL,
    detail     TEXT NOT NULL
);
"""

# 网关状态 -> 发布器侧状态
# idle/staged/conflicted/switching/enabled/rolled_back/finalized/failed
TERMINAL_STATES = {"rolled_back", "finalized", "failed"}


def _utcnow() -> str:
    return datetime.now(timezone.utc).isoformat()


class PublisherError(Exception):
    pass


class PublisherStore:
    def __init__(self, db_path: str | Path):
        self.db_path = str(db_path)
        Path(self.db_path).parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(self.db_path, isolation_level=None)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA foreign_keys=ON")
        self.conn.executescript(SCHEMA)
        if self._meta("term") is None:
            self._set_meta("term", "0")
            self._set_meta("next_release_seq", "0")

    def close(self) -> None:
        self.conn.close()

    # ------------------------------------------------------------------ 基础

    def _meta(self, key: str) -> str | None:
        row = self.conn.execute(
            "SELECT value FROM meta WHERE key=?", (key,)
        ).fetchone()
        return row["value"] if row else None

    def _set_meta(self, key: str, value: str) -> None:
        self.conn.execute(
            "INSERT INTO meta(key, value) VALUES(?, ?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (key, value),
        )

    def _bump_term(self) -> int:
        """进程接手：term 单调加一并立即落库后再使用。"""
        term = int(self._meta("term")) + 1
        self._set_meta("term", str(term))
        return term

    def _event(self, release_id: str, kind: str, detail: str) -> None:
        self.conn.execute(
            "INSERT INTO release_events(ts, release_id, kind, detail) "
            "VALUES(?, ?, ?, ?)",
            (_utcnow(), release_id, kind, detail),
        )

    def _gw_client(self, gateway_id: str) -> Client:
        row = self.conn.execute(
            "SELECT base_url FROM gateways WHERE gateway_id=?", (gateway_id,)
        ).fetchone()
        if row is None:
            raise PublisherError(f"未登记的网关 {gateway_id}")
        return Client(row["base_url"], timeout=5.0, retries=2)

    # ------------------------------------------------------------- 规则/网关

    def add_ruleset(self, payload: list[dict]) -> str:
        try:
            ruleset = compile_rules(payload)
        except RuleValidationError as exc:
            raise PublisherError(str(exc)) from exc
        self.conn.execute(
            "INSERT OR IGNORE INTO rulesets(ruleset_id, payload_json, created_at) "
            "VALUES(?, ?, ?)",
            (ruleset.ruleset_id, json.dumps(payload, ensure_ascii=False), _utcnow()),
        )
        return ruleset.ruleset_id

    def _ruleset_payload(self, ruleset_id: str) -> list[dict]:
        row = self.conn.execute(
            "SELECT payload_json FROM rulesets WHERE ruleset_id=?", (ruleset_id,)
        ).fetchone()
        if row is None:
            raise PublisherError(f"规则集 {ruleset_id} 不存在")
        return json.loads(row["payload_json"])

    def add_gateway(self, gateway_id: str, base_url: str) -> None:
        self.conn.execute(
            "INSERT INTO gateways(gateway_id, base_url, created_at) VALUES(?, ?, ?) "
            "ON CONFLICT(gateway_id) DO UPDATE SET base_url=excluded.base_url",
            (gateway_id, base_url.rstrip("/"), _utcnow()),
        )

    def list_gateways(self) -> list[dict]:
        return [dict(r) for r in self.conn.execute(
            "SELECT gateway_id, base_url FROM gateways ORDER BY gateway_id"
        )]

    # ----------------------------------------------------------- 发布生命周期

    def create_release(
        self, ruleset_id: str, batches: list[list[str]]
    ) -> str:
        self._ruleset_payload(ruleset_id)  # 不存在会抛 PublisherError
        seq = int(self._meta("next_release_seq")) + 1
        self._set_meta("next_release_seq", str(seq))
        release_id = f"rel_{seq:04d}"
        known = {
            r["gateway_id"]
            for r in self.conn.execute("SELECT gateway_id FROM gateways")
        }
        seen: set[str] = set()
        for batch_no, batch in enumerate(batches, start=1):
            if not batch:
                raise PublisherError("批次不能为空")
            for gw in batch:
                if gw not in known:
                    raise PublisherError(f"网关 {gw} 尚未登记")
                if gw in seen:
                    raise PublisherError(f"网关 {gw} 在多个批次中重复出现")
                seen.add(gw)
        if not seen:
            raise PublisherError("至少要选择一个网关")
        now = _utcnow()
        self.conn.execute("BEGIN IMMEDIATE")
        try:
            self.conn.execute(
                "INSERT INTO releases(id, ruleset_id, state, paused, created_at, "
                "updated_at) VALUES(?, ?, 'running', 0, ?, ?)",
                (release_id, ruleset_id, now, now),
            )
            for batch_no, batch in enumerate(batches, start=1):
                for gw in batch:
                    self.conn.execute(
                        "INSERT INTO release_gateways(release_id, gateway_id, "
                        "batch_no, state, blocked_reason, last_error, updated_at) "
                        "VALUES(?, ?, ?, 'idle', NULL, NULL, ?)",
                        (release_id, gw, batch_no, now),
                    )
            self._event(release_id, "create", f"ruleset={ruleset_id}")
            self.conn.execute("COMMIT")
        except Exception:
            self.conn.execute("ROLLBACK")
            raise
        return release_id

    def get_active_release(self) -> sqlite3.Row | None:
        return self.conn.execute(
            "SELECT * FROM releases WHERE state IN ('running', 'awaiting_confirmation') "
            "ORDER BY created_at DESC LIMIT 1"
        ).fetchone()

    def set_paused(self, release_id: str, paused: bool) -> None:
        row = self.conn.execute(
            "SELECT state FROM releases WHERE id=?", (release_id,)
        ).fetchone()
        if row is None:
            raise PublisherError(f"发布 {release_id} 不存在")
        if row["state"] not in ("running", "awaiting_confirmation"):
            raise PublisherError(f"发布处于终态 {row['state']}，不能暂停/继续")
        self.conn.execute(
            "UPDATE releases SET paused=?, updated_at=? WHERE id=?",
            (1 if paused else 0, _utcnow(), release_id),
        )
        self._event(release_id, "pause" if paused else "resume", "operator action")

    # ------------------------------------------------------------ 状态对账核心

    @staticmethod
    def _observe_to_state(gw_status: dict) -> tuple[str, str | None]:
        """把网关实际状态映射为发布器侧状态与阻塞原因。"""
        phase = gw_status.get("phase")
        if phase == "staged":
            if gw_status.get("conflict_count"):
                c = gw_status["conflicts"][0]
                return (
                    "conflicted",
                    f"新版别名冲突: 别名 {c['alias']} 被 {c['dup_count']} 条登记"
                    f"（如 {c['sample_name']}）共用",
                )
            return "staged", None
        if phase == "limbo":
            return "enabled", None
        if phase == "rolled_back":
            return "rolled_back", None
        # phase 为 None：网关空闲（无在途发布）。
        return "idle", None

    def _update_gw_row(
        self,
        release_id: str,
        gateway_id: str,
        state: str,
        blocked_reason: str | None,
        last_error: str | None,
    ) -> None:
        self.conn.execute(
            "UPDATE release_gateways SET state=?, blocked_reason=?, last_error=?, "
            "updated_at=? WHERE release_id=? AND gateway_id=?",
            (state, blocked_reason, last_error, _utcnow(), release_id, gateway_id),
        )

    def reconcile(self) -> dict:
        """依据各网关实际生效结果推进一次状态机，返回推进摘要。"""
        term = self._bump_term()
        release = self.get_active_release()
        if release is None:
            return {"term": term, "active_release": None, "actions": []}
        release_id = release["id"]
        rules = self._ruleset_payload(release["ruleset_id"])
        paused = bool(release["paused"])
        actions: list[str] = []
        errors: list[str] = []

        gw_rows = self.conn.execute(
            "SELECT * FROM release_gateways WHERE release_id=? "
            "ORDER BY batch_no, gateway_id",
            (release_id,),
        ).fetchall()
        observed: dict[str, dict] = {}
        for row in gw_rows:
            client = self._gw_client(row["gateway_id"])
            try:
                status = client.get("/status")
                observed[row["gateway_id"]] = status
                state, reason = self._observe_to_state(status)
                self._update_gw_row(release_id, row["gateway_id"], state, reason, None)
            except RemoteError as exc:
                errors.append(f"{row['gateway_id']}: 状态查询失败 {exc.code}")
                self._update_gw_row(
                    release_id, row["gateway_id"], row["state"],
                    row["blocked_reason"], f"状态查询失败: {exc}",
                )

        if release["state"] == "awaiting_confirmation":
            # 等待值班人员显式收尾；发布器不擅自决定。
            self._touch(release_id)
            return {
                "term": term,
                "active_release": release_id,
                "state": "awaiting_confirmation",
                "actions": actions,
                "errors": errors,
            }

        # 批次闸门：只有最早未完成批次的网关可被推进。
        def earliest_open_batch(rows) -> int | None:
            batches: dict[int, list] = {}
            for r in rows:
                batches.setdefault(r["batch_no"], []).append(r)
            for batch_no in sorted(batches):
                if any(r["state"] != "enabled" for r in batches[batch_no]):
                    return batch_no
            return None

        # 单次对账只推进“调用开始时”最早的未完成批次：批内可多趟收敛
        # （prepare->staged->switch），但本批全部实际启用前绝不触碰下一批。
        initial_rows = self.conn.execute(
            "SELECT * FROM release_gateways WHERE release_id=?",
            (release_id,),
        ).fetchall()
        target_batch = earliest_open_batch(initial_rows)
        if target_batch is None:
            self.conn.execute(
                "UPDATE releases SET state='awaiting_confirmation', "
                "updated_at=? WHERE id=?",
                (_utcnow(), release_id),
            )
            self._event(
                release_id, "all_enabled", "所有批次实际启用，等待确认收尾"
            )
            return {
                "term": term,
                "active_release": release_id,
                "state": "awaiting_confirmation",
                "actions": actions + ["全部网关已启用，进入待确认"],
                "errors": errors,
            }

        # 单轮对账内多趟收敛：每趟只处理一个网关动作并立即落库，下一趟重新
        # 读取全部行后再决定目标批次与动作，避免同趟内用过时状态跳过网关。
        # target_batch 在本调用内固定：本批全部实际启用前绝不触碰下一批。
        for _pass in range(24):
            gw_rows = self.conn.execute(
                "SELECT * FROM release_gateways WHERE release_id=? "
                "ORDER BY batch_no, gateway_id",
                (release_id,),
            ).fetchall()
            target_rows = [r for r in gw_rows if r["batch_no"] == target_batch]
            if all(r["state"] == "enabled" for r in target_rows):
                break  # 目标批次全部启用，本调用结束，下一批留给下次对账。

            progressed = False
            for row in target_rows:
                gw = row["gateway_id"]
                if row["state"] == "enabled":
                    continue  # 已完成的网关跳过，未完成的网关继续推进。
                client = self._gw_client(gw)
                try:
                    status = client.get("/status")
                except RemoteError as exc:
                    errors.append(f"{gw}: 状态查询失败 {exc.code}")
                    self._update_gw_row(
                        release_id, gw, row["state"], row["blocked_reason"],
                        f"状态查询失败: {exc}",
                    )
                    continue
                state, reason = self._observe_to_state(status)
                phase = status.get("phase")
                gw_release = status.get("release_id")

                if gw_release != release_id or phase is None:
                    if gw_release is not None and gw_release != release_id:
                        self._update_gw_row(
                            release_id, gw, "failed",
                            f"网关正在处理其他发布 {gw_release}", None,
                        )
                        errors.append(f"{gw}: 被发布 {gw_release} 占用")
                        continue
                    # 网关空闲：下发预备（暂停期间允许预备，预备不改生效规则）。
                    try:
                        client.post(
                            "/admin/prepare",
                            {
                                "term": term,
                                "release_id": release_id,
                                "ruleset_id": release["ruleset_id"],
                                "rules": rules,
                            },
                        )
                    except RemoteError as exc:
                        errors.append(f"{gw}: prepare 失败 {exc.code}")
                        self._update_gw_row(
                            release_id, gw, "idle", None, str(exc)
                        )
                        continue
                    actions.append(f"{gw}: prepare 已下发")
                    self._update_gw_row(release_id, gw, "staged", None, None)
                    progressed = True
                    break  # 本趟动作完成，下趟重新评估。

                if phase == "staged":
                    if state == "conflicted":
                        self._update_gw_row(release_id, gw, "conflicted", reason, None)
                        continue
                    if paused:
                        self._update_gw_row(
                            release_id, gw, "staged",
                            "发布已暂停：预备完成，停止下发切换", None,
                        )
                        actions.append(f"{gw}: 暂停中，切换挂起")
                        continue
                    try:
                        client.post(
                            "/admin/switch",
                            {"term": term, "release_id": release_id},
                        )
                    except RemoteError as exc:
                        errors.append(f"{gw}: switch 失败 {exc.code} {exc.message}")
                        self._update_gw_row(
                            release_id, gw, "staged", reason, str(exc)
                        )
                        continue
                    actions.append(f"{gw}: switch 已下发并生效")
                    self._update_gw_row(release_id, gw, "enabled", None, None)
                    progressed = True
                    break  # 本趟动作完成，下趟重新评估。
                elif phase == "limbo":
                    self._update_gw_row(release_id, gw, "enabled", None, None)
                    if row["state"] != "enabled":
                        progressed = True
                        break

            if not progressed:
                break

        # 收敛结束后：若全部批次的网关都已实际启用，翻到待确认状态。
        final_rows = self.conn.execute(
            "SELECT state FROM release_gateways WHERE release_id=?",
            (release_id,),
        ).fetchall()
        if final_rows and all(r["state"] == "enabled" for r in final_rows):
            self.conn.execute(
                "UPDATE releases SET state='awaiting_confirmation', updated_at=? "
                "WHERE id=?",
                (_utcnow(), release_id),
            )
            self._event(
                release_id, "all_enabled", "所有批次实际启用，等待确认收尾"
            )
            self._touch(release_id)
            return {
                "term": term,
                "active_release": release_id,
                "state": "awaiting_confirmation",
                "actions": actions + ["全部网关已启用，进入待确认"],
                "errors": errors,
            }

        self._touch(release_id)
        return {
            "term": term,
            "active_release": release_id,
            "state": "running",
            "actions": actions,
            "errors": errors,
        }

    def _touch(self, release_id: str) -> None:
        self.conn.execute(
            "UPDATE releases SET updated_at=? WHERE id=?", (_utcnow(), release_id)
        )

    # ------------------------------------------------------- 回退 / 确认收尾

    def rollback_release(self, release_id: str) -> dict:
        term = self._bump_term()
        row = self.conn.execute(
            "SELECT * FROM releases WHERE id=?", (release_id,)
        ).fetchone()
        if row is None:
            raise PublisherError(f"发布 {release_id} 不存在")
        if row["state"] not in ("running", "awaiting_confirmation"):
            raise PublisherError(f"发布处于终态 {row['state']}，不能回退")
        actions, errors = [], []
        for gw_row in self.conn.execute(
            "SELECT * FROM release_gateways WHERE release_id=? "
            "ORDER BY batch_no, gateway_id",
            (release_id,),
        ):
            client = self._gw_client(gw_row["gateway_id"])
            try:
                status = client.get("/status")
                if status.get("release_id") != release_id:
                    actions.append(f"{gw_row['gateway_id']}: 无该发布在途，跳过")
                    continue
                client.post(
                    "/admin/rollback",
                    {"term": term, "release_id": release_id},
                )
                actions.append(f"{gw_row['gateway_id']}: 已回退到发布前规则")
                self._update_gw_row(
                    release_id, gw_row["gateway_id"], "rolled_back", None, None
                )
            except RemoteError as exc:
                if exc.code in ("STALE_TERM", "STALE_RELEASE"):
                    actions.append(
                        f"{gw_row['gateway_id']}: {exc.message}（视为已终结）"
                    )
                else:
                    errors.append(f"{gw_row['gateway_id']}: {exc}")
                    self._update_gw_row(
                        release_id, gw_row["gateway_id"], gw_row["state"],
                        gw_row["blocked_reason"], str(exc),
                    )
        if not errors:
            self.conn.execute(
                "UPDATE releases SET state='rolled_back', updated_at=? WHERE id=?",
                (_utcnow(), release_id),
            )
            self._event(release_id, "rollback", "operator rollback completed")
        self._touch(release_id)
        return {"term": term, "release_id": release_id, "actions": actions,
                "errors": errors, "state": "rolled_back" if not errors else "running"}

    def finalize_release(self, release_id: str) -> dict:
        term = self._bump_term()
        row = self.conn.execute(
            "SELECT * FROM releases WHERE id=?", (release_id,)
        ).fetchone()
        if row is None:
            raise PublisherError(f"发布 {release_id} 不存在")
        if row["state"] != "awaiting_confirmation":
            raise PublisherError(
                "只有所有网关实际启用新版后才能确认收尾"
            )
        actions, errors = [], []
        for gw_row in self.conn.execute(
            "SELECT * FROM release_gateways WHERE release_id=?", (release_id,)
        ):
            client = self._gw_client(gw_row["gateway_id"])
            try:
                status = client.get("/status")
                if status.get("release_id") != release_id:
                    actions.append(f"{gw_row['gateway_id']}: 已收尾，跳过")
                    continue
                client.post(
                    "/admin/finalize",
                    {"term": term, "release_id": release_id},
                )
                actions.append(f"{gw_row['gateway_id']}: 收尾完成")
                self._update_gw_row(
                    release_id, gw_row["gateway_id"], "finalized", None, None
                )
            except RemoteError as exc:
                if exc.code in ("STALE_TERM", "STALE_RELEASE"):
                    actions.append(f"{gw_row['gateway_id']}: {exc.message}")
                else:
                    errors.append(f"{gw_row['gateway_id']}: {exc}")
        if not errors:
            self.conn.execute(
                "UPDATE releases SET state='finalized', updated_at=? WHERE id=?",
                (_utcnow(), release_id),
            )
            self._event(release_id, "finalize", "operator confirmation completed")
        self._touch(release_id)
        return {"term": term, "release_id": release_id, "actions": actions,
                "errors": errors, "state": "finalized" if not errors else "awaiting_confirmation"}

    # ------------------------------------------------------------------- 展示

    def status_report(self) -> dict:
        release = self.get_active_release()
        report: dict = {
            "term": int(self._meta("term")),
            "gateways": self.list_gateways(),
            "active_release": None,
        }
        if release is None:
            last = self.conn.execute(
                "SELECT * FROM releases ORDER BY created_at DESC LIMIT 1"
            ).fetchone()
            if last is not None:
                report["last_release"] = self._release_detail(dict(last))
            return report
        detail = self._release_detail(dict(release))
        report["active_release"] = detail
        return report

    def _release_detail(self, release: dict) -> dict:
        rows = self.conn.execute(
            "SELECT * FROM release_gateways WHERE release_id=? "
            "ORDER BY batch_no, gateway_id",
            (release["id"],),
        ).fetchall()
        batches: dict[int, list] = {}
        for r in rows:
            batches.setdefault(r["batch_no"], []).append(
                {
                    "gateway_id": r["gateway_id"],
                    "state": r["state"],
                    "blocked_reason": r["blocked_reason"],
                    "last_error": r["last_error"],
                }
            )
        release["batches"] = [
            {"batch_no": no, "gateways": batches[no]} for no in sorted(batches)
        ]
        return release
