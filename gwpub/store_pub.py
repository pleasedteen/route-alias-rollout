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
    predecessor_id   TEXT,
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
# 发布级终态：前版进入其中之一后，排队后继才能接棒切换。
RELEASE_TERMINAL = {"rolled_back", "finalized"}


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
        # 老库迁移：补充后继发布所需的前版引用列。
        cols = {
            row["name"]
            for row in self.conn.execute("PRAGMA table_info(releases)")
        }
        if "predecessor_id" not in cols:
            self.conn.execute(
                "ALTER TABLE releases ADD COLUMN predecessor_id TEXT"
            )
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

    def _validate_batches(self, batches: list[list[str]]) -> None:
        known = {
            r["gateway_id"]
            for r in self.conn.execute("SELECT gateway_id FROM gateways")
        }
        seen: set[str] = set()
        for batch in batches:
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

    def _insert_release(
        self,
        ruleset_id: str,
        batches: list[list[str]],
        state: str,
        predecessor_id: str | None,
    ) -> str:
        seq = int(self._meta("next_release_seq")) + 1
        self._set_meta("next_release_seq", str(seq))
        release_id = f"rel_{seq:04d}"
        now = _utcnow()
        self.conn.execute("BEGIN IMMEDIATE")
        try:
            self.conn.execute(
                "INSERT INTO releases(id, ruleset_id, state, paused, "
                "predecessor_id, created_at, updated_at) "
                "VALUES(?, ?, ?, 0, ?, ?, ?)",
                (release_id, ruleset_id, state, predecessor_id, now, now),
            )
            for batch_no, batch in enumerate(batches, start=1):
                for gw in batch:
                    self.conn.execute(
                        "INSERT INTO release_gateways(release_id, gateway_id, "
                        "batch_no, state, blocked_reason, last_error, updated_at) "
                        "VALUES(?, ?, ?, 'idle', NULL, NULL, ?)",
                        (release_id, gw, batch_no, now),
                    )
            self._event(
                release_id,
                "create" if predecessor_id is None else "queue",
                f"ruleset={ruleset_id}"
                + (
                    f" predecessor={predecessor_id}"
                    if predecessor_id is not None
                    else ""
                ),
            )
            self.conn.execute("COMMIT")
        except Exception:
            self.conn.execute("ROLLBACK")
            raise
        return release_id

    def create_release(
        self, ruleset_id: str, batches: list[list[str]]
    ) -> str:
        self._ruleset_payload(ruleset_id)  # 不存在会抛 PublisherError
        self._validate_batches(batches)
        return self._insert_release(ruleset_id, batches, "running", None)

    def queue_successor(
        self, ruleset_id: str, batches: list[list[str]]
    ) -> str:
        """为进行中的发布排队一个后继发布（独立规则与批次，仅提前预备）。

        前版在所有网关完成收尾或回退前，后继只能预备；前版终结后后继
        接棒成为新的在途发布，按既定批次切换。
        """
        self._ruleset_payload(ruleset_id)
        active = self.get_active_release()
        if active is None:
            raise PublisherError("没有进行中的发布，无法排队后继发布")
        existing = self.get_queued_successor()
        if existing is not None:
            raise PublisherError(
                f"后继发布 {existing['id']} 已在排队，同一时刻只支持一个后继"
            )
        self._validate_batches(batches)
        return self._insert_release(ruleset_id, batches, "queued", active["id"])

    def get_active_release(self) -> sqlite3.Row | None:
        return self.conn.execute(
            "SELECT * FROM releases WHERE state IN ('running', 'awaiting_confirmation') "
            "ORDER BY created_at DESC LIMIT 1"
        ).fetchone()

    def get_queued_successor(self) -> sqlite3.Row | None:
        return self.conn.execute(
            "SELECT * FROM releases WHERE state='queued' "
            "ORDER BY created_at DESC LIMIT 1"
        ).fetchone()

    def _maybe_promote_successor(self) -> str | None:
        """前版已终结（或不存在）时，让排队后继接棒成为在途发布。"""
        if self.get_active_release() is not None:
            return None
        succ = self.get_queued_successor()
        if succ is None:
            return None
        self.conn.execute(
            "UPDATE releases SET state='running', updated_at=? WHERE id=?",
            (_utcnow(), succ["id"]),
        )
        self._event(
            succ["id"],
            "promote",
            f"前版 {succ['predecessor_id']} 已终结，后继接棒开始按批次切换",
        )
        return succ["id"]

    def set_paused(self, release_id: str, paused: bool) -> None:
        row = self.conn.execute(
            "SELECT state FROM releases WHERE id=?", (release_id,)
        ).fetchone()
        if row is None:
            raise PublisherError(f"发布 {release_id} 不存在")
        if row["state"] not in ("running", "awaiting_confirmation", "queued"):
            raise PublisherError(f"发布处于终态 {row['state']}，不能暂停/继续")
        self.conn.execute(
            "UPDATE releases SET paused=?, updated_at=? WHERE id=?",
            (1 if paused else 0, _utcnow(), release_id),
        )
        self._event(release_id, "pause" if paused else "resume", "operator action")

    # ------------------------------------------------------------ 状态对账核心

    @staticmethod
    def _conflict_reason(conflict: dict) -> str:
        return (
            f"新版别名冲突: 别名 {conflict['alias']} 被 {conflict['dup_count']}"
            f" 条登记（如 {conflict['sample_name']}）共用"
        )

    @staticmethod
    def _observe_to_state(gw_status: dict) -> tuple[str, str | None]:
        """把网关实际状态映射为发布器侧状态与阻塞原因。"""
        phase = gw_status.get("phase")
        if phase == "staged":
            if gw_status.get("conflict_count"):
                return (
                    "conflicted",
                    PublisherStore._conflict_reason(gw_status["conflicts"][0]),
                )
            return "staged", None
        if phase == "limbo":
            return "enabled", None
        if phase == "rolled_back":
            return "rolled_back", None
        # phase 为 None：网关空闲（无在途发布）。
        return "idle", None

    @staticmethod
    def _observe_successor(gw_status: dict, succ_id: str) -> tuple[str, str | None]:
        """观察网关上排队后继的预备状态（在途槽或后继槽都可能装着它）。"""
        if gw_status.get("release_id") == succ_id:
            # 前版已在此网关终结，后继已接棒成为在途发布。
            return PublisherStore._observe_to_state(gw_status)
        if gw_status.get("next_release_id") == succ_id:
            if gw_status.get("next_conflict_count"):
                return (
                    "conflicted",
                    PublisherStore._conflict_reason(gw_status["next_conflicts"][0]),
                )
            return "staged", None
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
        """依据各网关实际生效结果推进一次状态机，返回推进摘要。

        一次对账做两件事：推进在途发布（批次闸门、切换），并让排队后继在
        目标网关上提前预备（只预备，不切换）。前版终结后后继在同轮或下一轮
        对账接棒，之后按既定批次切换。
        """
        term = self._bump_term()
        actions: list[str] = []
        errors: list[str] = []
        result: dict = {"term": term, "active_release": None, "actions": actions}
        for _ in range(2):  # 前版本轮被判定终结时，同轮让后继接棒继续推进
            promoted = self._maybe_promote_successor()
            if promoted is not None:
                actions.append(f"{promoted}: 前版已终结，后继接棒")
            release = self.get_active_release()
            if release is None:
                break
            state = self._reconcile_active(term, release, actions, errors)
            result = {
                "term": term,
                "active_release": release["id"],
                "state": state,
                "actions": actions,
                "errors": errors,
            }
            if state not in RELEASE_TERMINAL:
                break
        self._reconcile_successor(term, actions, errors)
        succ = self.get_queued_successor()
        result["queued_successor"] = succ["id"] if succ is not None else None
        result["actions"] = actions
        result["errors"] = errors
        return result

    def _reconcile_active(
        self, term: int, release: sqlite3.Row, actions: list[str], errors: list[str]
    ) -> str:
        """推进在途发布一轮，返回其最新状态（含对账推断出的终态）。"""
        release_id = release["id"]
        rules = self._ruleset_payload(release["ruleset_id"])
        paused = bool(release["paused"])
        succ = self.get_queued_successor()
        succ_id = succ["id"] if succ is not None else None

        gw_rows = self.conn.execute(
            "SELECT * FROM release_gateways WHERE release_id=? "
            "ORDER BY batch_no, gateway_id",
            (release_id,),
        ).fetchall()
        for row in gw_rows:
            client = self._gw_client(row["gateway_id"])
            try:
                status = client.get("/status")
            except RemoteError as exc:
                errors.append(f"{row['gateway_id']}: 状态查询失败 {exc.code}")
                self._update_gw_row(
                    release_id, row["gateway_id"], row["state"],
                    row["blocked_reason"], f"状态查询失败: {exc}",
                )
                continue
            gw_release = status.get("release_id")
            if gw_release is not None and gw_release != release_id:
                if (
                    succ_id is not None
                    and gw_release == succ_id
                    and row["state"] != "idle"
                ):
                    # 该网关上前版曾推进、现已终结且后继已接棒：按实际生效
                    # 规则推断前版在此的终结方式（收尾=新版生效，回退=旧版）。
                    terminal = (
                        "finalized"
                        if status.get("active_ruleset_id") == release["ruleset_id"]
                        else "rolled_back"
                    )
                    self._update_gw_row(
                        release_id, row["gateway_id"], terminal, None, None
                    )
                else:
                    self._update_gw_row(
                        release_id, row["gateway_id"], "failed",
                        f"网关正在处理其他发布 {gw_release}", None,
                    )
                    errors.append(
                        f"{row['gateway_id']}: 被发布 {gw_release} 占用"
                    )
                continue
            state, reason = self._observe_to_state(status)
            self._update_gw_row(release_id, row["gateway_id"], state, reason, None)

        # 故障恢复：收尾/回退命令可能中途崩溃，这里按各网关实际状态补齐
        # 发布级终态；部分终结时停住不再推进，等值班人员重试终结命令。
        states = [
            r["state"]
            for r in self.conn.execute(
                "SELECT state FROM release_gateways WHERE release_id=?",
                (release_id,),
            ).fetchall()
        ]
        if states and all(s in RELEASE_TERMINAL for s in states):
            final = (
                "finalized"
                if all(s == "finalized" for s in states)
                else "rolled_back"
            )
            self.conn.execute(
                "UPDATE releases SET state=?, updated_at=? WHERE id=?",
                (final, _utcnow(), release_id),
            )
            self._event(release_id, final, "对账确认所有网关已终结")
            return final
        if any(s in RELEASE_TERMINAL for s in states):
            actions.append(
                f"{release_id}: 部分网关已终结，等待重试收尾/回退命令"
            )
            self._touch(release_id)
            return release["state"]

        if release["state"] == "awaiting_confirmation":
            # 等待值班人员显式收尾；发布器不擅自决定。
            self._touch(release_id)
            return "awaiting_confirmation"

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
            actions.append("全部网关已启用，进入待确认")
            return "awaiting_confirmation"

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
                if row["state"] in ("enabled", "rolled_back", "finalized"):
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
            actions.append("全部网关已启用，进入待确认")
            return "awaiting_confirmation"

        self._touch(release_id)
        return "running"

    def _reconcile_successor(
        self, term: int, actions: list[str], errors: list[str]
    ) -> None:
        """让排队后继在目标网关上提前预备（前版终结前只预备，不切换）。

        登记/改名/注销引起的冲突增减由网关增量维护，这里按最新观察持续
        反映到预备结果（state 与 blocked_reason）。
        """
        succ = self.get_queued_successor()
        if succ is None:
            return
        succ_id = succ["id"]
        if succ["paused"]:
            actions.append(f"{succ_id}: 已暂停，后继预备挂起")
            return
        rules = self._ruleset_payload(succ["ruleset_id"])
        # 前版仍需经过的网关（在其批次里且尚未终结）：后继不能抢先在空闲
        # 网关上占用在途槽，否则前版将无处可去。这些网关等前版到达（后继
        # 排入后继槽）或终结（后继直接在空槽预备）后再预备。
        blocked_by_predecessor: set[str] = set()
        active = self.get_active_release()
        if active is not None:
            for r in self.conn.execute(
                "SELECT gateway_id, state FROM release_gateways WHERE release_id=?",
                (active["id"],),
            ).fetchall():
                if r["state"] not in ("rolled_back", "finalized", "failed"):
                    blocked_by_predecessor.add(r["gateway_id"])
        rows = self.conn.execute(
            "SELECT * FROM release_gateways WHERE release_id=? "
            "ORDER BY batch_no, gateway_id",
            (succ_id,),
        ).fetchall()
        for row in rows:
            gw = row["gateway_id"]
            client = self._gw_client(gw)
            try:
                status = client.get("/status")
            except RemoteError as exc:
                errors.append(f"{gw}: 后继状态查询失败 {exc.code}")
                self._update_gw_row(
                    succ_id, gw, row["state"], row["blocked_reason"],
                    f"状态查询失败: {exc}",
                )
                continue
            state, reason = self._observe_successor(status, succ_id)
            if state == "idle":
                if (
                    status.get("release_id") is None
                    and status.get("next_release_id") is None
                    and gw in blocked_by_predecessor
                ):
                    # 网关完全空闲但前版尚未到达：本轮先不预备，保持排队。
                    continue
                # 网关上还没有该后继：下发预备（网关按空位放入在途槽或
                # 后继槽；预备不改变生效规则，前版校验不受影响）。
                try:
                    resp = client.post(
                        "/admin/prepare",
                        {
                            "term": term,
                            "release_id": succ_id,
                            "ruleset_id": succ["ruleset_id"],
                            "rules": rules,
                        },
                    )
                except RemoteError as exc:
                    errors.append(f"{gw}: 后继预备失败 {exc.code}")
                    self._update_gw_row(succ_id, gw, "idle", None, str(exc))
                    continue
                state, reason = self._observe_successor(resp, succ_id)
                actions.append(f"{gw}: 后继 {succ_id} 预备已下发（{state}）")
            self._update_gw_row(succ_id, gw, state, reason, None)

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
        result = {"term": term, "release_id": release_id, "actions": actions,
                  "errors": errors,
                  "state": "rolled_back" if not errors else "running"}
        if not errors:
            promoted = self._maybe_promote_successor()
            if promoted is not None:
                result["successor_promoted"] = promoted
                actions.append(f"{promoted}: 前版已回退，后继接棒")
        return result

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
        result = {"term": term, "release_id": release_id, "actions": actions,
                  "errors": errors,
                  "state": "finalized" if not errors else "awaiting_confirmation"}
        if not errors:
            promoted = self._maybe_promote_successor()
            if promoted is not None:
                result["successor_promoted"] = promoted
                actions.append(f"{promoted}: 前版已收尾，后继接棒")
        return result

    # ------------------------------------------------------------------- 展示

    def status_report(self) -> dict:
        release = self.get_active_release()
        report: dict = {
            "term": int(self._meta("term")),
            "gateways": self.list_gateways(),
            "active_release": None,
            "queued_successor": None,
        }
        if release is None:
            last = self.conn.execute(
                "SELECT * FROM releases WHERE state != 'queued' "
                "ORDER BY created_at DESC LIMIT 1"
            ).fetchone()
            if last is not None:
                report["last_release"] = self._release_detail(dict(last))
        else:
            report["active_release"] = self._release_detail(dict(release))
        succ = self.get_queued_successor()
        if succ is not None:
            report["queued_successor"] = self._successor_detail(
                dict(succ), predecessor=release
            )
        return report

    def _successor_detail(
        self, succ: dict, predecessor: sqlite3.Row | None
    ) -> dict:
        """排队后继的展示详情：预备结果、冲突与切换资格。

        切换资格 = 前版已在所有网关收尾或回退 + 全部目标网关完成预备 +
        预备无冲突。资格完全由落库状态计算，发布器重启后原样恢复。
        """
        detail = self._release_detail(succ)
        reasons: list[str] = []
        if predecessor is not None:
            reasons.append(
                f"前版 {predecessor['id']} 尚未在所有网关收尾或回退"
            )
        for batch in detail["batches"]:
            for gw in batch["gateways"]:
                if gw["state"] == "conflicted":
                    reasons.append(f"{gw['gateway_id']}: {gw['blocked_reason']}")
                elif gw["state"] == "idle":
                    reasons.append(f"{gw['gateway_id']}: 尚未完成预备")
                elif gw["state"] == "failed":
                    reasons.append(
                        f"{gw['gateway_id']}: 预备失败 "
                        f"{gw['last_error'] or gw['blocked_reason']}"
                    )
        detail["switch_eligible"] = not reasons
        detail["ineligible_reasons"] = reasons
        return detail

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
