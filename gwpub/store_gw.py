"""网关本地存储（嵌入式 SQLite）。

每个网关持有一个独立的 SQLite 数据库，进程重启后状态完整恢复。

关键设计——双作用域派生别名
==========================
每条登记在 ``derived_aliases`` 中按 *作用域(scope)* 保存其派生别名：

* ``active`` 作用域（名字固定）始终对应网关当前生效规则集；
* 发布预备时为该发布建立 ``rel_<release_id>`` 作用域，按新版规则预演别名。

预备期间登记变更同时维护两个作用域，因此：

* 最终切换 = 把 ``meta.active_scope`` 一行改指向发布作用域，**不触碰任何登记**；
* 回退     = 把该行改回原作用域，同样是常数行操作，登记变更全部保留；
* 查找     = 在生效作用域上走 ``(scope, alias)`` 唯一索引，常数次索引探测。

``scope_conflicts`` 增量维护发布作用域内的别名冲突，使切换前的冲突闸门也是
常数次查询。热路径上每条操作实际处理的登记/派生记录数与总登记量无关。

后继发布（排队接棒）
==================
网关最多同时持有**一个在途发布**（``release_id``）和**一个排队后继**
（``next_release_id``，同样建立 ``rel_<id>`` 预备作用域）：

* 前版收尾或回退前，后继只能预备：其新版别名冲突只记账、不拒绝登记，
  登记仍按前版当前阶段（staged/limbo）校验；
* 登记/改名/注销同时维护后继预备作用域与其冲突表，预备结果持续反映变更；
* 前版在网关侧终结（finalize/rollback）的同一事务里，后继自动接棒成为
  在途发布，``pre_scope`` 记为**接棒时实际生效的作用域**——后继回退即恢复
  该网关接棒时的版本，已接受的登记变更全部保留；
* 接棒后切换仍是 ``active_scope`` 指针翻转，常数行操作。
"""

from __future__ import annotations

import json
import sqlite3
import threading
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

from .rules import Ruleset, compile_rules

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
CREATE TABLE IF NOT EXISTS scope_rulesets (
    scope      TEXT PRIMARY KEY,
    ruleset_id TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS registrations (
    name       TEXT PRIMARY KEY,
    endpoint   TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS derived_aliases (
    scope TEXT NOT NULL,
    name  TEXT NOT NULL,
    alias TEXT NOT NULL,
    PRIMARY KEY (scope, name)
);
CREATE INDEX IF NOT EXISTS idx_derived_scope_alias
    ON derived_aliases(scope, alias);
CREATE TABLE IF NOT EXISTS scope_conflicts (
    scope       TEXT NOT NULL,
    alias       TEXT NOT NULL,
    dup_count   INTEGER NOT NULL,
    sample_name TEXT NOT NULL,
    PRIMARY KEY (scope, alias)
);
CREATE TABLE IF NOT EXISTS events (
    id     INTEGER PRIMARY KEY AUTOINCREMENT,
    ts     TEXT NOT NULL,
    kind   TEXT NOT NULL,
    detail TEXT NOT NULL
);
"""

ACTIVE_SCOPE = "active"


class StoreError(Exception):
    """带稳定错误码的存储层异常，HTTP 层据此映射状态码。"""

    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code


def _utcnow() -> str:
    return datetime.now(timezone.utc).isoformat()


class GatewayStore:
    def __init__(self, db_path: str | Path, gateway_id: str):
        self.gateway_id = gateway_id
        self.db_path = str(db_path)
        Path(self.db_path).parent.mkdir(parents=True, exist_ok=True)
        self.lock = threading.RLock()
        self.conn = sqlite3.connect(
            self.db_path, check_same_thread=False, isolation_level=None
        )
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA foreign_keys=ON")
        self.conn.execute("PRAGMA synchronous=FULL")
        self.conn.executescript(SCHEMA)
        # 热路径处理记录计数（测试桩）：仅统计登记/派生/冲突记录的实际处理量，
        # meta 行与规则集行不计入。
        self.counters: dict[str, int] = defaultdict(int)
        self._ruleset_cache: dict[str, Ruleset] = {}
        self._bootstrap(gateway_id)
        self._load_rulesets()

    # ------------------------------------------------------------------ 基础

    def _bootstrap(self, gateway_id: str) -> None:
        with self.lock:
            row = self.conn.execute(
                "SELECT value FROM meta WHERE key='gateway_id'"
            ).fetchone()
            if row is None:
                # 全新网关：以空规则集（别名等于登记名）作为初始生效规则集。
                empty = compile_rules([])
                now = _utcnow()
                self.conn.execute(
                    "INSERT INTO meta(key, value) VALUES('gateway_id', ?)",
                    (gateway_id,),
                )
                self.conn.execute(
                    "INSERT INTO meta(key, value) VALUES('active_scope', ?)",
                    (ACTIVE_SCOPE,),
                )
                self.conn.execute(
                    "INSERT INTO meta(key, value) VALUES('max_term', '0')"
                )
                self.conn.execute(
                    "INSERT INTO rulesets(ruleset_id, payload_json, created_at) "
                    "VALUES(?, ?, ?)",
                    (empty.ruleset_id, "[]", now),
                )
                self._ruleset_cache[empty.ruleset_id] = empty
                self.conn.execute(
                    "INSERT INTO scope_rulesets(scope, ruleset_id) VALUES(?, ?)",
                    (ACTIVE_SCOPE, empty.ruleset_id),
                )
                self._event("bootstrap", "gateway initialized with empty ruleset")
            elif row[0] != gateway_id:
                raise StoreError(
                    "STATE",
                    f"数据库属于网关 {row[0]}，不能以 {gateway_id} 打开",
                )

    def _load_rulesets(self) -> None:
        for ruleset_id, payload_json in self.conn.execute(
            "SELECT ruleset_id, payload_json FROM rulesets"
        ):
            self._ruleset_cache[ruleset_id] = compile_rules(json.loads(payload_json))

    def _meta(self, key: str, default: str | None = None) -> str | None:
        row = self.conn.execute(
            "SELECT value FROM meta WHERE key=?", (key,)
        ).fetchone()
        return row[0] if row else default

    def _set_meta(self, key: str, value: str | None) -> None:
        if value is None:
            self.conn.execute("DELETE FROM meta WHERE key=?", (key,))
            return
        self.conn.execute(
            "INSERT INTO meta(key, value) VALUES(?, ?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (key, value),
        )

    def _event(self, kind: str, detail: str) -> None:
        self.conn.execute(
            "INSERT INTO events(ts, kind, detail) VALUES(?, ?, ?)",
            (_utcnow(), kind, detail),
        )

    def _scope_ruleset(self, scope: str) -> Ruleset:
        row = self.conn.execute(
            "SELECT ruleset_id FROM scope_rulesets WHERE scope=?", (scope,)
        ).fetchone()
        if row is None:  # 作用域已收尾清理
            raise StoreError("STATE", f"作用域 {scope} 已不存在")
        return self._ruleset_cache[row[0]]

    def reset_counters(self) -> None:
        self.counters.clear()

    def get_counters(self) -> dict[str, int]:
        return dict(self.counters)

    # ---------------------------------------------------------- 冲突增量维护

    def _refresh_conflict(self, scope: str, alias: str) -> None:
        """插入/删除后按不同登记名重新统计某别名的冲突，常数次索引查询。

        同一登记在多个作用域各有一行，冲突只统计同一作用域内*不同登记名*
        共用别名的情况。
        """
        row = self.conn.execute(
            "SELECT COUNT(*), MIN(name) FROM derived_aliases "
            "WHERE scope=? AND alias=?",
            (scope, alias),
        ).fetchone()
        self.counters["write_rows"] += 1
        if row is None or row[0] <= 1:
            self.conn.execute(
                "DELETE FROM scope_conflicts WHERE scope=? AND alias=?",
                (scope, alias),
            )
        else:
            self.conn.execute(
                "INSERT INTO scope_conflicts(scope, alias, dup_count, sample_name) "
                "VALUES(?, ?, ?, ?) ON CONFLICT(scope, alias) DO UPDATE SET "
                "dup_count=excluded.dup_count, sample_name=excluded.sample_name",
                (scope, alias, row[0], row[1]),
            )

    def _conflict_on_insert(self, scope: str, alias: str) -> None:
        """发布作用域新增一条派生别名后的冲突表更新，全部为常数次索引探测。"""
        self._refresh_conflict(scope, alias)

    def _conflict_on_delete(self, scope: str, alias: str) -> None:
        """发布作用域删除一条派生别名后的冲突表更新，常数次索引探测。"""
        self._refresh_conflict(scope, alias)

    # ----------------------------------------------------------- 登记变更 API

    def _write_scopes(self) -> list[str]:
        """一次登记变更需要维护派生行的全部作用域（去重，常数个）。

        * 无发布：只有固定 active；
        * staged：active（发布前规则）+ 发布作用域（新版预演）；
        * limbo：发布作用域（当前生效=新版）+ 发布前作用域（回退依据），
          此时 active_scope 恰好等于发布作用域，必须显式补上 pre_scope；
        * 排队后继：无论前版处于哪个阶段，后继的预备作用域都要同步维护，
          使其预备结果（含冲突）持续反映登记变更。
        """
        active_scope = self._meta("active_scope")
        release_scope = self._meta("release_scope")
        pre_scope = self._meta("pre_scope")
        next_scope = self._meta("next_release_scope")
        scopes = [active_scope]
        extra = release_scope if self._meta("phase") == "staged" else pre_scope
        if extra is not None and extra != active_scope and extra not in scopes:
            scopes.append(extra)
        if next_scope is not None and next_scope not in scopes:
            scopes.append(next_scope)
        return scopes

    def _conflict_scopes(self) -> frozenset[str]:
        """需要增量维护冲突表的预备作用域。

        包括在途发布的 staged 作用域与排队后继的预备作用域：这些作用域尚未
        生效，新版别名冲突只记账（决定切换资格），不拒绝登记变更。
        """
        scopes: set[str] = set()
        if self._meta("phase") == "staged":
            release_scope = self._meta("release_scope")
            if release_scope is not None:
                scopes.add(release_scope)
        next_scope = self._meta("next_release_scope")
        if next_scope is not None:
            scopes.add(next_scope)
        return frozenset(scopes)

    def _scope_alias(self, scope: str, name: str) -> str:
        return self._scope_ruleset(scope).apply(name)

    def _alias_taken(self, scope: str, alias: str, exclude: str | None) -> str | None:
        if exclude is None:
            row = self.conn.execute(
                "SELECT name FROM derived_aliases WHERE scope=? AND alias=? LIMIT 1",
                (scope, alias),
            ).fetchone()
        else:
            row = self.conn.execute(
                "SELECT name FROM derived_aliases WHERE scope=? AND alias=? "
                "AND name<>? LIMIT 1",
                (scope, alias, exclude),
            ).fetchone()
        self.counters["write_rows"] += 1
        return row[0] if row else None

    def register(self, name: str, endpoint: str) -> dict:
        with self.lock:
            self.conn.execute("BEGIN IMMEDIATE")
            try:
                self._register_inner(name, endpoint)
                self.conn.execute("COMMIT")
            except Exception:
                self.conn.execute("ROLLBACK")
                raise
        return self.lookup_by_name(name)

    def _register_inner(self, name: str, endpoint: str) -> None:
        if not isinstance(name, str) or not name:
            raise StoreError("BAD_REQUEST", "name 必须是非空字符串")
        if not isinstance(endpoint, str) or not endpoint:
            raise StoreError("BAD_REQUEST", "endpoint 必须是非空字符串")
        existing = self.conn.execute(
            "SELECT 1 FROM registrations WHERE name=? LIMIT 1", (name,)
        ).fetchone()
        self.counters["write_rows"] += 1
        if existing is not None:
            raise StoreError("NAME_TAKEN", f"登记名 {name} 已存在")

        conflict_scopes = self._conflict_scopes()
        # 在每个待维护作用域内计算别名并做唯一性校验。
        scope_aliases: list[tuple[str, str]] = [
            (scope, self._scope_alias(scope, name)) for scope in self._write_scopes()
        ]
        for scope, alias in scope_aliases:
            owner = self._alias_taken(scope, alias, exclude=None)
            if owner is None:
                continue
            if scope in conflict_scopes:
                continue  # 预备期（含排队后继）允许新版冲突，交由冲突表增量记账。
            # active 作用域（任何阶段）以及 limbo 的发布前作用域都必须唯一：
            # 登记始终按在途前版的当前阶段校验，与后继预备无关。
            raise StoreError(
                "ALIAS_CONFLICT",
                f"别名 {alias} 已被登记 {owner} 占用（作用域 {scope}）",
            )

        now = _utcnow()
        self.conn.execute(
            "INSERT INTO registrations(name, endpoint, updated_at) VALUES(?, ?, ?)",
            (name, endpoint, now),
        )
        self.counters["write_rows"] += 1
        for scope, alias in scope_aliases:
            self.conn.execute(
                "INSERT INTO derived_aliases(scope, name, alias) VALUES(?, ?, ?)",
                (scope, name, alias),
            )
            self.counters["write_rows"] += 1
            if scope in conflict_scopes:
                self._conflict_on_insert(scope, alias)
        active_scope = self._meta("active_scope")
        self._event(
            "register",
            f"name={name} alias={dict(scope_aliases).get(active_scope)}",
        )

    def rename(self, old_name: str, new_name: str) -> dict:
        with self.lock:
            self.conn.execute("BEGIN IMMEDIATE")
            try:
                row = self.conn.execute(
                    "SELECT endpoint FROM registrations WHERE name=? LIMIT 1",
                    (old_name,),
                ).fetchone()
                self.counters["write_rows"] += 1
                if row is None:
                    raise StoreError("NOT_FOUND", f"登记名 {old_name} 不存在")
                clash = self.conn.execute(
                    "SELECT 1 FROM registrations WHERE name=? LIMIT 1", (new_name,)
                ).fetchone()
                self.counters["write_rows"] += 1
                if clash is not None:
                    raise StoreError("NAME_TAKEN", f"登记名 {new_name} 已存在")

                conflict_scopes = self._conflict_scopes()
                write_scopes = self._write_scopes()
                new_scope_aliases = [
                    (scope, self._scope_alias(scope, new_name))
                    for scope in write_scopes
                ]
                for scope, alias in new_scope_aliases:
                    owner = self._alias_taken(scope, alias, exclude=old_name)
                    if owner is None:
                        continue
                    if scope in conflict_scopes:
                        continue  # 预备期（含排队后继）允许新版冲突
                    raise StoreError(
                        "ALIAS_CONFLICT",
                        f"别名 {alias} 已被登记 {owner} 占用（作用域 {scope}）",
                    )

                # 先删旧派生记录（含预备作用域冲突表维护），再按新名插入。
                old_aliases = self.conn.execute(
                    "SELECT scope, alias FROM derived_aliases WHERE name=?",
                    (old_name,),
                ).fetchall()
                for scope, old_alias in old_aliases:
                    self.conn.execute(
                        "DELETE FROM derived_aliases WHERE scope=? AND name=?",
                        (scope, old_name),
                    )
                    self.counters["write_rows"] += 1
                    if scope in conflict_scopes:
                        self._conflict_on_delete(scope, old_alias)

                self.conn.execute(
                    "DELETE FROM registrations WHERE name=?", (old_name,)
                )
                self.counters["write_rows"] += 1
                now = _utcnow()
                self.conn.execute(
                    "INSERT INTO registrations(name, endpoint, updated_at) "
                    "VALUES(?, ?, ?)",
                    (new_name, row[0], now),
                )
                self.counters["write_rows"] += 1
                for scope, alias in new_scope_aliases:
                    self.conn.execute(
                        "INSERT INTO derived_aliases(scope, name, alias) "
                        "VALUES(?, ?, ?)",
                        (scope, new_name, alias),
                    )
                    self.counters["write_rows"] += 1
                    if scope in conflict_scopes:
                        self._conflict_on_insert(scope, alias)
                active_scope = self._meta("active_scope")
                self._event(
                    "rename",
                    f"{old_name} -> {new_name} alias="
                    f"{dict(new_scope_aliases).get(active_scope)}",
                )
                self.conn.execute("COMMIT")
            except Exception:
                self.conn.execute("ROLLBACK")
                raise
        return self.lookup_by_name(new_name)

    def deregister(self, name: str) -> None:
        with self.lock:
            self.conn.execute("BEGIN IMMEDIATE")
            try:
                row = self.conn.execute(
                    "SELECT 1 FROM registrations WHERE name=? LIMIT 1", (name,)
                ).fetchone()
                self.counters["write_rows"] += 1
                if row is None:
                    raise StoreError("NOT_FOUND", f"登记名 {name} 不存在")
                conflict_scopes = self._conflict_scopes()
                old_rows = self.conn.execute(
                    "SELECT scope, alias FROM derived_aliases WHERE name=?", (name,)
                ).fetchall()
                for scope, alias in old_rows:
                    self.conn.execute(
                        "DELETE FROM derived_aliases WHERE scope=? AND name=?",
                        (scope, name),
                    )
                    self.counters["write_rows"] += 1
                    if scope in conflict_scopes:
                        self._conflict_on_delete(scope, alias)
                self.conn.execute("DELETE FROM registrations WHERE name=?", (name,))
                self.counters["write_rows"] += 1
                self._event("deregister", f"name={name}")
                self.conn.execute("COMMIT")
            except Exception:
                self.conn.execute("ROLLBACK")
                raise

    # --------------------------------------------------------------- 查找 API

    def lookup(self, alias: str) -> dict | None:
        """按别名在当前生效作用域查找；同一别名至多一条登记。"""
        with self.lock:
            active_scope = self._meta("active_scope")
            row = self.conn.execute(
                "SELECT d.name, r.endpoint, d.alias "
                "FROM derived_aliases d JOIN registrations r ON r.name=d.name "
                "WHERE d.scope=? AND d.alias=? LIMIT 1",
                (active_scope, alias),
            ).fetchone()
            self.counters["lookup_rows"] += 1
            if row is None:
                return None
            return {"name": row[0], "endpoint": row[1], "alias": row[2]}

    def lookup_by_name(self, name: str) -> dict:
        with self.lock:
            active_scope = self._meta("active_scope")
            row = self.conn.execute(
                "SELECT r.endpoint, d.alias "
                "FROM registrations r JOIN derived_aliases d ON d.name=r.name "
                "WHERE d.scope=? AND r.name=? LIMIT 1",
                (active_scope, name),
            ).fetchone()
            self.counters["lookup_rows"] += 1
            if row is None:
                raise StoreError("NOT_FOUND", f"登记名 {name} 不存在")
            return {"name": name, "endpoint": row[0], "alias": row[1]}

    # ------------------------------------------------------- 发布生命周期 API

    def _fence(self, term: int, release_id: str) -> None:
        """通用 fencing 闸门：过期纪元或已关闭发布的迟到操作一律拒绝。"""
        max_term = int(self._meta("max_term", "0"))
        if term < max_term:
            raise StoreError(
                "STALE_TERM",
                f"term {term} 已过期，网关已接受 term {max_term} 的决定",
            )
        active_release = self._meta("release_id")
        if active_release is None:
            raise StoreError(
                "STALE_RELEASE", f"发布 {release_id} 不存在或已收尾，操作拒绝"
            )
        if active_release != release_id:
            raise StoreError(
                "STALE_RELEASE",
                f"网关当前发布为 {active_release}，来自发布 {release_id} "
                "的迟到操作拒绝",
            )

    def prepare(
        self, term: int, release_id: str, ruleset_id: str, payload: list[dict]
    ) -> dict:
        """预备一个发布：当前槽空闲则作为在途发布，否则排为后继。

        网关最多同时持有在途发布 ``release_id`` 与排队后继
        ``next_release_id`` 各一；前版终结时后继在同一事务里自动接棒。
        """
        with self.lock:
            max_term = int(self._meta("max_term", "0"))
            if term < max_term:
                raise StoreError(
                    "STALE_TERM",
                    f"term {term} 已过期，网关已接受 term {max_term}",
                )
            current = self._meta("release_id")
            if current == release_id and self._meta("phase") in (
                "staged",
                "limbo",
            ):
                # 同一发布的预备请求幂等重放（例如 ACK 丢失后重发）。
                return self.status()
            queued = self._meta("next_release_id")
            if queued == release_id:
                # 后继预备的幂等重放。
                return self.status()
            if current is None:
                slot = "current"
            elif queued is None:
                slot = "next"
            else:
                raise StoreError(
                    "QUEUE_FULL",
                    f"网关在途发布 {current}、排队后继 {queued}，"
                    f"没有空位预备 {release_id}",
                )

            compiled = compile_rules(payload)
            if compiled.ruleset_id != ruleset_id:
                raise StoreError(
                    "BAD_RULESET",
                    f"规则摘要不匹配：声明 {ruleset_id}，实际 {compiled.ruleset_id}",
                )

            self.conn.execute("BEGIN IMMEDIATE")
            try:
                self._upsert_ruleset(ruleset_id, payload)
                scope = f"rel_{release_id}"
                # 建立发布作用域并预演全部现有登记的新版别名（预备期一次性
                # O(n) 工作，不属于受约束的热路径）。
                self.conn.execute(
                    "INSERT OR REPLACE INTO scope_rulesets(scope, ruleset_id) "
                    "VALUES(?, ?)",
                    (scope, ruleset_id),
                )
                self.conn.execute(
                    "DELETE FROM derived_aliases WHERE scope=?", (scope,)
                )
                self.conn.execute(
                    "DELETE FROM scope_conflicts WHERE scope=?", (scope,)
                )
                rows = self.conn.execute(
                    "SELECT name FROM registrations ORDER BY name"
                ).fetchall()
                self.counters["prepare_rows"] += len(rows)
                derived = [
                    (scope, name, compiled.apply(name)) for (name,) in rows
                ]
                # 预演允许新版别名冲突：用 OR IGNORE 跳过重复行，
                # 随后由 GROUP BY 把冲突物化进 scope_conflicts。
                self.conn.executemany(
                    "INSERT OR IGNORE INTO derived_aliases(scope, name, alias) "
                    "VALUES(?, ?, ?)",
                    derived,
                )
                # 一次性物化新版别名冲突，后续增量维护。
                self.conn.execute(
                    "INSERT INTO scope_conflicts(scope, alias, dup_count, sample_name)"
                    " SELECT scope, alias, COUNT(*), MIN(name) FROM derived_aliases"
                    " WHERE scope=? GROUP BY scope, alias HAVING COUNT(*) > 1",
                    (scope,),
                )
                if slot == "current":
                    pre_scope = self._meta("active_scope")
                    self._set_meta("release_id", release_id)
                    self._set_meta("release_scope", scope)
                    self._set_meta("pre_scope", pre_scope)
                    self._set_meta("phase", "staged")
                else:
                    # 排队后继：只预备，不改变生效规则，也不影响前版校验。
                    self._set_meta("next_release_id", release_id)
                    self._set_meta("next_release_scope", scope)
                self._set_meta("term", str(term))
                self._set_meta("max_term", str(max(term, max_term)))
                self._event(
                    "prepare",
                    f"release={release_id} slot={slot} ruleset={ruleset_id} "
                    f"registrations={len(rows)}",
                )
                self.conn.execute("COMMIT")
            except Exception:
                self.conn.execute("ROLLBACK")
                raise
        return self.status()

    def _upsert_ruleset(self, ruleset_id: str, payload: list[dict]) -> None:
        existing = self.conn.execute(
            "SELECT 1 FROM rulesets WHERE ruleset_id=? LIMIT 1", (ruleset_id,)
        ).fetchone()
        if existing is None:
            self.conn.execute(
                "INSERT INTO rulesets(ruleset_id, payload_json, created_at) "
                "VALUES(?, ?, ?)",
                (ruleset_id, json.dumps(payload, ensure_ascii=False), _utcnow()),
            )
            self._ruleset_cache[ruleset_id] = compile_rules(payload)

    def _promote_successor_locked(self) -> str | None:
        """前版终结后，排队后继在同一事务里接棒成为在途发布。

        ``pre_scope`` 记为接棒时实际生效的作用域：后继回退即恢复该网关
        在接棒时刻的版本（各网关可以不同），登记变更全部保留。接棒后后继
        仍处于 staged，是否切换由发布器按批次闸门决定。
        """
        next_id = self._meta("next_release_id")
        if next_id is None:
            return None
        next_scope = self._meta("next_release_scope")
        handover_scope = self._meta("active_scope")
        self._set_meta("release_id", next_id)
        self._set_meta("release_scope", next_scope)
        self._set_meta("pre_scope", handover_scope)
        self._set_meta("phase", "staged")
        self._set_meta("next_release_id", None)
        self._set_meta("next_release_scope", None)
        self._event(
            "promote",
            f"release={next_id} handover_scope={handover_scope} "
            "successor takes over",
        )
        return next_id

    def switch(self, term: int, release_id: str) -> dict:
        """最终切换：仅翻转生效作用域指针，常数行操作，不扫描登记。"""
        with self.lock:
            self._fence(term, release_id)
            phase = self._meta("phase")
            if phase == "limbo":
                return self.status()  # 幂等重放
            if phase != "staged":
                raise StoreError("STATE", f"阶段 {phase} 下不能切换")
            release_scope = self._meta("release_scope")
            blocked = self.conn.execute(
                "SELECT 1 FROM scope_conflicts WHERE scope=? LIMIT 1",
                (release_scope,),
            ).fetchone()
            self.counters["switch_rows"] += 1
            if blocked is not None:
                raise StoreError(
                    "CONFLICT_BLOCKED",
                    "新版规则存在别名冲突，修正登记后才能切换",
                )
            self.conn.execute("BEGIN IMMEDIATE")
            try:
                max_term = int(self._meta("max_term", "0"))
                self._set_meta("active_scope", release_scope)
                self._set_meta("phase", "limbo")
                self._set_meta("term", str(term))
                self._set_meta("max_term", str(max(term, max_term)))
                self.counters["switch_rows"] += 1  # 仅 meta 行
                self._event("switch", f"release={release_id} active={release_scope}")
                self.conn.execute("COMMIT")
            except Exception:
                self.conn.execute("ROLLBACK")
                raise
        return self.status()

    def rollback(self, term: int, release_id: str) -> dict:
        """回退：生效指针改回发布前作用域，登记与已接受变更全部保留。"""
        with self.lock:
            self._fence(term, release_id)
            phase = self._meta("phase")
            if phase == "rolled_back":
                return self.status()
            pre_scope = self._meta("pre_scope")
            release_scope = self._meta("release_scope")
            self.conn.execute("BEGIN IMMEDIATE")
            try:
                max_term = int(self._meta("max_term", "0"))
                self._set_meta("active_scope", pre_scope)
                self._set_meta("term", str(term))
                self._set_meta("max_term", str(max(term, max_term)))
                self.counters["rollback_rows"] += 2  # 仅 meta 指针更新
                self._event(
                    "rollback",
                    f"release={release_id} restored={pre_scope} "
                    f"registrations kept",
                )
                # 终结该发布：迟到的同发布操作此后得到 STALE_RELEASE。
                self._set_meta("release_id", None)
                self._set_meta("release_scope", None)
                self._set_meta("phase", None)
                self._set_meta("pre_scope", None)
                # 排队后继在同一事务里接棒：pre_scope 即刚恢复的旧版作用域。
                promoted = self._promote_successor_locked()
                if promoted is not None:
                    self._event(
                        "handover",
                        f"successor {promoted} staged after rollback of "
                        f"{release_id}",
                    )
                # 发布作用域行保留（惰性清理），不影响任何热路径成本。
                self.conn.execute("COMMIT")
            except Exception:
                self.conn.execute("ROLLBACK")
                raise
        return self.status()

    def finalize(self, term: int, release_id: str) -> dict:
        """确认收尾：此后变更只按当前（新版）规则校验。"""
        with self.lock:
            self._fence(term, release_id)
            if self._meta("phase") != "limbo":
                raise StoreError("STATE", "只有启用新版后的发布可以收尾")
            pre_scope = self._meta("pre_scope")
            release_scope = self._meta("release_scope")
            self.conn.execute("BEGIN IMMEDIATE")
            try:
                max_term = int(self._meta("max_term", "0"))
                # 把发布作用域的派生行合并进固定 active 作用域。
                self.conn.execute(
                    "INSERT OR REPLACE INTO derived_aliases(scope, name, alias) "
                    "SELECT ?, name, alias FROM derived_aliases WHERE scope=?",
                    (ACTIVE_SCOPE, release_scope),
                )
                migrated = self.conn.execute(
                    "SELECT COUNT(*) FROM derived_aliases WHERE scope=?",
                    (release_scope,),
                ).fetchone()[0]
                self.conn.execute(
                    "DELETE FROM derived_aliases WHERE scope=?", (release_scope,)
                )
                # 发布前作用域的派生行保留为惰性历史数据：下一次发布需要
                # 基于它做 limbo 双规则校验与回退保留；它不影响热路径成本。
                self.conn.execute(
                    "DELETE FROM scope_conflicts WHERE scope IN (?, ?)",
                    (pre_scope, release_scope),
                )
                # active 作用域映射到新版规则集（旧映射被覆盖，active 本身保留）。
                self.conn.execute(
                    "INSERT OR REPLACE INTO scope_rulesets(scope, ruleset_id) "
                    "SELECT ?, ruleset_id FROM scope_rulesets WHERE scope=?",
                    (ACTIVE_SCOPE, release_scope),
                )
                self.conn.execute(
                    "DELETE FROM scope_rulesets WHERE scope=?", (release_scope,)
                )
                self.counters["finalize_rows"] += migrated
                self._set_meta("active_scope", ACTIVE_SCOPE)
                self._set_meta("term", str(term))
                self._set_meta("max_term", str(max(term, max_term)))
                self._event(
                    "finalize",
                    f"release={release_id} retired_scope={release_scope} "
                    f"history_scope={pre_scope} migrated={migrated}",
                )
                self._set_meta("release_id", None)
                self._set_meta("release_scope", None)
                self._set_meta("phase", None)
                self._set_meta("pre_scope", None)
                # 排队后继在同一事务里接棒：pre_scope 即收尾后的 active 作用域。
                promoted = self._promote_successor_locked()
                if promoted is not None:
                    self._event(
                        "handover",
                        f"successor {promoted} staged after finalize of "
                        f"{release_id}",
                    )
                self.conn.execute("COMMIT")
            except Exception:
                self.conn.execute("ROLLBACK")
                raise
        return self.status()

    # ------------------------------------------------------------- 观测/夹具

    def status(self) -> dict:
        with self.lock:
            active_scope = self._meta("active_scope")
            active_rs_row = self.conn.execute(
                "SELECT ruleset_id FROM scope_rulesets WHERE scope=?",
                (active_scope,),
            ).fetchone()
            reg_count = self.conn.execute(
                "SELECT COUNT(*) FROM registrations"
            ).fetchone()[0]
            release_scope = self._meta("release_scope")
            conflicts = self._scope_conflicts(release_scope)
            next_scope = self._meta("next_release_scope")
            next_conflicts = self._scope_conflicts(next_scope)
            return {
                "gateway_id": self.gateway_id,
                "active_scope": active_scope,
                "active_ruleset_id": active_rs_row[0] if active_rs_row else None,
                "registration_count": reg_count,
                "release_id": self._meta("release_id"),
                "phase": self._meta("phase"),
                "term": int(self._meta("term", "0") or "0"),
                "max_term": int(self._meta("max_term", "0") or "0"),
                "release_scope": release_scope,
                "conflicts": conflicts,
                "conflict_count": len(conflicts),
                # 排队后继的预备结果：前版终结前只能预备，冲突只决定切换资格。
                "next_release_id": self._meta("next_release_id"),
                "next_release_scope": next_scope,
                "next_conflicts": next_conflicts,
                "next_conflict_count": len(next_conflicts),
                "counters": self.get_counters(),
            }

    def _scope_conflicts(self, scope: str | None) -> list[dict]:
        if scope is None:
            return []
        return [
            {
                "alias": alias,
                "dup_count": dup_count,
                "sample_name": sample_name,
            }
            for alias, dup_count, sample_name in self.conn.execute(
                "SELECT alias, dup_count, sample_name "
                "FROM scope_conflicts WHERE scope=? "
                "ORDER BY alias LIMIT 20",
                (scope,),
            ).fetchall()
        ]

    def bulk_load_fixture(self, entries: list[dict]) -> int:
        """测试夹具：在一个事务里批量灌入登记，避免性能测试的搭建开销。"""
        with self.lock:
            active_scope = self._meta("active_scope")
            rs = self._scope_ruleset(active_scope)
            self.conn.execute("BEGIN IMMEDIATE")
            try:
                now = _utcnow()
                count = 0
                for item in entries:
                    name, endpoint = item["name"], item["endpoint"]
                    alias = rs.apply(name)
                    self.conn.execute(
                        "INSERT OR IGNORE INTO registrations"
                        "(name, endpoint, updated_at) VALUES(?, ?, ?)",
                        (name, endpoint, now),
                    )
                    self.conn.execute(
                        "INSERT OR IGNORE INTO derived_aliases"
                        "(scope, name, alias) VALUES(?, ?, ?)",
                        (active_scope, name, alias),
                    )
                    count += 1
                self._event("bulk_fixture", f"loaded={count}")
                self.conn.execute("COMMIT")
            except Exception:
                self.conn.execute("ROLLBACK")
                raise
            return count

    def close(self) -> None:
        with self.lock:
            self.conn.close()
