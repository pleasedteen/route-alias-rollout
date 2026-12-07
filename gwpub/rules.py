"""规则模型：编译与校验正则别名规则。

规则集是一组有序的 ``(pattern, replacement)`` 正则改写规则，按顺序对登记名
执行 ``re.sub``；没有任何规则命中时，别名即登记名本身。规则集的内容由
SHA-256 摘要唯一标识，发布器与网关据此核对规则内容是否一致。
"""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass


class RuleValidationError(ValueError):
    """规则集无法编译或结构非法。"""


@dataclass(frozen=True)
class CompiledRule:
    pattern: str
    replacement: str
    compiled: re.Pattern


@dataclass(frozen=True)
class Ruleset:
    """不可变规则集。空规则列表是合法的（别名等于登记名）。"""

    rules: tuple[CompiledRule, ...]
    ruleset_id: str

    def apply(self, name: str) -> str:
        """按规则顺序依次改写登记名，返回最终别名。"""
        alias = name
        for rule in self.rules:
            alias = rule.compiled.sub(rule.replacement, alias)
        return alias

    def to_payload(self) -> list[dict]:
        return [
            {"pattern": r.pattern, "replacement": r.replacement} for r in self.rules
        ]

    @staticmethod
    def compute_id(payload: list[dict]) -> str:
        canonical = json.dumps(
            payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False
        )
        return "rs_" + hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:16]


def compile_rules(payload: list[dict] | None) -> Ruleset:
    """校验并编译规则负载。

    :raises RuleValidationError: 结构非法、正则无法编译或替换串非法。
    """
    if payload is None:
        payload = []
    if not isinstance(payload, list):
        raise RuleValidationError("规则集必须是列表")
    compiled: list[CompiledRule] = []
    for index, item in enumerate(payload):
        if not isinstance(item, dict):
            raise RuleValidationError(f"第 {index} 条规则不是对象")
        pattern = item.get("pattern")
        replacement = item.get("replacement")
        if not isinstance(pattern, str) or not pattern:
            raise RuleValidationError(f"第 {index} 条规则缺少 pattern")
        if not isinstance(replacement, str):
            raise RuleValidationError(f"第 {index} 条规则缺少 replacement")
        try:
            regex = re.compile(pattern)
        except re.error as exc:
            raise RuleValidationError(f"第 {index} 条正则无法编译: {exc}") from exc
        try:
            # 预编译一次替换串，提前发现反向引用错误。
            re.sub(regex, replacement, "probe-name")
        except re.error as exc:
            raise RuleValidationError(
                f"第 {index} 条替换串非法: {exc}"
            ) from exc
        compiled.append(CompiledRule(pattern, replacement, regex))
    return Ruleset(tuple(compiled), Ruleset.compute_id(payload))
