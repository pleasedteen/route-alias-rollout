"""发布器命令行入口。

每次调用都是一个独立进程：打开同一个嵌入式 SQLite 库 -> term 加一落库 ->
对账/执行 -> 退出。因此发布器可随时被杀死并由下一次调用无缝接手。
"""

from __future__ import annotations

import argparse
import json
import sys

from .store_pub import PublisherError, PublisherStore

STATE_LABEL = {
    "idle": "待预备",
    "staged": "已预备待切换",
    "conflicted": "别名冲突阻塞",
    "switching": "切换在途",
    "enabled": "已启用新版",
    "rolled_back": "已回退",
    "finalized": "已收尾",
    "failed": "失败",
}


def _print_json(obj) -> None:
    print(json.dumps(obj, ensure_ascii=False, indent=2, sort_keys=False))


def _print_report(report: dict) -> None:
    def print_batches(release: dict) -> None:
        for batch in release["batches"]:
            print(f"  批次 {batch['batch_no']}:")
            for gw in batch["gateways"]:
                label = STATE_LABEL.get(gw["state"], gw["state"])
                line = f"    - {gw['gateway_id']:<14} {label}"
                if gw["blocked_reason"]:
                    line += f"\n        阻塞原因: {gw['blocked_reason']}"
                if gw["last_error"]:
                    line += f"\n        最近错误: {gw['last_error']}"
                print(line)

    print(f"发布器当前纪元 term = {report['term']}")
    print(f"已登记网关 {len(report['gateways'])} 个:")
    for gw in report["gateways"]:
        print(f"  - {gw['gateway_id']:<16} {gw['base_url']}")
    release = report.get("active_release")
    if release is None:
        if "last_release" in report:
            last = report["last_release"]
            print(f"\n最近发布 {last['id']}（规则集 {last['ruleset_id']}）"
                  f"终态: {last['state']}")
        else:
            print("\n当前没有进行中的发布。")
    else:
        paused = "（已暂停）" if release["paused"] else ""
        print(
            f"\n进行中发布 {release['id']}  规则集 {release['ruleset_id']}  "
            f"状态 {release['state']}{paused}"
        )
        print_batches(release)
    succ = report.get("queued_successor")
    if succ is not None:
        paused = "（已暂停）" if succ["paused"] else ""
        print(
            f"\n排队后继 {succ['id']}  规则集 {succ['ruleset_id']}  "
            f"前版 {succ['predecessor_id']}  状态 排队预备中{paused}"
        )
        print_batches(succ)
        eligible = "具备" if succ["switch_eligible"] else "不具备"
        print(f"  切换资格: {eligible}")
        for reason in succ["ineligible_reasons"]:
            print(f"    - {reason}")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="gwpub-ctl", description="本地网关规则发布工具 - 发布器"
    )
    parser.add_argument("--db", required=True, help="发布器 SQLite 数据库路径")
    parser.add_argument("--json", action="store_true", help="以 JSON 输出结果")
    sub = parser.add_subparsers(dest="cmd", required=True)

    sub.add_parser("gateways", help="列出已登记网关")

    p_add_gw = sub.add_parser("add-gateway", help="登记一个网关")
    p_add_gw.add_argument("--gateway-id", required=True)
    p_add_gw.add_argument("--url", required=True, help="如 http://127.0.0.1:8091")

    p_rule = sub.add_parser("add-ruleset", help="提交一份规则集（JSON 文件）")
    p_rule.add_argument("--file", required=True, help="规则 JSON 文件路径")

    p_create = sub.add_parser("create-release", help="创建发布并划分批次")
    p_create.add_argument("--ruleset-id", required=True)
    p_create.add_argument(
        "--batches",
        required=True,
        help='批次 JSON，如 [["gw-a","gw-b"],["gw-c"]]',
    )

    p_queue = sub.add_parser(
        "queue-successor",
        help="为进行中的发布排队一个后继发布（独立规则与批次，仅提前预备）",
    )
    p_queue.add_argument("--ruleset-id", required=True)
    p_queue.add_argument(
        "--batches",
        required=True,
        help='批次 JSON，如 [["gw-a","gw-b"],["gw-c"]]',
    )

    sub.add_parser("reconcile", help="按网关实际生效结果推进一次发布")

    p_pause = sub.add_parser("pause", help="暂停：停止下发新的切换")
    p_pause.add_argument("--release-id", required=True)

    p_resume = sub.add_parser("resume", help="继续发布")
    p_resume.add_argument("--release-id", required=True)

    p_rb = sub.add_parser("rollback", help="回退各网关到发布前规则")
    p_rb.add_argument("--release-id", required=True)

    p_fin = sub.add_parser("finalize", help="确认收尾")
    p_fin.add_argument("--release-id", required=True)

    sub.add_parser("status", help="查看生效版本、待确认状态与阻塞原因")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    store = PublisherStore(args.db)
    try:
        if args.cmd == "gateways":
            result = {"gateways": store.list_gateways()}
        elif args.cmd == "add-gateway":
            store.add_gateway(args.gateway_id, args.url)
            result = {"ok": True, "gateway_id": args.gateway_id}
        elif args.cmd == "add-ruleset":
            with open(args.file, "r", encoding="utf-8") as fh:
                payload = json.load(fh)
            ruleset_id = store.add_ruleset(payload)
            result = {"ok": True, "ruleset_id": ruleset_id}
        elif args.cmd == "create-release":
            batches = json.loads(args.batches)
            release_id = store.create_release(args.ruleset_id, batches)
            result = {"ok": True, "release_id": release_id}
        elif args.cmd == "queue-successor":
            batches = json.loads(args.batches)
            release_id = store.queue_successor(args.ruleset_id, batches)
            result = {"ok": True, "release_id": release_id}
        elif args.cmd == "reconcile":
            result = store.reconcile()
        elif args.cmd == "pause":
            store.set_paused(args.release_id, True)
            result = {"ok": True, "paused": True, "release_id": args.release_id}
        elif args.cmd == "resume":
            store.set_paused(args.release_id, False)
            result = {"ok": True, "paused": False, "release_id": args.release_id}
        elif args.cmd == "rollback":
            result = store.rollback_release(args.release_id)
        elif args.cmd == "finalize":
            result = store.finalize_release(args.release_id)
        elif args.cmd == "status":
            result = store.status_report()
        else:  # pragma: no cover
            raise PublisherError(f"未知命令 {args.cmd}")

        if args.json:
            _print_json(result)
        elif args.cmd == "status":
            _print_report(result)
        else:
            _print_json(result)
        return 0
    except (PublisherError, FileNotFoundError, json.JSONDecodeError) as exc:
        print(f"错误: {exc}", file=sys.stderr)
        return 2
    finally:
        store.close()


if __name__ == "__main__":
    sys.exit(main())
