# 本地网关规则发布工具（gwpub）

让值班人员**分批**更新一组本地网关的服务别名改写规则，支持暂停、继续、
回退、确认收尾，并在发布器/网关任意一方重启后依据**实际生效结果**继续推进。
进行中的发布还可以**排一个后继发布**：后继用独立的目标规则和批次在目标网关
提前预备，前版在所有网关收尾或回退后自动接棒、按既定批次切换。
仅依赖 Python 3.11 标准库，持久化使用嵌入式 SQLite（WAL 模式），无外部服务。

## 目录结构

```
gwpub/
  rules.py        规则集编译/校验，规则内容由 SHA-256 摘要唯一标识
  store_gw.py     网关 SQLite 存储：登记、双作用域派生别名、发布状态机与 fencing
  server_gw.py    网关 HTTP 服务（登记/查找/发布控制接口）
  store_pub.py    发布器 SQLite 存储：规则、批次、对账状态机、term 纪元、后继队列
  cli_pub.py      发布器命令行（每次调用是独立进程，可随时重启接手）
  http_client.py  标准库 JSON HTTP 客户端
bin/
  gw-gateway      网关进程启动脚本（python -I 隔离模式）
  gwpub-ctl       发布器 CLI 启动脚本
tests/            34 个 unittest 用例（含真实子进程 kill -9 故障测试）
examples/         示例规则文件
run_tests.py      一条命令跑全部测试
```

## 快速开始

### 1. 启动网关（每个网关一个独立 SQLite 库，可独立重启）

```bash
bin/gw-gateway --gateway-id gw-a --db ./data/gw-a.db --port 8091
bin/gw-gateway --gateway-id gw-b --db ./data/gw-b.db --port 8092
```

### 2. 在发布器登记网关并提交规则

```bash
bin/gwpub-ctl --db ./data/publisher.db add-gateway --gateway-id gw-a \
    --url http://127.0.0.1:8091
bin/gwpub-ctl --db ./data/publisher.db add-gateway --gateway-id gw-b \
    --url http://127.0.0.1:8092

bin/gwpub-ctl --db ./data/publisher.db add-ruleset --file examples/rules-v2.json
# -> {"ok": true, "ruleset_id": "rs_a165..."}
```

规则文件是有序的正则改写列表，按顺序对登记名执行 `re.sub`：

```json
[
  {"pattern": "^svc-(.+)-v\\d+$", "replacement": "\\1"},
  {"pattern": "^svc-([a-z0-9-]+)-(canary|stable)$", "replacement": "\\1"}
]
```

### 3. 创建发布并划分批次

```bash
bin/gwpub-ctl --db ./data/publisher.db create-release \
    --ruleset-id rs_a165... --batches '[["gw-a"],["gw-b"]]'
```

### 4. 推进、观察、暂停/继续、回退/收尾

```bash
bin/gwpub-ctl --db ./data/publisher.db reconcile   # 按网关实际生效结果推进一轮
bin/gwpub-ctl --db ./data/publisher.db status      # 查看版本/待确认/阻塞原因
bin/gwpub-ctl --db ./data/publisher.db pause    --release-id rel_0001
bin/gwpub-ctl --db ./data/publisher.db resume   --release-id rel_0001
bin/gwpub-ctl --db ./data/publisher.db rollback --release-id rel_0001
bin/gwpub-ctl --db ./data/publisher.db finalize --release-id rel_0001
```

所有命令加 `--json` 输出机器可读结果；`status` 默认输出中文可读报告。

### 5. 为进行中的发布排一个后继发布

```bash
bin/gwpub-ctl --db ./data/publisher.db add-ruleset --file examples/rules-v3.json
bin/gwpub-ctl --db ./data/publisher.db queue-successor \
    --ruleset-id rs_... --batches '[["gw-b"],["gw-a"]]'
bin/gwpub-ctl --db ./data/publisher.db reconcile   # 后继在各目标网关提前预备
bin/gwpub-ctl --db ./data/publisher.db status      # 查看后继预备结果、冲突与切换资格
```

后继有**独立的目标规则和批次**。前版在所有网关完成收尾或回退前，后继只能
预备：预备期的新版别名冲突只决定后继的**切换资格**，不阻塞登记（登记仍按
前版当前阶段校验）；登记/改名/注销引起的冲突增减会持续反映到预备结果。
前版终结（finalize/rollback）后后继自动**接棒**，按既定批次切换；后继回退
时恢复**各网关接棒时实际生效的版本**，已接受的登记变更全部保留。

### 6. 业务侧调用（网关接口）

```bash
curl -s localhost:8091/status
curl -s -XPOST localhost:8091/register -d '{"name":"svc-order-v2","endpoint":"10.0.0.1:80"}'
curl -s -XPOST localhost:8091/rename   -d '{"old_name":"svc-order-v2","new_name":"svc-order-v3"}'
curl -s -XPOST localhost:8091/deregister -d '{"name":"svc-order-v3"}'
curl -s "localhost:8091/lookup?alias=order"
```

## 跑测试

```bash
python3 -I run_tests.py
```

34 个用例、约 15 秒完成（预算 80 秒），覆盖：

- 别名改写、同一别名唯一约束、改名/注销/查找；
- 预备期冲突检测与“修正登记后继续发布”；
- 批次闸门（本批全部实际启用后才开始下一批）；
- 暂停（停止下发新切换，在途切换按实际结果入账）/继续；
- limbo 双规则唯一性、回退保留全部已接受变更、确认收尾；
- **后继发布**：前版在途期间后继提前预备、冲突只影响切换资格且持续
  反映登记变更、前版收尾或回退后的接棒与批次闸门、后继回退按各网关
  接棒时实际生效的版本恢复并保留登记变更；
- 网关与发布器各自 kill -9 重启后的状态恢复（含后继队列、预备结果与
  切换资格）；
- term 纪元 fencing：迟到旧操作（含网关重启后）被 `STALE_TERM`/`STALE_RELEASE` 拒绝；
- 次线性验证：计数桩证明查找/单条变更/最终切换（含接棒后的后继切换）/
  回退实际处理的登记与派生记录数与登记总量无关，并用 n=1000 与 n=8000
  的墙钟计时对照。

## 关键设计

### 双作用域派生别名：切换/回退退化为常数行指针翻转

每条登记在 `derived_aliases` 中按作用域保存派生别名：

- 固定作用域 `active` 始终对应网关当前生效规则集；
- 发布预备时建立 `rel_<release>` 作用域，按新版规则预演全部登记的别名
  （预备是一次性 O(n) 工作，明确排除在受约束热路径之外）。

因此：

- **最终切换** = 把 `meta.active_scope` 一行指向发布作用域，不扫描任何登记；
- **回退** = 把该指针改回发布前作用域，登记与已接受变更全部保留；
- **查找** = 在生效作用域上走 `(scope, alias)` 索引，常数次索引探测；
- 预备期的新版别名冲突物化在 `scope_conflicts`，登记变更时增量维护，
  切换前的冲突闸门也是常数次查询。

### limbo（启用后、收尾/回退前）双规则唯一性

切换后生效作用域即发布作用域，发布前作用域仍被保留。期间每条登记变更同时
维护两个作用域，并在两套规则下都校验别名唯一；不满足则返回
`ALIAS_CONFLICT`。收尾后只保留当前规则校验；回退则恢复发布前规则。

### 后继发布（排队接棒）

网关最多同时持有**一个在途发布**和**一个排队后继**（各占一个预备作用域）：

- 后继用独立规则集预备，其新版别名冲突由 `scope_conflicts` 增量记账，
  只决定切换资格；登记校验始终跟随在途前版的当前阶段，与后继无关；
- 登记/改名/注销同时维护后继预备作用域，冲突增减持续反映到预备结果；
- 前版在网关侧终结（收尾或回退）的**同一事务**里，后继自动接棒成为
  在途发布，`pre_scope` 记为**接棒时实际生效的作用域**——因此后继回退
  恢复的就是各网关接棒时刻的版本（各网关可以不同），登记变更全部保留；
- 发布器侧前版进入终态后，后继被提升为在途发布，之后按既定批次切换，
  批次闸门与在途切换的常数行成本与前版完全一致；
- 前版尚未到达的网关（在其批次里且网关空闲），后继不会抢先在空槽占位，
  等前版到达（排入后继槽）或终结（直接在空槽预备）后再预备；
- 队列、预备结果与切换资格全部落 SQLite：网关 kill -9 或发布器重启后
  原样恢复，对账会继续推进或补齐前版终态（收尾/回退命令中途崩溃时，
  对账按各网关实际生效规则推断终结方式）。

### term 纪元 fencing 与重启接管

- 发布器每次进程调用先把单调递增的 `term` 加一并落库；
- 网关记录见过的最大 term：旧 term 的迟到操作返回 `STALE_TERM`（HTTP 410）；
- 回退/收尾终结发布后，同一发布的任何迟到操作返回 `STALE_RELEASE`，
  网关重启后判定依旧成立（max_term 与发布状态都在 SQLite 里）；
- 发布器无状态进程：新进程打开同一 SQLite 库，通过 `reconcile` 观察各网关
  的实际 `phase` 推进状态机，即使切换确认丢失也能继续或回退；
- prepare/switch 对同 term 同发布幂等，ACK 丢失可安全重放。

### 暂停语义

暂停只阻止发布器下发**新的切换**；预备仍可下发（不改变生效规则），网关在
暂停期间继续按当前规则受理登记变更。已经在途的切换由对账按网关实际 phase
入账，不会被暂停撤销。
