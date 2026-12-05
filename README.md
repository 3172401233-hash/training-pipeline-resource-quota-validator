# training-pipeline-resource-quota-validator

训练流水线配额状态机：按阶段预留 GPU / CPU / 对象存储配额，处理失败重试导致的
旧预留泄漏、部分预留、重复释放与阶段回滚，输出每个阶段的可启动资源、泄漏配额、
阻塞阶段和恢复顺序。

> **纯本地模拟器，不连接集群。** 本项目只在进程内处理事件日志和配额记账，
> 不调用 Kubernetes / 调度器 / GPU 驱动 / 对象存储的任何 API，也不依赖网络或
> 第三方库。所有“配额”都是内存中的整数记账。

## 环境与运行

- Python **3.8.2+**（仅使用标准库；代码按 3.8 语法编写，可在更高版本运行）。
- 运行全部测试（仓库根目录）：

```bash
python -m unittest -v
```

- 用内置的“失败重试泄漏”事件日志生成报告：

```bash
python -m quota_state examples/failure_retry.json
# 或从标准输入读取：
cat examples/happy_path.json | python -m quota_state
# 输出到文件，并在分析后执行回收阶段、附带恢复后报告：
python -m quota_state examples/failure_retry.json \
  --output report.json --apply-recovery
```

退出码：`0` 成功；事件文件/JSON 错误或事件非法时为 `2` 并在 stderr 说明。

## 目录结构

```
quota_state/
  model.py      # 枚举、数据类、异常、金额校验
  machine.py    # QuotaStateMachine：事件驱动状态机与配额记账
  analysis.py   # 泄漏检测、阻塞分析、恢复顺序、报告与恢复执行
  cli.py        # JSON 事件文件命令行
  __main__.py   # 支持 python -m quota_state
examples/
  failure_retry.json  # 故障场景：train 失败重试后旧预留未释放，eval/publish 排队
  happy_path.json     # 正常流水线：预留 -> 使用 -> 完成 -> 释放
tests/
  test_quota_machine.py  # 失败重试、部分预留、重复释放、并发阶段、回滚、回收、CLI
```

## 事件协议

输入是一个 JSON 对象：`quota`（各资源总量）、可选 `stages`（阶段定义）、
`events`（按时间顺序的事件列表）。资源名可任意扩展，内置约定为
`gpu`、`cpu`、`object_storage`；金额为非负整数（GPU 卡数、CPU 核数、
对象存储 GiB 等调用方自定义单位）。

| `type` | 关键字段 | 语义 |
| --- | --- | --- |
| `register_stage` | `stage_id`, `depends_on[]`, `requested{resource:amount}` | 注册阶段及其依赖和完整资源需求 |
| `reserve` | `stage_id`, 可选 `amounts`, `reservation_id`, `attempt` | 申请预留；按 `min(请求, 空闲)` 授予，不足时产生**部分预留** |
| `start` | `stage_id`, 可选 `reservation_id` | 阶段进入 running，绑定预留 |
| `usage` | `stage_id`, `actual{resource:amount}` | 上报实际使用量（记录在案，记账仍以预留为准） |
| `complete` | `stage_id` | 阶段完成；**不自动释放**，释放由独立 `release` 事件表达 |
| `fail` | `stage_id`, 可选 `reason` | 当前尝试失败；预留保持不动（复现泄漏根源） |
| `retry` | `stage_id` | 开启新尝试（attempt +1）；旧尝试与旧预留原样保留 |
| `release` | `stage_id` 或 `reservation_id`，可选 `amounts`、`release_id` | 全额/部分释放；重复释放幂等无副作用；`release_id` 去重 |
| `rollback` | `stage_id`, 可选 `reason` | 阶段回滚，释放该阶段**所有尝试**的活跃预留 |

事件也可以直接通过 Python API 调用，方法名与事件一一对应
（`register_stage / reserve / start / record_usage / complete / fail /
retry / release / rollback / handle_dict`）。

## 状态机语义

- 阶段状态：`registered -> ready -> reserved -> running -> completed`；
  异常分支为 `failed`（可 `retry` 回到 `ready`）和 `rolled_back`。
- 预留状态：`active` -> `partially_released` -> `released`。
- **部分预留**：配额不足时按可用量授予，`ReserveResult.partial=True` 且
  `shortfall` 记录缺口；阶段可用资源就是已授予的 `held`。
- **重复释放**：对已 `released` 的预留再次释放只计数 `duplicate_release_events`，
  不会重复扣减；相同 `release_id` 的重复事件计入 `idempotent_release_skips`。
- **阶段回滚**：一次性释放该阶段跨所有尝试的活跃预留，因此能回收
  “失败重试后旧预留仍持有”的全部泄漏。
- 记账不变量（`machine.check_invariants()` 可校验）：
  `held[r] == Σ 未释放预留.held[r]` 且 `0 <= held[r] <= capacity[r]`，
  每条预留满足 `granted == held + released`。

## 输出报告

`build_report(machine)` / CLI 输出的 JSON 包含：

- `quota`：`capacity / held / free` 每资源配额快照。
- `stages[]`：每个阶段的状态、依赖、`requested`、`reserved_current`、
  `actual_usage`、`startable_resources`（当前可启动资源）、`shortfall`、
  `unmet_dependencies`、`reasons` 和各尝试记录。
- `leaked_quota` 与 `leaks[]`：泄漏的资源总量和每条孤儿预留
  （`reservation_id / stage_id / attempt / amounts / reasons`）。
  判定依据包括 `attempt_failed_unreleased`、`old_attempt_hold`、
  `attempt_superseded_by_retry`、`attempt_completed_unreleased` 等。
- `blocked_stages[]`：无法继续推进的阶段及原因码：
  `dependency_waiting`、`dependency_failed`、`stage_failed_needs_retry`、
  `quota_shortage`、`stage_rolled_back`。
- `recovery_order[]`：有序恢复动作，分三个阶段：
  1. `reclaim`：按拓扑顺序释放全部泄漏预留；
  2. `retry`：按依赖顺序重试失败阶段；
  3. `schedule`：对依赖已满足的阶段给出 `reserve_stage / start_stage`，
     对仍有未完成依赖的阶段给出 `wait_for_dependencies`。

`apply_recovery(machine, report)` 会执行其中的 `release_reservation` 动作，
把泄漏配额实际归还内存池；重试与调度仍由事件流显式驱动。

故障场景的报告摘要（`examples/failure_retry.json`）大致为：

```json
{
  "summary": {
    "leak_count": 1,
    "leaked_quota": {"gpu": 4, "cpu": 16, "object_storage": 500},
    "blocked_stage_count": 2
  }
}
```

即 `train` 第一次尝试失败后 `train-attempt-1` 仍持有 4 GPU 等配额，
第二次重试又预留了一份，8 GPU 池被占满，导致 `eval` 因
`dependency_waiting + quota_shortage` 排队、`publish` 继续等待。
恢复顺序的第一步就是 `release_reservation: train-attempt-1`；回收后
`eval` 的配额缺口消失，待 `train` 新尝试完成并释放即可正常调度。

## Python API 示例

```python
from quota_state import QuotaStateMachine, build_report, apply_recovery

machine = QuotaStateMachine(quota={"gpu": 8, "cpu": 64, "object_storage": 2000})
machine.register_stage("train", depends_on=["data"],
                       requested={"gpu": 4, "cpu": 16, "object_storage": 500})

result = machine.reserve("train")          # 可能 partial
machine.start("train", result.reservation_id)
machine.record_usage("train", {"gpu": 4, "cpu": 15})
machine.fail("train", reason="OOM")        # 旧预留保持 -> 泄漏
machine.retry("train")
machine.reserve("train")                   # 新尝试再预留

report = build_report(machine)
print(report["leaked_quota"])              # {'gpu': 4, 'cpu': 16, ...}
print([s["stage_id"] for s in report["blocked_stages"]])
print(report["recovery_order"][0])         # 释放孤儿预留

apply_recovery(machine, report)            # 执行回收阶段
machine.check_invariants()
```

## 测试覆盖

`tests/test_quota_machine.py` 覆盖：

- 失败重试：旧预留泄漏、泄漏配额聚合、阻塞原因（依赖 + 配额）、恢复顺序、
  执行回收后端到端跑完整条流水线；
- 部分预留：授予量/缺口计算、可启动资源、部分释放、FIFO 阶段级部分释放、
  超额释放拒绝；
- 重复释放：重复全额释放幂等计数、`release_id` 去重、回滚后重复回滚；
- 并发阶段：两阶段交错预留/运行/用量 + 第三阶段配额排队与回收再调度，
  以及 4 线程并发事件下的记账不变量；
- 资源回收与回滚：完成未释放检测、多泄漏拓扑排序、`rollback` 释放跨尝试
  全部预留；
- CLI：示例文件报告、`--output/--apply-recovery`、stdin 输入、README 约定。

## 边界说明

- 这是单进程、事件有序的状态机；事件顺序即事实顺序。内置 `RLock` 保证
  多线程调用不破坏记账，但跨进程/分布式调度不在范围内。
- 金额使用整数精确记账；若实际单位需要小数，请自行缩放为整数（如 CPU
  毫核、存储 MB）。
- 本工具验证和编排“配额事件应该如何被记账与恢复”，不会向真实集群下发
  任何预留或释放指令。
