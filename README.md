# HDFS Write Pipeline Recovery Validator

零第三方依赖、Python 3.8+ 标准库实现的 HDFS 写管道恢复参考模型与验收器。它用确定性的进程内状态机复现“DataNode 管道中断、NameNode 切换、lease recovery、迟到 packet/ack/close、第二个 lease holder 重开文件”交错发生的事故，并验证修复协议是否满足代次围栏、租约唯一、数据完整、元数据一致、10 秒恢复、吞吐/P99 和内存硬上限。

本仓库不连接真实 HDFS、DataNode 或网络；所有 block 字节、packet、ack、lease、pipeline 和恢复记录都在本地有界内存中执行。`artifacts/hdfs-acceptance-report.json` 是可重复生成的严格验收报告，`artifacts/benchmark-report.json` 是 SLO 成本模型与墙钟热路径样本。

## 事故与修复对应

| 题面中的危险交错 | 旧模型/负面对照结果 | 本验证器强制的闸门 |
| --- | --- | --- |
| 新管道复用旧 block generation stamp | `OLD_GENERATION_REUSED` | recovery 单调 mint 新 GS；NameNode 当前 GS、pipeline 绑定 GS、DataNode replica GS 三层一致才接受写 |
| 迟到旧 pipeline packet 追加到恢复后 block | `STALE_PACKET_APPENDED` | packet 必须同时匹配当前 pipeline epoch、lease epoch 和 block active GS；旧 token 在入口抛出 `PipelineFenced`/`GenerationFenced` |
| 客户端收到旧 pipeline ack 后把部分 block 当成功 | `STALE_ACK_ACCEPTED`、`PARTIAL_BLOCK_SUCCESS` | 客户端只接受当前会话的连续 ack；最终成功必须经过 close、副本长度/摘要/法定数和 NameNode 元数据提交 |
| 旧 close 尝试提交恢复 block | `STALE_CLOSE_ACCEPTED` | close 同样携带新 pipeline/lease/GS；旧 close 被拒绝，不能翻转 block 终态 |
| NameNode 切换后旧协调器继续恢复 | `STALE_NAMENODE_EPOCH` | NameNode epoch 单调递增；旧 epoch 的证据收集/提交被拒绝，新 NN 接管同一 single-flight recovery |
| 另一个 lease holder 重开并覆盖已确认数据 | `DUPLICATE_LEASE_OWNER`、`CONFIRMED_DATA_OVERWRITTEN` | 每个 path 只有一个 active lease；recovery 递增 lease fence epoch；后来者只能在恢复前缀之后追加或写新 block |
| 部分副本长度被当成完整 block | `METADATA_LENGTH_MISMATCH` | recovery 取足够证据上的公共连续前缀和最小验证长度；要求不小于客户端已确认偏移；提交后校验所有副本 |
| 恢复长时间不收敛或状态含糊 | `RECOVERY_TIMEOUT`、`RECOVERY_NOT_TERMINAL` | 每条 recovery 有 10s deadline 和明确 `COMPLETED`/`FAILED` 终态；quorum 不足时 block/file 标记 `FAILED` |
| pipeline/packet/lease/待复制 block 无限增长 | `MEMORY_LIMIT_EXCEEDED` | 四类资源均有 entry 数和字节数硬上限，超限抛 `CapacityExceeded` 并计数 |
| 故障影响其他文件 | `UNAFFECTED_FILE_FAILED` | 每个文件/客户端使用独立会话和 block；并发验收中 8 个隔离文件全部正确，共享路径只有一个创建者 |

## 固定恢复顺序

安全路径不是“收到旧 ack 就成功”，而是按以下顺序收敛：

1. **中断即围栏旧管道**：旧 pipeline 从 `ACTIVE/BROKEN` 转为 `FENCED`，后续旧 packet、ack、close 均不能写入。
2. **NameNode/lease 仲裁**：恢复请求携带当前 NN epoch；`begin_recovery` 将 block 置为 `UNDER_RECOVERY`，将当前 lease 置为 `RECOVERING` 并递增 lease fence epoch。
3. **分配新 generation stamp**：`GenerationAllocator.mint(block_id)` 保证同一 block 的 GS 单调递增；旧 GS 仅保留在历史中，不再是 active generation。
4. **收集副本证据**：DataNode 报告 `(dn_id, gs, length, sha256)`；旧 NN epoch 的命令在 NN failover 后被拒绝，新 NN 可接管同一 recovery。
5. **裁决公共确认前缀**：至少 `min_recovery_replicas=2` 个有效证据；选择所有验证副本共有的连续最小长度，校验前缀字节和 SHA-256，并要求 `decision_length >= known_acked_offset`。
6. **原子提交恢复点**：所有副本截断/采用新 GS 和恢复长度；NameNode 更新 block GS/length/checksum，recovery 进入 `COMPLETED`，lease 以新 epoch 恢复 `ACTIVE`；待复制任务和旧 packet 记账被释放。
7. **新管道续传缺失后缀**：客户端使用新 lease epoch、新 GS 和新 pipeline epoch 重建管道，从恢复长度对应序号重发未确认 packet；旧 seq 的迟到副本不会进入新 block。
8. **close 才声明完整**：close 后检查足够副本的长度和摘要一致，NameNode 才把 block 置为 `COMPLETE`、更新文件长度并关闭 lease；读取时再次校验元数据长度、副本长度和 checksum。任何不满足条件的恢复都显式失败，绝不返回不完整成功。

## 目录结构

| 路径 | 职责 |
| --- | --- |
| `hdfs_pipeline_recovery/models.py` | packet、ack、lease、pipeline、block、file、recovery、violation 等模型和枚举 |
| `hdfs_pipeline_recovery/bounded.py` | `ResourceBudget`、`BoundedMap`、`BoundedQueue`、`BoundedRing` 和 `MemoryLimits` |
| `hdfs_pipeline_recovery/authority.py` | 单调 GS 分配、lease 唯一所有者/fencing、NameNode 文件/block 元数据和恢复提交 |
| `hdfs_pipeline_recovery/storage.py` | DataNode 副本、连续偏移、checksum、恢复截断和新 GS 采纳 |
| `hdfs_pipeline_recovery/pipeline.py` | pipeline 注册、epoch 校验和按 block 批量围栏 |
| `hdfs_pipeline_recovery/cluster.py` | 集群装配、packet 统一入口、故障注入、三副本转发、close 提交、读取校验和不变量检查 |
| `hdfs_pipeline_recovery/client.py` | 客户端发送、ack 上下文校验、恢复后令牌切换和 close |
| `hdfs_pipeline_recovery/recovery.py` | 单飞 recovery、证据收集、公共前缀裁决、quorum/ deadline 和终态 |
| `hdfs_pipeline_recovery/scenario.py` | canonical 事故剧本、可配置场景和 24+ 随机混沌种子 |
| `hdfs_pipeline_recovery/naive.py` | 故意省略围栏的旧实现负面对照，复现全部题面违规 |
| `hdfs_pipeline_recovery/performance.py` | 确定性 SLO 成本模型和配对墙钟热路径基准 |
| `hdfs_pipeline_recovery/acceptance.py` | 严格验收、内存上限、并发隔离和 JSON 报告 |
| `hdfs_pipeline_recovery/__main__.py` | `demo`、`acceptance`、`benchmark`、`chaos` CLI |
| `tests/` | 24 个 `unittest` 用例，覆盖边界、协议、混沌、负面对照、SLO、恢复终态和 CLI |
| `run_checks.sh` | 编译、全部测试、demo、24 种子验收和基准报告 |

## 快速运行

```bash
# 无需安装依赖；使用系统 Python 3.8+
python3 -m unittest discover -s tests -p 'test_*.py' -v

# 一键执行编译、测试、demo、严格验收和 benchmark
bash run_checks.sh

# 只运行 canonical 事故（人类可读）
python3 -m hdfs_pipeline_recovery demo

# 输出 canonical + 负面对照 JSON
python3 -m hdfs_pipeline_recovery demo --json

# 生成严格验收报告（默认 24 个混沌种子）
python3 -m hdfs_pipeline_recovery acceptance \
  --chaos-cases 24 \
  --output artifacts/hdfs-acceptance-report.json

# 运行随机混沌矩阵
python3 -m hdfs_pipeline_recovery chaos --cases 24

# 生成 SLO 基准报告
python3 -m hdfs_pipeline_recovery benchmark \
  --output artifacts/benchmark-report.json
```

也可以直接调用根入口：

```bash
python3 run_acceptance.py artifacts/hdfs-acceptance-report.json
CHAOS_CASES=8 bash run_checks.sh
```

## 编程接口

```python
from hdfs_pipeline_recovery import (
    HdfsCluster,
    MemoryLimits,
    RecoveryCoordinator,
    run_canonical_scenario,
    run_unsafe_canonical,
)

safe_result = run_canonical_scenario()
assert safe_result.ok
assert all(check["passed"] for check in safe_result.checks)

unsafe = run_unsafe_canonical()
assert unsafe.reproduced
assert "STALE_PACKET_APPENDED" in unsafe.codes()

limits = MemoryLimits(
    max_pipelines=32,
    max_packets=8192,
    max_packet_bytes=64 * 1024 * 1024,
    max_leases=256,
    max_pending_replications=128,
    max_pending_replication_bytes=256 * 1024 * 1024,
    recovery_timeout_ms=10_000,
)
cluster = HdfsCluster(limits=limits)
writer = cluster.create_writer("/data/example.dat", "client-a")
cluster.create_pipeline(writer)
writer.send_data(0, b"hello HDFS", offset=0)
writer.close_write(10)
assert cluster.read_path("/data/example.dat") == b"hello HDFS"
```

## 验收证据

当前 `artifacts/hdfs-acceptance-report.json` 由代码重新生成，关键结果如下：

| 契约 | 阈值 | 实测 | 结果 |
| --- | --- | --- | --- |
| 自动化测试 | 全部通过 | 24/24 `unittest` | PASS |
| Canonical 检查 | 全部通过 | 28/28 项检查 | PASS |
| 混沌矩阵 | 全部种子安全收敛 | 24/24，恢复逻辑时长最大约 719 ms | PASS |
| 恢复时限 | `<= 10,000 ms` | canonical 660 ms；混沌最大值约 719 ms | PASS |
| 吞吐成本比 | `>= 0.70` 基线 | 确定性模型 `0.907618` | PASS |
| P99 开销比 | `<= 1.20x` | 确定性模型 `1.111123` | PASS |
| 负面对照 | 必须复现事故 | 7 类违规全部出现 | PASS |
| 内存上限检查 | 四类资源均可拒绝溢出 | 11/11 检查通过 | PASS |
| 并发隔离 | 不影响其他文件 | 8 个隔离文件全部正确；共享路径 1 个创建、3 个拒绝 | PASS |
| 元数据/数据一致 | 长度和摘要一致 | `cluster.check_invariants()` 为空 | PASS |

墙钟基准使用真实 SHA-256、`bytearray` 三副本追加和 `ResourceBudget` 记账；由于共享容器中的调度停顿会让单次 P99 抖动，验收硬闸门采用显式保守成本模型，墙钟样本写入 `artifacts/benchmark-report.json` 作为工程观察。`run_checks.sh` 会重新生成两份报告。

## 内存上限

`MemoryLimits` 默认值同时限制条目数和逻辑字节数；packet 字节按实际 payload 长度记账，其他记录按显式 `memory_bytes` 估算：

| 资源 | 默认条目上限 | 默认字节上限 | 溢出行为 |
| --- | ---: | ---: | --- |
| pipeline | 32 | 16 KiB 记账 | `CapacityExceeded` |
| packet | 8,192 | 64 MiB payload | `CapacityExceeded` |
| lease | 256 | 1 MiB | `CapacityExceeded` |
| 待复制 block | 128 | 256 MiB 逻辑 block 长度 | `CapacityExceeded` |
| 审计事件环 | 4,096 | 固定环，最旧记录丢弃并计数 | 不无限增长 |
| NameNode files/blocks | 1,024 / 4,096 | 32 MiB / 64 MiB 记账 | `CapacityExceeded` |
| DataNode replica | 每节点 256 MiB | 实际副本字节 | `CapacityExceeded` |

测试会直接填满这些容器并断言溢出；释放后额度可复用。验收并发场景结束后，资源快照中的当前值不会超过上限。

## 接入真实 HDFS 的映射

该参考模型中的闸门应映射到真实 HDFS 路径，而不是依赖本模拟器的内存结构：

- `GenerationAllocator` 对应 `BlockInfo`/`Block` generation stamp 与 lease recovery 中的 `updateBlockForPipeline`、`updateReplicaUnderRecovery`；每次恢复必须分配更大的 GS，DataNode 在 `BlockReceiver`/副本恢复路径拒绝旧 GS。
- `Lease` fence epoch 对应 NameNode lease 管理和恢复发起权；`internalReleaseLease` 应单飞，旧 client 的后续 RPC 使用旧 lease/block token 时被拒绝。
- `Pipeline` epoch 对应 pipeline ID、DataNode 拓扑版本和 block recovery 状态；packet/ack/close 应携带 pipeline 与 GS 身份，客户端 `AckProcessor` 在更新 `dataQueue`/`bytesAcked` 前校验当前管道。
- `RecoveryCoordinator` 对应 NameNode 触发的 lease recovery 与 primary DataNode 协调；恢复长度必须来自副本校验和公共前缀，而不是客户端最后一个 ack 或声明长度。
- `commit_close` 对应 `completeFile`/block commit：只有副本长度、checksum 和复制要求满足后才发布 `COMPLETE`，目录树长度与 `BlockInfo` 长度在同一元数据临界区更新。
- `BoundedMap`/`BoundedQueue` 对应客户端 `dataQueue`、DataNode packet 队列、NameNode pending recovery/replication 表和线程池队列；所有队列都需要条目/字节/等待时间上限和拒绝策略。

## 设计边界

- 这是离线协议验证器，不模拟真实 TCP 重传、磁盘 fsync、Raft/HA 日志复制或生产 HDFS 源码补丁。
- 确定性虚拟时钟用于复现交错和 10 秒预算；场景墙钟执行时间仅作为本地性能观察。
- 随机混沌使用固定种子，因此报告和测试可重复；修改种子范围可扩展故障矩阵。
