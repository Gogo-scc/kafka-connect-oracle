# CDC Recovery Capability Report
## kafka-connect-oracle · Oracle LogMiner 状态管理架构审计

**审计版本**: v1.0.71  
**审计日期**: 2026-08-25  
**分析范围**: 全量源码（10 个 Java 类，1 个配置文件）

---

## 目录

1. [Offset 保存机制](#1-offset-保存机制)
2. [Offset 保存内容](#2-offset-保存内容)
3. [reset.offset 参数详解](#3-resetoffset-参数详解)
4. [Connector 重启恢复逻辑](#4-connector-重启恢复逻辑)
5. [异常场景恢复分析](#5-异常场景恢复分析)
6. [架构缺陷汇总](#6-架构缺陷汇总)
7. [改进建议](#7-改进建议)

---

## 1. Offset 保存机制

### 1.1 存储载体

Connector **不自己管理** offset 持久化。它依赖 **Kafka Connect 框架**内置的 offset 存储机制：

- **存储位置**: Kafka 内部 topic，默认名为 `connect-offsets`（可通过 Worker 配置 `offset.storage.topic` 修改）
- **存储格式**: Kafka Connect 自动将每条 `SourceRecord` 中携带的 `partition` 和 `offset` Map 序列化写入该 topic
- **提交时机**: 框架异步、周期性提交（默认每 60 秒，由 Worker 的 `offset.flush.interval.ms` 控制），并非每条消息都即时落盘

### 1.2 代码路径

**每条 SourceRecord 的 offset 由以下方法构造**（两处，逻辑完全相同）:

```
// OracleSourceTask.java（pre-19c 路径）
private Map<String,String> sourceOffset(Long scnPosition, Long commitScnPosition, String rowId) {
    Map<String,String> offSet = new HashMap<>();
    offSet.put("scnposition",       scnPosition.toString());
    offSet.put("commitscnposition", commitScnPosition.toString());
    offSet.put("rowid",             rowId);
    return offSet;
}

// LogMinerThread.java（19c+ 路径，完全相同的实现）
```

**Partition 键（标识哪个 connector 实例）**:

```
{"logminer": "<db.name.alias>"}
```

### 1.3 保证语义

Kafka Connect Source Connector 提供 **至少一次（at-least-once）** 交付语义：
- Kafka 写入成功后，offset 才有机会被提交
- 若 offset 提交周期内 connector 崩溃，上次 offset 到崩溃点之间的记录会在重启后 **重复发送**

---

## 2. Offset 保存内容

| 字段名 | 常量 | 类型 | 含义 |
|--------|------|------|------|
| `scnposition` | `POSITION_FIELD` | Long (String 序列化) | 当前 DML 行的 Oracle SCN |
| `commitscnposition` | `COMMITSCN_POSITION_FIELD` | Long (String 序列化) | 该行所属事务的 Commit SCN |
| `rowid` | `ROWID_POSITION_FIELD` | String | 该行的 Oracle ROWID |

### 2.1 未保存的内容（关键）

| 信息类型 | 是否保存 | 影响 |
|---------|---------|------|
| Kafka topic offset | ❌ | 无法从 Kafka 侧反向推断恢复点 |
| Timestamp（时间戳） | ❌ | 不能按时间点恢复 |
| Redo log sequence | ❌ | 不能直接定位 redo 文件 |
| 事务内行序号 | ❌ | 依赖 rowId 作为去重键 |
| 未提交事务缓冲 | ❌ | `trnCollection`（内存 HashMap）随进程消亡 |

### 2.2 两种运行模式下 offset 的差异

**Pre-19c 模式（CONTINUOUS_MINE）**

- `scnposition` = 该 DML 行自身的 SCN
- `commitscnposition` = 该行的 `COMMIT_SCN`（LogMiner 列）
- 重启时用 `LASTSCN_STARTPOS` 将 scnposition 映射回所在 redo 文件的 `FIRST_CHANGE#`，然后从文件头开始挖掘，用 `(scn, commitScn, rowId)` 三元组跳过已处理记录

**19c+ 模式（LogMinerThread，无 CONTINUOUS_MINE）**

- 同样存 `(scnposition, commitscnposition, rowid)`
- **重启时直接用 `commitscnposition` 作为 STARTSCN**（代码：`if (oraDeSupportCM) streamOffsetScn = streamOffsetCommitScn`）
- LogMinerThread 始终将 `skipRecord = false`，即**无跳过机制**，从 commitScn 往后全量重放

---

## 3. reset.offset 参数详解

### 3.1 配置定义

```properties
# OracleSourceConnector.properties
reset.offset=true    # Boolean，HIGH 优先级
start.scn=           # String，LOW 优先级，默认空字符串
```

### 3.2 执行逻辑（OracleSourceTask.start()）

参数优先级从高到低：

```
┌─────────────────────────────────────────────────────────┐
│ 1. 读取 Kafka Connect 中已存储的 offset                   │
│    streamOffsetScn = lastRecordedOffset                 │
│    streamOffsetCommitScn = commitScnPositionObject      │
│    streamOffsetRowId = rowIdPositionObject              │
├─────────────────────────────────────────────────────────┤
│ 2. 若 start.scn != ""（明确指定）                         │
│    streamOffsetScn = Long.parseLong(startSCN)           │
│    skipRecord = false  ← 不跳过，直接从此 SCN 开始        │
├─────────────────────────────────────────────────────────┤
│ 3. 若 reset.offset == true（优先级低于 start.scn）        │
│    streamOffsetScn = 0L                                 │
│    streamOffsetCommitScn = 0L                           │
│    streamOffsetRowId = ""                               │
├─────────────────────────────────────────────────────────┤
│ 4. 若 streamOffsetScn == 0L（经过上述步骤后仍为 0）        │
│    skipRecord = false                                   │
│    streamOffsetScn = SELECT min(current_scn)            │
│                      FROM gv$database                   │
└─────────────────────────────────────────────────────────┘
```

### 3.3 reset.offset 的实际效果

| 行为 | 说明 |
|------|------|
| 清除内存中的 offset | ✅ 将内存变量归零 |
| 清除 Kafka 中持久化的 offset | ❌ **不清除**，仍保留在 `connect-offsets` topic |
| 下次重启不再生效 | ⚠️ 若再次重启且 `reset.offset=true` 未改回，将再次从当前 SCN 开始 |
| 历史数据丢失 | ✅ 永久跳过重置前的所有变更 |

> **重要**: `reset.offset=true` 必须在用完一次后立即改回 `false`，否则每次 connector 重启都会丢失历史数据。

---

## 4. Connector 重启恢复逻辑

### 4.1 完整启动流程图

```
OracleSourceTask.start()
        │
        ▼
读取 Kafka Connect offset storage
   partition = {"logminer": dbName}
   offset    = {scnposition, commitscnposition, rowid}
        │
        ├── offset 为 null（全新或 reset 后）
        │      │
        │      └── streamOffsetScn = 0
        │
        └── offset 不为 null
               │
               ├── [pre-19c] streamOffsetScn  = scnposition
               │            streamOffsetCtrl  = scnposition（用于 skip）
               │
               └── [19c+]  streamOffsetScn = commitscnposition
                            ← 关键：使用 commit SCN，而非行 SCN
        │
        ▼
应用覆盖参数
   if start.scn != "" → streamOffsetScn = start.scn, skipRecord=false
   if reset.offset    → streamOffsetScn = 0
        │
        ▼
streamOffsetScn == 0？
   是 → SELECT min(current_scn) FROM gv$database → skipRecord=false
   否 → [pre-19c] LASTSCN_STARTPOS 查找 redo 文件 FIRST_CHANGE#
               → skipRecord = true（将跳过至上次位置）
        │
        ▼
DBMS_LOGMNR.START_LOGMNR(STARTSCN => streamOffsetScn)
        │
        ├── [pre-19c] 在 poll() 中逐行检查，跳过直到匹配
        │             (scn==streamOffsetCtrl && commitScn==streamOffsetCommitScn
        │              && rowId==streamOffsetRowId && !csf)
        │             然后开始正常发送
        │
        └── [19c+]  LogMinerThread.skipRecord 强制=false
                    WHERE scn > streamOffsetScn（即 commitScn）
                    重新缓冲所有未提交事务
```

### 4.2 STARTSCN 的决策表

| 情况 | STARTSCN 来源 |
|------|--------------|
| 全新启动，无历史 offset | `min(current_scn) FROM gv$database` |
| 有历史 offset，pre-19c | `FIRST_CHANGE#` of redo log containing stored scnposition |
| 有历史 offset，19c+ | `commitscnposition`（上次成功提交事务的 commit SCN） |
| `start.scn` 参数指定 | 参数值，直接使用 |
| `reset.offset=true` | `min(current_scn) FROM gv$database` |

### 4.3 数据丢失风险点

**风险点 1：Kafka offset flush 周期**

Kafka Connect 框架每 `offset.flush.interval.ms`（默认 60000ms）刷新一次 offset。若 connector 在两次 flush 之间崩溃：
- 上一次 flush 之后发送的记录，在重启后会 **重复发送**（at-least-once）
- 不会丢失数据，但会产生重复

**风险点 2：19c+ 模式的无跳过机制**

19c+ 模式 `skipRecord` 始终为 `false`，从 `commitScn` 开始全量重放。若该 commitScn 对应的事务记录已发送到 Kafka 但 offset 尚未 flush：
- 重启后同一事务的记录会再次发送 → **重复数据**

**风险点 3：内存事务缓冲丢失**

19c+ 模式在 `trnCollection`（LinkedHashMap）中缓冲未提交事务。connector 停止时这些数据全部丢失。重启后 LogMiner 会从 `commitScn` 重新扫描并重建缓冲，**不会丢失数据**，但会增加重启延迟（需要重新扫描 commitScn 之后的所有 START/DML 记录）。

---

## 5. 异常场景恢复分析

### 场景 1：Connector 运行一天后突然停止

**描述**: Connector 正常运行 24 小时后因为进程崩溃、OOM、主机宕机等原因突然终止。

#### 技术过程

```
停止时刻：
  - Kafka Connect 最后一次 offset flush 时间点 = T_last_flush
  - 进程终止时间点 = T_stop
  - T_stop - T_last_flush 最大 = offset.flush.interval.ms（默认 60s）
  - 该窗口内已发送但未被 offset flush 的记录：可能重复
```

**存储在 Kafka Connect 中的 offset**：指向 T_last_flush 时刻的 (scnposition, commitscnposition, rowid)

**重启时**：从 T_last_flush 对应的 SCN 开始重新挖掘

#### 评估

| 维度 | 结论 |
|------|------|
| 能否恢复 | ✅ **可以恢复**，前提是 T_last_flush 对应的 redo/archive log 仍然可用 |
| 是否丢数据 | ✅ **不丢数据**（at-least-once 保证） |
| 是否重复数据 | ⚠️ **可能少量重复**（T_last_flush 到 T_stop 之间已发送的记录） |
| 重复量 | 最多 60 秒内的写入量（与 `offset.flush.interval.ms` 正相关） |

**操作建议**: 无需手动干预，直接重启 connector 即可。下游消费者应具备幂等处理能力。

---

### 场景 2：停止 30 分钟后重新启动

**描述**: Connector 停止后，中断 30 分钟，然后重启。期间 Oracle 数据库持续有写入。

#### 技术过程

```
T_stop:    Connector 停止，Oracle SCN = S1
T_restart: 30 分钟后重启，Oracle SCN = S2

关键问题：
  - S1 对应的 redo log 是否还在？（online redo log 或已归档）
  - 从 S1 到 S2 之间的变更能否被 LogMiner 扫描到？
```

**Pre-19c 路径**:
1. 读取存储的 scnposition = S1_row
2. `LASTSCN_STARTPOS`: 查询 `v$log` 和 `v$archived_log` 中包含 S1_row 的文件
3. 若 30 分钟内 redo log 已切换并归档 → 从归档日志挖掘
4. 若归档日志未被删除 → 正常恢复

**19c+ 路径**:
1. 读取存储的 commitscnposition = S1_commit
2. `getLogFilesV2(S1_commit)`: 查询包含 S1_commit 的归档/在线日志
3. 添加文件后，LogMiner 从 S1_commit 开始挖掘
4. 30 分钟内的所有变更（S1_commit → S2）全部被捕获

#### 评估

| 维度 | 结论 |
|------|------|
| 能否恢复 | ✅ **通常可以恢复**（30 分钟内归档日志基本不会被清除） |
| 是否丢数据 | ✅ **不丢数据**，中断期间的 Oracle 变更会被补齐 |
| 是否重复数据 | ⚠️ **场景 1 中相同的少量重复**（offset flush 窗口内） |
| 关键依赖 | Oracle 归档日志保留策略（`ARCHIVELOG DELETION POLICY`）必须 > 30 分钟 |

**操作建议**: 确认归档日志保留策略后直接重启。重启后 connector 会自动补齐中断期间的变更。

---

### 场景 3：Kafka 正常，但 Consumer 异常

**描述**: Connector 正常运行，数据写入 Kafka 成功，但下游 Consumer（如 Flink、Spark、另一 Kafka Connect Sink）出现异常或停止消费。

#### 技术过程

```
Connector (Source) → Kafka topic → Consumer (Sink/App)

Kafka Source Connector 的视角：
  - 只关心写入 Kafka 是否成功
  - 不感知 Consumer 状态
  - offset 存储在 connect-offsets（Source 侧）
  - Consumer 有自己独立的 consumer group offset（Consumer 侧）
```

Consumer 的 offset 存储在 Kafka 的 `__consumer_offsets` topic 中，与 connector 的 `connect-offsets` 完全独立。

#### 评估

| 维度 | 结论 |
|------|------|
| Connector 能否继续运行 | ✅ **完全不受影响**，Connector 持续向 Kafka 写入 |
| Source 侧数据丢失 | ✅ **不丢失**，Kafka 按 retention 保留所有消息 |
| Consumer 能否恢复 | ⚠️ **取决于 Consumer 的 offset 管理策略** |
| 数据丢失（Consumer 侧） | ⚠️ **若 Consumer 使用 `auto.offset.reset=latest` 且无已提交 offset，则丢失** |
| 重复数据（Consumer 侧） | ⚠️ **若 Consumer 崩溃前未提交 offset，重启后会重复消费** |

#### Consumer 侧恢复矩阵

| Consumer offset 状态 | `auto.offset.reset` | 恢复结果 |
|---------------------|--------------------|---------| 
| 有已提交 offset | 任意 | 从上次提交位置恢复，可能少量重复 |
| 无已提交 offset | `earliest` | 从 topic 最早消息开始，大量重复 |
| 无已提交 offset | `latest` | 从最新消息开始，**丢失中断期间所有数据** |

**操作建议**: Consumer 应使用 `enable.auto.commit=false` + 手动提交 offset，并配合幂等写入目标存储（如 upsert 语义）。

---

### 场景 4：Oracle Archive Log 已经切换

**描述**: Connector 停止一段时间，重启时发现存储的 offset SCN 对应的 Oracle Archive Log 文件已被删除（超出保留期、DBA 手动清理、RMAN 清理等）。

#### 技术过程

**Pre-19c 路径的失败链**:

```sql
-- LASTSCN_STARTPOS 查询
SELECT min(FIRST_CHANGE#) FROM (
  SELECT FIRST_CHANGE# FROM v$log 
    WHERE ? BETWEEN FIRST_CHANGE# AND NEXT_CHANGE#
  UNION
  SELECT FIRST_CHANGE# FROM v$archived_log 
    WHERE ? BETWEEN FIRST_CHANGE# AND NEXT_CHANGE# 
    AND standby_dest='NO'
)
-- 若归档日志已删除，此查询返回 0 行
-- → lastScnFirstPosRSet.next() 不执行
-- → streamOffsetScn 保持原值（已删除的 SCN）
-- → DBMS_LOGMNR.START_LOGMNR(STARTSCN => <deleted_scn>) 
-- → 抛出 ORA-01291: missing logfile 或类似错误
-- → ConnectException → Connector 崩溃
```

**19c+ 路径的失败链**:

```java
// OracleSqlUtils.getLogFilesV2(conn, commitScn)
// LOGMINER_LOG_FILES_LOG$ 查询 v$archived_log（已删除记录不存在）
// logFilesBase = []（空列表）
// logFilesLogmnr = []（没有预先注册的文件）
// logFilesBase.equals(logFilesLogmnr) == true → 跳过文件添加
// 返回 false（newLogFilesExists = false）

// LogMinerThread 中：
if (newLogFilesExists) {    // false → 跳过 START_LOGMNR
    logMinerStartStmt.execute();
}
// 直接执行 logMinerSelect（WHERE scn > commitScn）
// 没有注册任何日志文件 → ORA-01306: dbms_logmnr.start_logmnr() not yet called
// 或返回空结果集 → 进入 iError 重试循环
// iError > 10 → 线程退出 → connector 僵死（不再产生记录）
```

#### 评估

| 维度 | 结论 |
|------|------|
| 能否自动恢复 | ❌ **不能**，必须人工干预 |
| 是否丢数据 | ❌ **必然丢失** offset SCN 到归档删除点之间的所有变更 |
| 是否重复数据 | 不适用（已无法正常运行） |
| 触发条件 | archive log 保留期 < connector 停止时长 |

#### 处理方式（人工介入）

```
方案 A（接受数据丢失，从当前 SCN 继续）：
  reset.offset=true 重启 → 从当前数据库 SCN 开始
  代价：中断期间所有 Oracle 变更永久丢失

方案 B（尽量减少丢失，指定最近可用 SCN）：
  1. 找到最早可用归档日志的 FIRST_CHANGE#：
     SELECT min(FIRST_CHANGE#) FROM v$archived_log WHERE standby_dest='NO'
  2. 设置 start.scn=<FIRST_CHANGE#>
  3. 重启 connector
  代价：可能有大量重复数据（需要下游幂等处理）

方案 C（数据回填）：
  1. 从其他数据源（备库、数据库备份、应用日志）获取中断期间变更
  2. 手动写入 Kafka topic
  3. 使用 reset.offset 从当前 SCN 重新启动 connector
```

---

## 6. 架构缺陷汇总

### 6.1 严重缺陷（P0）

| # | 缺陷描述 | 影响 |
|---|---------|------|
| D1 | **19c+ 模式无跳过机制**：`skipRecord` 强制设为 `false`，从 commitScn 全量重放 | 每次重启必然产生重复数据 |
| D2 | **归档日志删除无保护**：存储的 SCN 对应归档删除后，connector 崩溃或僵死 | 长时间中断后无法自动恢复 |
| D3 | **reset.offset 不清除 Kafka 中的 offset**：仅清除内存变量，下次改回 `false` 后仍会读取旧 offset | 行为混乱，难以预期 |

### 6.2 中等缺陷（P1）

| # | 缺陷描述 | 影响 |
|---|---------|------|
| D4 | **内存事务缓冲无持久化**：19c+ 模式 `trnCollection` 随进程消亡 | 长事务重启后需要重新扫描 LogMiner，增加延迟 |
| D5 | **offset 不含时间戳**：无法按时间点恢复，运维困难 | 故障定位和恢复依赖 DBA 手动查询 SCN |
| D6 | **RBASQN 序列号缺口检测不完整**：跳出内循环但不更新 `streamOffsetScn`，下次从原 commitScn 重新 mining | 可能产生大量重复数据 |
| D7 | **单任务设计**：`tasks.max` 强制为 1，无水平扩展能力 | 高吞吐场景下成为瓶颈 |

### 6.3 低等缺陷（P2）

| # | 缺陷描述 | 影响 |
|---|---------|------|
| D8 | **stop() 方法不处理 19c+ 模式**：直接调用 `logMinerSelect.cancel()` 但 19c+ 没有这个资源 | 停止时可能抛出 NPE |
| D9 | **无 metrics / 监控接口** | 无法监控 lag、offset 进度 |

---

## 7. 改进建议

### 7.1 短期（不修改核心架构）

1. **将 `offset.flush.interval.ms` 调小**（如 10000ms），减少崩溃时的潜在重复窗口
2. **建立归档日志保留监控**，确保保留期 >> 最大可接受停机时间
3. **将 `reset.offset` 使用流程文档化**，使用后立即改回 `false` 并重新部署
4. **在 connector 配置中记录当前 SCN 到外部系统**（如 CMDB），便于故障恢复

### 7.2 中期（代码级改进）

1. **为 19c+ 模式补充 skipRecord 机制**：恢复时用 `(scn, commitScn, rowId)` 三元组跳过已发送记录，与 pre-19c 保持一致
2. **offset 中增加 timestamp 字段**：记录最后处理行的 Oracle TIMESTAMP，便于运维和监控
3. **归档日志检测前置**：在 `start()` 阶段检测目标 SCN 是否可达，不可达时抛出明确异常而非运行时崩溃
4. **修复 `stop()` 的 NullPointerException 风险**：19c+ 路径不应调用 `logMinerSelect.cancel()`

### 7.3 长期（架构改进）

1. **引入 WAL 检查点机制**：定期将 offset + 事务缓冲状态持久化到外部存储（如 ZooKeeper、数据库表）
2. **支持时间戳恢复**：通过 `TIMESTAMP_TO_SCN()` 将配置的时间点转换为 SCN，支持按时间点恢复
3. **迁移到成熟 CDC 框架**：考虑 Debezium Oracle Connector，其状态管理和恢复机制更完善

---

## 附录：关键代码位置速查

| 功能 | 文件 | 行号 |
|------|------|------|
| Offset 读取 | `OracleSourceTask.java` | 130–150 |
| SCN 决策逻辑 | `OracleSourceTask.java` | 151–185 |
| skipRecord 设置（pre-19c）| `OracleSourceTask.java` | 128, 155 |
| skipRecord 设置（19c+）| `LogMinerThread.java` | 107 |
| Offset 写入（pre-19c）| `OracleSourceTask.java` | 270–276 |
| Offset 写入（19c+）| `LogMinerThread.java` | 307–314 |
| 归档日志查找 | `OracleSqlUtils.java` | 24–66 |
| LogMiner SQL | `OracleConnectorSQL.java` | 5–12 |
| reset.offset 执行 | `OracleSourceTask.java` | 175–179 |
| 事务缓冲（19c+）| `LogMinerThread.java` | 76–78, 152–259 |

---

*报告生成时间：2026-08-25*  
*分析人：Cursor Cloud Agent*
