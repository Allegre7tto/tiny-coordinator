# P1 一致性问题修复设计

本文记录 Java 版评审发现的问题。Rust 实现保留这五项修复的目标；例如成员地址在
稳定配置生效时同步删除，快照由 runtime mailbox 采集。下文的 Java 接口属于当时的设计。

## 1. 愿景与范围

本设计修复代码评审中提出的 5 个 P1 一致性问题。它们都破坏「客户端观察到的结果必须与复制状态一致」这一核心不变量，涉及 Watch 投递、Lease 过期、Snapshot 配置、动态成员和响应 header 五个方面。

修复原则：不改变对外 proto 的请求/响应语义（仅新增内部命令字段），所有修复保持确定性——即相同日志序列在任何节点产生完全一致的状态与响应（AGENTS.md「相同日志序列必须产生完全一致的状态与响应」）。

## 2. 问题清单与根因

| # | 问题 | 根因位置 |
|---|------|---------|
| P1-1 | Watch 注册重复、乱序、丢失 | `WatchHub.subscribe()` 先入 map 再扫描 history；`CoordinatorGrpcApi.watch()` 的 `handle.set()` 晚于回放入队；`WatchHub.reset()` 清空 history |
| P1-2 | Lease 续期后被旧过期扫描撤销 | 过期命令只携带 ID（`CoordinatorNode.expireLeases()`），`expire()` 无条件 revoke |
| P1-3 | Snapshot 配置与 snapshot index 不匹配 | `RaftRuntime.snapshot()` 用入队时刻的 `publishedStatus.configuration()` 封装配 config，晚于状态机快照的采集时刻 |
| P1-4 | 动态成员 endpoint 不复制、本地预污染 | `memberAdd` 在共识前调 `node.addPeer()`；endpoint 不进 Raft；重启从静态配置重建 |
| P1-5 | Range/Watch 响应 header 与数据不一致 | `rangeResponse()` 扫描后读当前 revision；`emitWatch()` 用投递时全局 revision |

## 3. P1-1 Watch 注册一致性

### 3.1 单一锁串行化注册与发布

`WatchHub` 用一个锁（复用现有 `history` 锁对象）同时串行化：

- `activate()`（注册 + 回放扫描 + 入队）
- `publish()`（`history.addAll` + 向所有订阅 live 入队）

两个操作原子化后，事件不可能同时走 replay 与 live 两条路径：

- `activate` 先执行：回放扫描发生在任何后续 publish 的 `addAll` 之前，订阅入 map 后的事件只走 live 路径；
- `publish` 先执行：事件已进入 history，而订阅尚未入 map，之后 `activate` 的回放扫描必然覆盖它，只投递一次。

入队全部发生在锁内，队列 FIFO 保证批次间顺序。锁内只做入队（`offer`），不调用用户 consumer，避免持锁执行用户代码。

live 路径补上与回放一致的 `startRevision` 过滤（`current.modificationRevision() >= startRevision`），消除 startrev 超前时投递过旧事件的窗口。

### 3.2 两阶段订阅：register / activate

`subscribe()` 拆为两步：

```java
public Handle register(Consumer<List<Event>> consumer, Consumer<Throwable> errorConsumer);
public void activate(Handle handle, ByteKey start, ByteKey endExclusive,
        long startRevision, boolean includePrevious);
```

- `register()` 分配 id、构造 `Subscription`（`includePrevious`/key 范围在 activate 时设定），**不入 map、不回放**，立即返回 handle；
- API 层拿到 handle 后先 `handle.set(created)`，再调 `activate()`；
- `activate()` 在锁内：检查 `startRevision > compactedRevision`（超限则 `close` 并抛 `CompactedException`）→ 入 map → 扫描回放 → 入队。

不变量：任何投递（replay 或 live）都发生在 `activate()` 之后，此时 API 层的 handle 已就位，回调中 `handle.get()` 永不为 null，replay 不会整体丢失。

### 3.3 Snapshot restore 后重建事件历史

`reset()` 不再清空后留空，而是用恢复的 MVCC 版本链重建事件历史：

- 对每个 key 的版本链按时间序扫描，维护「最近一个 live 版本」`lastLive`；
- 对每个 `modificationRevision() > compactedRevision` 的版本 v 生成事件：
  - `type = v.tombstone() ? DELETE : PUT`
  - `current = v`，`previous = lastLive`（与 `put`/`delete` 构造事件时的 previous 语义一致：都是最近 live 版本，跳过 tombstone）
  - 更新 `lastLive = v.tombstone() ? null : v`
- 全部事件按 `(modificationRevision, key)` 排序后整体填入 history（同一 revision 内次序不影响正确性，回放按 `modRev >= startRev` 整体过滤）。

恢复后 `compactedRevision` 仍取快照值，因此任何被 `subscribe` 接受的 `startRev`（`> compactedRev`）都有事件可回放，不再出现「接受请求却无法回放」的静默丢失。

`CoordinatorStateMachine.restore()` 在交换完 mvcc/leases 引用后调用 `watches.reset(compactedRev, rebuiltEvents)`：现有订阅仍以「state machine restored」失败并清空（状态机身份已变，继续投递旧订阅不安全），随后以重建事件填充历史。

### 3.4 API 层改写

`CoordinatorGrpcApi.watch()` 的 CREATEREQ 分支改为：

```java
WatchHub.Handle created = watches.register(events -> { ...emitWatch... }, problem -> ...);
handle.set(created);
watches.activate(created, key, end, startrev, prevkv);
// 然后发送 created 响应
```

`activate` 抛 `CompactedException` 时需先 `created.close()` 再转错误，避免泄漏订阅。

### 3.5 测试（server 模块）

- 新增 `WatchHubTest`：
  - 并发交错（publish 先 / activate 先）下同一事件恰好投递一次、顺序正确；
  - live 路径的 `startRevision` 过滤；
  - `register` 后、`activate` 前不产生任何投递；
  - `reset(compactRev, events)` 后从 `startRev ∈ (compactRev, revision]` 订阅可完整回放。
- `CoordinatorStateMachineTest`：apply 若干写入 → 快照 → `restore` → 订阅旧 `startRev`，断言收到完整事件序列且 previous 语义正确（含 DELETE 后 PUT 的 previous 为 null）。

## 4. P1-2 Lease 过期条件化

### 4.1 过期命令携带观察时刻的 deadline

proto 扩展（仅内部命令）：

```proto
message LeaseExpireCommand {
  repeated int64 ids = 1;
  repeated int64 deadlines_epoch_millis = 2;  // 与 ids 平行的扫描时观察值
}
```

- `LeaseRegistry.expiredAt(long now)` → 改为返回 `List<LeaseRef>`（`record LeaseRef(long id, long deadlineEpochMillis)`），保持按 id 排序；
- `CoordinatorNode.expireLeases()` 把 `(id, deadline)` 对填入命令，不再只填 id。

### 4.2 apply 时条件删除

`expire()` 对每个 `(id, observedDeadline)`：

```
若 leases 无该 id           → 跳过（已被显式 revoke）
否则若 current.deadline <= observedDeadline → revoke（未续期，确实过期）
否则                        → 跳过（KeepAlive 已把 deadline 推前）
```

正确性依赖 `keepAlive()` 强制 `deadline` 严格递增的现有不变量：deadline 相等意味着自扫描后从未续期。两次过期扫描携带同一观察值时，第一次 revoke 后第二次因 `hasLease == false` 跳过，幂等。

### 4.3 测试

- `CoordinatorStateMachineTest`：
  - 过期命令先于 KeepAlive 提交 → revoke；
  - KeepAlive 先于过期命令提交（携带旧 deadline）→ lease 与附着键存活；
  - lease 已显式 revoke 后应用过期命令 → 无副作用；
  - 两次相同过期命令 → 第二次无副作用（幂等）。

## 5. P1-3 Snapshot 配置一致性

### 5.1 采集移入 mailbox

`RaftRuntime.snapshot(index, term, bytes)` 及其「先采集状态、后读当前配置」的窗口被整体移除。改为：

- `RaftEvent.SnapshotCreated(RaftSnapshot)` → `SnapshotRequest(SnapshotSupplier supplier)`，其中

```java
// raft 模块内定义
public interface SnapshotSupplier {
    SnapshotData snapshot();  // SnapshotData(index, term, bytes) 为 raft 侧 record
}
```

- `RaftCore.handle(SnapshotRequest)`（即 `onSnapshotCreated` 改造）：
  1. 同步调用 `supplier.snapshot()`；
  2. 校验 `index == appliedIndex && term == termAt(index)`（状态机与核心的 applied 位置必须严格同步，校验失败即视为不一致，抛异常进入 runtime 故障路径）；
  3. 用 `this.configuration`（恒等于 appliedIndex 处生效的配置）构造 `RaftSnapshot(index, term, configuration, bytes)`；
  4. 沿用现有检查：`index > snapshotIndex` 且 `<= appliedIndex`，然后 `compactLog`、更新 `snapshotIndex`、产出 `SaveSnapshot` 与 `Persist`。

由于 `supplier` 在 mailbox 线程内同步执行，`handle()` 期间 `appliedIndex`/`configuration` 不可能被并发修改，状态字节与配置天然对齐。`CoordinatorStateMachine.snapshot()` 是纯内存编码（`CoordinatorSnapshotCodec.encode`），不破坏 raft 模块的确定性要求。

### 5.2 调用链

- `RaftRuntime.requestSnapshot(SnapshotSupplier)`：enqueue `SnapshotRequest`；
- `CoordinatorNode.createSnapshot()`：节流判断（`appliedIndex - lastSnapshottedIndex >= 1000`）保留在调度线程，实际采集改为构造 supplier 传入 `runtime.requestSnapshot(supplier)`；
- `RaftRuntime` 不再读取 `publishedStatus.configuration()` 参与快照构造。

### 5.3 测试

- `RaftCoreTest`（raft 模块）：
  - leader 提交 `ChangeMembership` 使配置变为 `{1,2}` 后，`handle(SnapshotRequest)` 生成的 `RaftSnapshot.configuration()` 等于快照 index 处的配置（提交 stable 配置之后为 `{1,2}`，且在快照 index 之后追加了更新的命令/配置也不影响该值）；
  - `index != appliedIndex` 或 `term != termAt(index)` 时抛异常；
  - `index <= snapshotIndex` 或 `> appliedIndex` 被忽略的现有行为保留。
- `RaftRuntimeSnapshotTest` 或新增 runtime 测试：`requestSnapshot` 流程端到端（supplier 返回值进入 `SaveSnapshot`）。

## 6. P1-4 动态成员通过 Raft 复制

### 6.1 状态机持有成员表

`CoordinatorStateMachine` 新增不可变替换式成员表：

- 构造参数增加初始成员表（`CoordinatorNode` 从 `raft.members` 静态配置解析后传入，作为唯一播种来源，各节点配置一致因此安全）；
- 新增复制命令（内部命令，proto）：

```proto
message MemberAddCommand {
  int64 id = 1;
  string endpoint = 2;
}
message MemberRemoveCommand {
  int64 id = 1;
}
```

- `apply` 处理：
  - `MEMBER_ADD`：`id > 0`、endpoint 非空、id 不存在 → 写入；否则抛 `IllegalArgumentException`（转为 Failure 结果，不产生副作用）；
  - `MEMBER_REMOVE`：id 存在且非本地节点规则由 API 层保证，apply 校验 id 存在，不存在 → Failure；
  - 成功时返回新结果类型 `StateMachineResult.Member(List<MemberEntry> members, long revision)`（供 `replicate()` 的请求-结果映射完成），revision 取 `mvcc.revision()`（不变更）；
  - 成员命令不消费 MVCC revision、不产生 Watch 事件（与 `JOINT_CONFIG`/`STABLE_CONFIG` 日志条目一致，AGENTS.md「成员变更不产生业务事件」的语义）；
- 暴露 `members()`（不可变视图）与 `lastMembershipChangeRevision()` 之类的辅助信息（如需要）；
- apply 成员命令成功后触发一次 `Consumer<Map<Long,String>>` 回调（构造时注入，`CoordinatorNode` 提供），用于 transport 同步。

### 6.2 Snapshot 编解码

`CoordinatorSnapshotCodec` 版本升级（`VERSION = 2`），在 leases 之后追加成员区段（`(count, id, endpoint)` 序列），`decode` 严格校验存在且无尾随字节。旧版本快照直接拒绝（学习项目，无灰度需求）。

### 6.3 transport 派生视图

`GrpcRaftTransport` 的 peer 集合不再是独立真值，而是状态机成员表的派生视图：

- 启动（`CoordinatorNode.start()`）：
  - 无快照：状态机以静态配置播种，transport 由播种结果构建；
  - 有快照：`stateMachine.restore()` 后成员表来自快照，transport 由恢复结果构建（跳过本地节点自身）；
- 运行期：apply 成员命令的回调对每个节点同步 `transport.addPeer/removePeer`；
- `CoordinatorNode.members()` 改读状态机成员表（`Map.copyOf`），`addPeer/removePeer` 两个直接变更本地表的旧方法删除。

### 6.4 API 流程

`memberAdd`（`CoordinatorGrpcApi`）：

1. 校验请求（id 为正、恰一个 peer URL、id != 本地节点 id）；
2. `node.replicate(MemberAddCommand)` — 先复制 endpoint，leader 在 apply 后即可向新 learner 复制日志；
3. 成功后 `node.changeMembership(voters ∪ {id}, Set.of())`；
4. 失败（非 leader/变更进行中）→ 直接 onError，**本地不产生任何污染**；
5. 成功 → `memberChange()` 读状态机成员表响应。

`memberRemove`：

1. 校验 id 在状态机成员表且移除后 voters 非空；
2. `node.changeMembership(voters ∖ {id}, Set.of())` — 先摘除投票权；
3. 成功后 `node.replicate(MemberRemoveCommand)` — 再删除 endpoint；
4. 响应读状态机成员表。

顺序选择的依据：add 时 leader 需要新节点 endpoint 才能开始复制（先 endpoint 后投票权）；remove 时若 endpoint 删除失败，最坏是多出一个「已无投票权但仍在列表」的成员，不会影响复制（先投票权后 endpoint）。

### 6.5 已知边界（本设计不解决）

- 新节点加入的引导方式仍是运维配置 `raft.members`（要求包含自身），与现状一致；
- 成员变更进行中（joint 阶段）并发第二次变更被 RaftCore 拒绝，API 层返回 ABORTED 由客户端重试。

### 6.6 测试

- `CoordinatorStateMachineTest`：
  - add/remove 应用到成员表；非法 add（重复 id、非法 endpoint）→ Failure 且无副作用；
  - 快照往返：成员表随快照 encode/decode/restore 保持；
  - 成员命令不产生 Watch 事件、不推进 revision。
- `GrpcRegistrationTest` 或新增 server 测试：成员命令 apply 后回调触发、`members()` 与 transport 视图一致。
- testkit（`FaultInjectionTest` 风格）：
  - 三节点 cluster，`memberAdd` 提交后所有节点 `members()` 一致；
  - 重启（含快照恢复）后成员表从快照重建，transport 指向恢复后的 peer；
  - 请求发给 follower → 返回 NOT_LEADER，发起节点本地状态无变化。

## 7. P1-5 响应 header 与数据对齐

### 7.1 Range 携带生效 revision

`MvccStore.Range` 增加 `revision` 字段（本次读取实际生效的目标 revision，`atRevision == 0` 时解析为扫描时可见 revision）：

- `CoordinatorStateMachine.range()`/`rangeUnlocked()` 构造时填入；
- `CoordinatorGrpcApi.rangeResponse()` 的 header 改用 `range.revision()`；
- txn 内 range 的 `OperationResponse` 中的 `RangeResponse` header 同步修正（当前读全局 revision，是同类缺陷）。

### 7.2 Watch 批次 header

`emitWatch()` 的 header 改用批次最后一个事件的 `current().modificationRevision()`：

- 单次 apply 的所有事件共享同一 `modificationRevision`（put/delete/txn/revoke/expire 均用同一 write revision 构造事件）；
- 回放批次可能跨越多个 apply，末元素即批次最大 revision——「本响应已覆盖到 revision R，续 watch 从 R+1 开始」的语义对客户端成立。

### 7.3 测试

- `CoordinatorStateMachineTest`：`range()` 返回的 `Range.revision` 等于读取时刻的 revision；txn 内 range 的 revision 等于 txn revision；
- `WatchHubTest`：单批次事件 modRev 一致；回放批次 header 语义（取最大 modRev）由 API 层测试或状态机测试覆盖。

## 8. 实施顺序

| 阶段 | 内容 | 模块 | 依赖 |
|------|------|------|------|
| 1 | P1-5 header 对齐（Range.revision + emitWatch） | server | 无 |
| 2 | P1-1 Watch（锁 + register/activate + restore 重建） | server | 无 |
| 3 | P1-2 Lease 条件过期 | proto + server | 无 |
| 4 | P1-4 动态成员（状态机成员表 + 命令 + 快照 + transport 派生） | proto + server + runtime | 无 |
| 5 | P1-3 快照配置（mailbox 内采集） | raft + runtime + server | 无 |

阶段间无强依赖，但 1→2→3→4→5 的顺序让每次改动和测试都在已稳定的基础上叠加。

## 9. 验证

- `mvn test`（全模块，含新增 `WatchHubTest` 与各模块增补用例）；
- 按 AGENTS.md：raft 行为 → `raft` 确定性测试；重启/快照/时钟/成员变更 → `testkit`；业务规则 → `server`；
- 变更后再次人工复查 5 个 P1 对应的代码路径（`WatchHub`、`expireLeases`、`createSnapshot`、`memberAdd/Remove`、`rangeResponse/emitWatch`）。
