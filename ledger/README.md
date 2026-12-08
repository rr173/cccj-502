# `ledger` — Pebble 分片账簿与可命名审计冻结视图

`github.com/cockroachdb/pebble/ledger` 在多个独立 Pebble 分片之上实现了一个
分片账簿，并提供持久化、可重启重开、可独立删除的命名审计冻结视图。

## 目录布局

```text
<root>/
  topology.json                 # 分片序号 -> 当前物理目录的持久映射（换盘发布点）
  shards/
    shard-00/            # 活动分片 0 的 Pebble 数据库（默认位置）
    shard-01/            # 活动分片 1 的 Pebble 数据库
  migrations/
    mig-<token>.json     # 每次换盘的 durable 记录（请求、新旧目录、阶段、进度）
  freezes/
    freeze-<base64(name)>/
      freeze.json        # 冻结名称、创建时间、分片 checkpoint 清单
      shard-00/          # 分片 0 的只读 Pebble checkpoint
      shard-01/          # 分片 1 的只读 Pebble checkpoint
```

`topology.json` 不存在时，每个分片默认仍位于 `shards/shard-XX`，因此旧账簿
无需迁移即可打开。换盘成功后拓扑中的对应条目原子改写为新目录；账簿根目录
始终是重开的唯一入口。

冻结目录名使用 URL-safe Base64 编码，因此中文名称、空格和标点都可以作为
冻结名；`freeze.json` 中保存原始名称。

## 基本用法

```go
ctx := context.Background()

l, err := ledger.Open("/var/lib/ledger", &ledger.Config{
    ShardCount: 2, // 默认为 2
})
if err != nil {
    log.Fatal(err)
}
defer l.Close()

alice := ledger.AccountRef{Shard: 0, Account: "alice"}
bob := ledger.AccountRef{Shard: 1, Account: "bob"}

if err := l.CreateAccount(ctx, alice, 1000); err != nil {
    log.Fatal(err)
}
if err := l.CreateAccount(ctx, bob, 0); err != nil {
    log.Fatal(err)
}

txn, err := l.Transfer(ctx, ledger.TransferRequest{
    ID:     "transfer-0001", // 可省略；省略时生成全局唯一 ID
    From:   alice,
    To:     bob,
    Amount: 100,
    Memo:   []byte("monthly settlement"),
})
if err != nil {
    log.Fatal(err)
}
_ = txn

// 创建并立即打开一个命名冻结视图。
audit, err := l.CreateFreeze(ctx, "audit-2026-12")
if err != nil {
    log.Fatal(err)
}
defer audit.Close()

balance, err := audit.Balance(alice) // 冻结时点的余额
if err != nil {
    log.Fatal(err)
}
transfers, err := audit.Transfers()  // 仅包含完整生效的跨分片转账
if err != nil {
    log.Fatal(err)
}
_, _ = balance, transfers
```

退出进程并重新打开活动账簿后，可以再次打开同一名称：

```go
l2, err := ledger.Open("/var/lib/ledger", nil)
if err != nil {
    log.Fatal(err)
}
defer l2.Close()

audit, err := l2.OpenFreeze("audit-2026-12")
if err != nil {
    log.Fatal(err)
}
defer audit.Close()
```

独立审计进程也可以不打开活动分片，直接读取冻结 checkpoint：

```go
audit, err := ledger.OpenFreeze("/var/lib/ledger", "audit-2026-12")
if err != nil {
    log.Fatal(err)
}
defer audit.Close()
```

删除一个冻结只会删除 `freezes/freeze-<name>/`：

```go
if err := l.DeleteFreeze("audit-2026-12"); err != nil {
    log.Fatal(err)
}
```

活动分片和其他冻结目录不受影响。Pebble checkpoint 优先使用硬链接；删除一个
checkpoint 目录中的链接不会删除活动数据库或其他 checkpoint 仍引用的 inode。

## 订单预授权、分批扣款与释放

商家按订单分批发货时，可先用 `Authorize` 为整笔订单预留货款。预授权只登记
订单与预留金额，**付款方账面余额不变**；`AvailableBalance` 等于账面余额减去该
账户所有活动订单的剩余预留。普通 `Withdraw`、跨分片 `Transfer` 和其他
`Authorize` 都只能使用可用余额，因此预留款不会被普通支出或别的订单占用。

每批发货用 `Capture` 按订单内唯一的扣款号扣款，金额为正且不得超过订单余款：

- 付款方分片的一个 Pebble batch 原子完成：账面余额扣减、订单
  `Captured += amount` / `Remaining -= amount`、付款方扣款腿记录；
- 收款方分片的第二个 batch 原子完成：收款方余额增加、收款方扣款腿记录；
- 成功后付款方账面余额与订单预留余款同时减少，收款方收到同额款项。
  扣款前后 `AvailableBalance` 不变（预留款转为已扣款）。

订单结束时调用 `Release` 解除该订单的剩余预留并关闭订单；`Release` 不移动
资金，只把 `Remaining` 清零并记录 `Released`。全额扣清（`Remaining == 0`）时
`Capture` 自动把订单置为 `completed` 并关闭；`Release` 对已关闭订单幂等。

```go
ctx := context.Background()
l, _ := ledger.Open("/var/lib/ledger", &ledger.Config{ShardCount: 2})
defer l.Close()

buyer := ledger.AccountRef{Shard: 0, Account: "alice"}
seller := ledger.AccountRef{Shard: 1, Account: "bob"}
_ = l.CreateAccount(ctx, buyer, 1000)
_ = l.CreateAccount(ctx, seller, 0)

// 下单：为订单 order-42 预留 300（账面仍是 1000，可用 700）。
order, err := l.Authorize(ctx, ledger.AuthorizeRequest{
    OrderID: "order-42", // 订单号唯一；相同请求重送返回原订单
    From:    buyer,
    To:      seller, // 必须在另一个分片上
    Amount:  300,
    Memo:    []byte("order-42"),
})
if err != nil {
    log.Fatal(err)
}
_ = order

// 第一批发货：扣 100。
debit1, err := l.Capture(ctx, ledger.CaptureRequest{
    OrderID: "order-42",
    DebitID: "shipment-1", // 订单内唯一扣款号；相同请求重送返回原扣款
    Amount:  100,
})
if err != nil {
    log.Fatal(err)
}
_ = debit1

// 第二批发货：扣 200，订单全额扣清后自动关闭（status=completed）。
_, err = l.Capture(ctx, ledger.CaptureRequest{
    OrderID: "order-42", DebitID: "shipment-2", Amount: 200,
})
if err != nil {
    log.Fatal(err)
}

// 若只发了一部分，则在订单结束时释放剩余预留：
//   rel, err := l.Release(ctx, "order-42")
// rel.Status == "released"，rel.Released 为被释放的余款。

book, _ := l.Balance(ctx, buyer)             // 付款方当前账面余额
available, _ := l.AvailableBalance(ctx, buyer) // 账面 - 活动订单预留
status, _ := l.OrderStatus(ctx, "order-42")  // Status/Reserved/Captured/Remaining/Released/Debits
_, _, _, _ = book, available, status, err
```

幂等与冲突规则：

- 相同 `OrderID` + 等价预授权请求重送，返回原 `OrderRecord`，即使订单已关闭；
  相同 `OrderID` 但端点/金额/备注不同，返回 `ErrOrderConflict`。
- 相同 `(OrderID, DebitID)` + 等价扣款请求重送，返回原 `DebitRecord`，即使订单
  已关闭；相同扣款号但金额/备注不同，返回 `ErrDebitConflict`。
- 扣款超过订单余款返回 `ErrInsufficientFunds`；对已关闭订单使用新扣款号返回
  `ErrOrderClosed`。
- `Release(ctx, orderID)` 对同一订单重复调用是幂等的。

审计冻结视图同样支持订单时点查询：`FreezeView.AvailableBalance(ref)`、
`FreezeView.OrderStatus(orderID)`、`FreezeView.Orders()` 和
`FreezeView.DebitRecord(orderID, debitID)`。冻结屏障覆盖全部订单协议的跨分片
提交阶段，因此任一冻结视图只能看到某笔扣款完整生效前或完整生效后的状态。

故障恢复与转账使用同一套两腿对账：扣款的付款方 batch（含订单聚合更新）与收款方
batch 分别 durable；进程在两笔之间中止或某个分片最新 WAL 尾部只保留部分内容时，
重开后 `Open` 与 `CreateFreeze` 的对账会扫描扣款腿分组——两条一致的 committed
腿视为完整扣款并保留；其余分组把已提交的腿反向冲销（恢复付款方余额与订单
`Captured/Remaining/Debits`，腿标记 `aborted`）。因此重送原扣款只会完整生效
一次；随后 `Release` 只释放当前余款，已经扣掉的款项不会被释放。

## 每日归集：一次把多个门店的可用余额扫到总部账户

打烊时用 `Sweep` 发起一次**全有或全无**的多分片归集：调用方给出唯一归集号、
一组分属**至少两个分片**的来源门店账户，以及位于另一个分片上的总部入账账户。
账簿在同一个账务时点读取每个来源账户的**可用余额**（账面余额减去活动订单的
剩余预留），把全部可用款一次性汇入总部；已经为订单预留的金额仍留在原账户。
某些来源的可用余额为零是允许的，零额账户仍出现在结果里。

```go
record, err := l.Sweep(ctx, ledger.SweepRequest{
    ID: "sweep-2026-12-08", // 归集号，必填且是幂等键
    Sources: []ledger.AccountRef{
        {Shard: 0, Account: "store-a"},
        {Shard: 0, Account: "store-b"},
        {Shard: 1, Account: "store-c"},
    },
    Destination: ledger.AccountRef{Shard: 2, Account: "hq"},
    Memo:        []byte("daily sweep"),
})
// record.Sources 按 (分片, 账户) 排序列出每个来源实际划出金额（含零额项）；
// record.Total 是各来源划出之和，也是总部唯一一次入账金额。
```

幂等与冲突规则：

- 相同归集号 + 等价请求（来源账户集合、入账账户、备注一致）重送，返回原
  `SweepRecord`，**即使这组账户的余额后来已经变化**；金额不是请求字段，归集
  只取执行时点各来源的可用余额。
- 相同归集号但换了来源账户集合、入账账户或备注，返回 `ErrSweepIDConflict`；
  即使上一次尝试在应答前崩溃、只留下部分分片记录，冲突也会在冲销前被拒绝。
- 成功后可用 `GetSweep(ctx, id)` / `SweepStatus(ctx, id)` 按归集号查询；
  归集号必须非空、长度不超过 256 字节且不含 `/` 与 NUL。

原子性与冻结语义：

- 每个参与分片各自用一个 Pebble batch 原子完成该分片上全部账户的余额变动和
  一条归集腿（`g/<id>`）；整条归集持有与转账相同的跨分片屏障读锁和按账户键
  全局排序的账户锁，因此并行归集、普通收支、转账和订单扣款对同一账户的争用
  等价于这些操作按某个顺序串行完成。
- 任一来源分片或总部分片无法提交时，已提交的分片腿全部反向冲销，整笔归集不
  留下任何扣款或入账；来源余额不足不会发生——归集取的就是当前可用余额本身。
- `CreateFreeze` 的屏障覆盖归集的全部分片提交阶段并先做归集对账，所以冻结中
  要么同时看到总部入账和全部门店扣款，要么两者都看不到；`FreezeView.Sweep(id)`
  与 `FreezeView.Sweeps()` 只返回完整生效的归集。

故障恢复与转账/订单共用同一套多腿对账：进程在归集应答前退出、某个参与分片的
WAL 末尾只保留部分记录时，重开后 `Open`、`CreateFreeze` 与换盘切换点会扫描
归集腿分组——所有分片腿一致 committed 才视为完整归集并保留；其余分组把已提交
的腿逐腿反向冲销并标记 `aborted`。因此中断的归集要么全部生效、要么不留任何
扣款或入账，重送同一请求最终只产生一份归集结果和一次对应的账务变更。

## 在线换盘：把一个分片搬到新的空目录

值班退役 A 盘时，管理员可以为**任意一个现有分片**指定一个新的空目录（通常在 B 盘
或另一文件系统上），在服务不中断的情况下完成在线换盘。即使 B 上此前已有一份手工
副本，只要账簿根目录的拓扑仍指向 A，服务就仍使用 A；换盘 API 负责把当前数据与
换盘期间的持续写入完整复制到新目录，并在一个屏障点原子切换拓扑与活动句柄。

```go
ctx := context.Background()
l, _ := ledger.Open("/var/lib/ledger", &ledger.Config{ShardCount: 2})
defer l.Close()

// newDir 必须是不存在或完全为空的目录；可以是另一块盘上的绝对路径。
mig, err := l.MigrateShard(ctx, ledger.MigrateShardRequest{
    ID:     "migrate-shard-0-to-b", // 可选幂等键；省略则生成
    Shard:  0,                      // 被搬的现有分片
    NewDir: "/mnt/b/ledger/shard-00",
    // RemoveOldDirectory: true,    // 切换 durable 后由 API 撤走 A 上旧目录；
                                    // 默认 false，由操作员核验后自行删除。
})
if err != nil {
    log.Fatal(err)
}
_ = mig // mig.Status == "completed"，含 OldDir/NewDir/Attempts/进度
```

`MigrateShard` 也接受位置参数形式 `l.MigrateShard(ctx, ledger.ShardID(0),
"/mnt/b/ledger/shard-00")`，并提供 `MoveShard`、`RelocateShard`、
`ReplaceShardDirectory`、`SwapShardDisk`、`StartShardMigration`（返回可
`Wait`/`Status` 的句柄）等别名。查询与清理：

```go
rec, _ := l.GetShardMigration(ctx, "migrate-shard-0-to-b") //  durable 记录
all, _ := l.ListShardMigrations(ctx)
dir, _ := l.ShardDirectory(0)                              // 当前生效目录

// 核验新盘数据无误后，可删除该次换盘在 A 上的旧目录（幂等）：
_, _ = l.RemoveOldShardDirectory(ctx, "migrate-shard-0-to-b")
// 也可以直接 os.RemoveAll(mig.OldDir)；旧目录删除后，根目录重开仍指向 B。
```

换盘协议与故障语义：

- **复制期间营业不中断**：后台把旧分片的完整逻辑键空间（账户、转账腿、订单、扣款
  腿等全部前缀）按 synced batch 流式 upsert 到新目录的全新 Pebble 数据库。复制是
  幂等的，重跑不会重复数据。旧分片始终是拓扑中的活动分片，`Deposit`/`Withdraw`、
  跨分片 `Transfer`、`Authorize`/`Capture`/`Release` 与后台 compaction 全部照常；
  目标盘暂时写不进存量数据（阻塞或报错）时，这些请求仍在旧分片上收到成功应答。
- **收敛与切换**：切换点持有跨分片屏障写锁与该分片的排他读租约，先执行与开库/冻结
  相同的两腿对账，再做最后一轮增量式全量复制并逐键逐值校验新旧逻辑状态一致，然后
  **原子改写 `topology.json`**（临时文件 + rename + 目录 fsync）作为崩溃提交点，
  随后替换内存中的 Pebble 句柄并关闭旧库。屏障很短；切换期间该分片的写在租约上
  排队，其他分片不受影响。
- **崩溃与重申请**：
  - 换盘尚未应答时进程退出：拓扑仍指向旧目录，重开后旧分片是唯一完整账务；新目录
    中未搬齐的数据不在拓扑中，绝不会被当作营业数据。对同一 `(Shard, NewDir)`
    （或同一迁移 ID）再次调用 `MigrateShard` 会读取 `migrations/<id>.json` 恢复
    记录并续跑，已复制的内容通过 upsert 复用。
  - 换盘成功、甚至 A 上旧目录已经撤走后退出：拓扑指向新目录，只要根目录与届时有效
    的存储还在，重开即得到唯一且完整的账务；此前确认的收支与订单/审计名称全部保留。
  - 换盘前后的 WAL 坏尾与未应答跨分片交易仍由既有两腿对账处理：某参与方 WAL 尾部
    只写下最后一条记录开头时，重开后该笔收付两边都保留（两腿完整）或两边都撤销
    （只有已提交腿被反向冲销），已确认的收支不消失；原请求重送只生效一次。
- **审计视图**：换盘前创建的冻结是自包含的 Pebble checkpoint（SST 优先硬链接、
  WAL 复制），删除 A 上旧目录不影响其可读性，视图永远对应换盘前时点；换盘屏障与
  冻结屏障共用同一把跨分片锁，换盘期间或之后创建的冻结同样只能看到某笔收付完整
  生效前或完整生效后的状态，不会出现只在收付一侧发生的变动。
- 同一进程内同一分片同时只能有一个活动换盘；对同一目标的重复申请附加到同一运行，
  对不同目标的并发申请返回 `ErrMigrationInProgress`。新目标在首次申请时必须为空
  （不存在或无条目），否则返回 `ErrMigrationTargetNotEmpty`；恢复自己的半成品
  目标不受此限制。

## 一致性模型

- 每个分片的余额更新和该分片的转账腿记录在同一个 Pebble batch 中原子提交。
- 跨分片转账包含 source/destination 两条 durable leg，记录同一 transfer ID、
  金额和端点。
- `Transfer` 在两个分片都以 `Sync` 提交成功后才返回成功；相同 ID 和相同请求
  的重试是幂等的。
- 订单预授权（`Authorize`）是付款方分片上的单个原子 batch，只写订单聚合，
  不动账面余额；可用余额按活动订单的 `Remaining` 求和。扣款（`Capture`）包含
  付款方原子 batch（余额 + 订单聚合 + 付款方扣款腿）和收款方原子 batch
  （余额 + 收款方扣款腿）；`Release` 是付款方分片上的单个原子 batch。所有
  订单写操作与转账一样持有跨分片屏障的读锁，并按账户键全局排序加锁，因此
  并发扣款、释放、取款和转出有确定的串行先后。
- 归集（`Sweep`）在每个参与分片上用一个原子 batch 提交该分片的全部余额变动和
  一条归集腿，并全程持有跨分片屏障读锁与全部参与账户（按账户键全局排序）的
  账户锁。归集按同一账务时点读取每个来源的可用余额，只划走 `账面余额 - 活动
  订单预留`，预留款留在原账户；任一分片提交失败会反向冲销此前所有已提交分片，
  因此整笔归集与其他归集、普通收支、转账或订单扣款争用同一账户时，结果等价于
  这些操作按某个顺序串行完成，且要么全部生效要么完全不生效。
- `CreateFreeze` 获取跨分片屏障：等待所有正在提交的 `Transfer`、订单操作和
  `Sweep` 结束，先执行恢复对账（转账腿、扣款腿与归集腿），再依次创建各分片的
  Pebble checkpoint。因此 checkpoint 边界上不存在只提交一条腿的跨分片转账、
  扣款或归集；冻结视图上的余额、可用余额、订单状态和归集结果都对应同一个完整
  时点。
- 普通账户写入（`Deposit`/`Withdraw`/`CreateAccount`）不需要该转账屏障；
  冻结 checkpoint 期间活动账簿仍可写入，Pebble 后台 flush/compaction 也继续
  运行。
- 冻结视图以只读方式打开 checkpoint。`FreezeView` 上的点读、迭代和
  `Transfers()`、`Orders()`、`OrderStatus()`、`AvailableBalance()`、
  `Sweep()`、`Sweeps()` 可被多个审计读者并发使用；同一个 `Ledger` 对同名
  冻结共享 Pebble 会话并引用计数。
- 启动和创建冻结时会扫描转账腿、扣款腿与归集腿：两条一致的 committed 转账/
  扣款腿，或每个来源分片一条加总部分片一条且互相一致的 committed 归集腿，视为
  完整操作；只有部分 committed 腿或状态不一致的分组会被反向冲销并标记为
  aborted（扣款同时回滚订单聚合），避免坏尾恢复后出现单边成功、重复扣款或
  只扣款未入账的归集。
- Pebble 自身会容忍最新 WAL 中不完整的尾部记录；本包的测试通过文件系统
  故障包装器注入半条 WAL 写入，验证此前已应答的冻结仍可读、未完整转账/扣款
  不会出现在冻结或恢复后的活动账簿中，且重送原扣款后只付款一次。归集也通过
  同样的故障注入验证：部分来源分片已提交后某个来源分片 WAL 坏尾、或全部来源
  已提交而总部分片 WAL 坏尾时，重开后所有已提交腿被反向冲销，冻结中看不到
  本次归集的任何扣款或入账，重送后只产生一份归集结果。

## 测试

```bash
go test ./ledger -count=1
go test -race ./ledger -count=1
go test -tags invariants ./ledger -count=1
```

测试覆盖：命名冻结的跨重启重开、冻结后活动写入不改变视图、删除隔离、
多写者/多审计读者/并发 compaction 守恒、幂等转账、内存文件系统，以及
分片 WAL 坏尾注入与恢复对账。

订单流程额外覆盖：预授权后账面不变/可用余额扣减、取款与转出及其他订单
预授权只能使用可用余额、分批扣款与订单余款/自动关闭、释放幂等与 `Released`
记账、订单号/扣款号的幂等重送与冲突拒绝、热订单并发扣款不超预留、
混合扣款/释放/普通转出与后台 compaction 下多个时点冻结视图的守恒与
“扣款要么完整生效要么不可见”不变量、冻结时点前后对比与跨重启重开，以及
部分发货后分片 WAL 半条写入的故障恢复（反向冲销后重送原扣款、释放余款、
全程只付款一次）和双腿完整但应答丢失的恢复分支。

归集流程额外覆盖：按同一账务时点只划可用余额而订单预留留在原账户、零可用额
来源仍出现在结果中、各账户划出额与总入账额的守恒、按归集号查询、相同请求
重送返回原结果且余额后续变化不影响重放、换来源集合/入账账户/备注的冲突拒绝
与请求形状校验、与普通转账和其他并行归集争用账户时的串行化与全程守恒、
不同时点冻结视图的“总部已入账则门店扣款全部可见、未入账则无任何本次扣款”
不变量，以及多分片 WAL 坏尾（来源分片中途坏尾与总部分片坏尾两个分支）的
多腿反向冲销、全部腿完整但应答丢失的保留分支、中断后冲突请求仍被拒绝、
重送只产生一份归集结果和一次账务变更。

在线换盘额外覆盖：新空目录上的全量逻辑复制与屏障终同步、换盘期间持续
存款/双向跨分片转账/订单扣款在旧分片上即时成功、目标盘阻塞或注入写入
失败后恢复/重申请续跑、并发写与后台 compaction 重叠下的守恒与幂等、
换盘后删除 A 旧目录并从根目录重开、换盘前后命名冻结的时点隔离与
“无单边收付”不变量、换盘后参与方 WAL 坏尾（源尾丢弃与单腿已提交两种
分支）的两腿对账与重送一次、自动/手动清理旧目录以及同名迁移幂等重放。
