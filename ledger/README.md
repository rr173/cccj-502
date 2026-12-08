# `ledger` — Pebble 分片账簿与可命名审计冻结视图

`github.com/cockroachdb/pebble/ledger` 在多个独立 Pebble 分片之上实现了一个
分片账簿，并提供持久化、可重启重开、可独立删除的命名审计冻结视图。

## 目录布局

```text
<root>/
  shards/
    shard-00/            # 活动分片 0 的 Pebble 数据库
    shard-01/            # 活动分片 1 的 Pebble 数据库
  freezes/
    freeze-<base64(name)>/
      freeze.json        # 冻结名称、创建时间、分片 checkpoint 清单
      shard-00/          # 分片 0 的只读 Pebble checkpoint
      shard-01/          # 分片 1 的只读 Pebble checkpoint
```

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

## 一致性模型

- 每个分片的余额更新和该分片的转账腿记录在同一个 Pebble batch 中原子提交。
- 跨分片转账包含 source/destination 两条 durable leg，记录同一 transfer ID、
  金额和端点。
- `Transfer` 在两个分片都以 `Sync` 提交成功后才返回成功；相同 ID 和相同请求
  的重试是幂等的。
- `CreateFreeze` 获取跨分片转账屏障：等待所有正在提交的 `Transfer` 结束，
  先执行恢复对账，再依次创建各分片的 Pebble checkpoint。因此 checkpoint 边界
  上不存在只提交一条腿的跨分片转账。
- 普通账户写入不需要该转账屏障；冻结 checkpoint 期间活动账簿仍可写入，
  Pebble 后台 flush/compaction 也继续运行。
- 冻结视图以只读方式打开 checkpoint。`FreezeView` 上的点读、迭代和
  `Transfers()` 可被多个审计读者并发使用；同一个 `Ledger` 对同名冻结共享
  Pebble 会话并引用计数。
- 启动和创建冻结时会扫描转账腿：两条一致的 committed leg 视为完整转账；
  只有一条 committed leg 或状态不一致的分组会被反向冲销并标记为 aborted，
  避免坏尾恢复后出现单边成功。
- Pebble 自身会容忍最新 WAL 中不完整的尾部记录；本包的测试通过文件系统
  故障包装器注入半条 WAL 写入，验证此前已应答的冻结仍可读、未完整转账不会
  出现在冻结或恢复后的活动账簿中。

## 测试

```bash
go test ./ledger -count=1
go test -race ./ledger -count=1
go test -tags invariants ./ledger -count=1
```

测试覆盖：命名冻结的跨重启重开、冻结后活动写入不改变视图、删除隔离、
多写者/多审计读者/并发 compaction 守恒、幂等转账、内存文件系统，以及
分片 WAL 坏尾注入与恢复对账。
