# QMT WAL 安全回收与 sequence floor 预验收

**结论：PASS（归档与派生 offset 双覆盖回收；不包含生产调度）**

## 已验证范围

- 回收入口先验证 derived offset 的 journal sequence 与 event id 确实存在于热 WAL 或既有回收账本。
- 只选择已封口、已有验证通过的 Parquet/manifest、最大 sequence 不超过连续归档水位且不超过 derived
  offset 的完整 segment；活动部分段、未归档段和仅部分派生完成的段不会删除。
- 删除前原子持久化 checksum 回收账本，记录 segment 相对路径、段号、WAL SHA-256、全部 journal
  sequence、event id、来源事实身份、archive id 与 manifest SHA-256。
- 如果进程在账本落盘后、文件删除前退出，重启会先比对待删除文件的 checksum/sequence，再完成删除；
  文件内容变化时 fail-closed。
- 启动时以回收账本和现存 WAL 联合验证从 1 开始的全局 journal sequence 与每分区 segment index；
  未记账的缺段、重复序号、重复事实、账本损坏和路径逃逸均 fail-closed。
- 回收后 derived offset 仍能对账，派生恢复只扫描仍在热 WAL 且高于 offset 的尾部；旧事实重送会明确
  报告超出热 retention，不会以新 journal sequence 重复写入。
- 回收释放每分区现存 segment 硬上限容量，后续 append 使用新的递增段号和全局 journal sequence。
- 本步骤只在测试临时目录执行删除；未操作生产目录，未导入、实例化或调用供应商 SDK。

## 验收结果

```text
reclamation/WAL/offset/runtime targeted tests: 30 passed
realtime tests: 189 passed, 12 subtests passed
runtime isolation: PASS
non-owner QMT imports: 0
owner guard control actions: 0
sdk_invoked: false
```

## 下一退出条件

下一步把公共 WS 的 cursor 语义扩展到进程重启后的热 WAL 与当前 L2/bar checkpoint，并在 cursor 已进入
冷归档或超出可直接恢复范围时稳定返回 `control.resync_required`，不得由消费者触发任意冷盘扫描。
