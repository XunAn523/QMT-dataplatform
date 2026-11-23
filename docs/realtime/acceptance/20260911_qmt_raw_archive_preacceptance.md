# QMT 封口 WAL 冷归档预验收

**结论：PASS（Parquet、checksum manifest 与连续归档水位；不包含 WAL 删除）**

## 已验证范围

- 只枚举记录数达到固定段容量的不可变 WAL segment；活动中的部分段不会进入归档。
- 每个封口段复制为 Zstandard Parquet，保留完整 canonical WAL record JSON、payload JSON、event id、
  source、事件类型、发布时间和全局 journal sequence。
- manifest 固定绑定 WAL 相对路径、WAL SHA-256、Parquet 路径、Parquet SHA-256、记录数与全部 sequence，
  manifest 自身也有 canonical SHA-256。
- 启动时重新读取所有 manifest 和 Parquet，校验 schema、行数、sequence、逐行 WAL record checksum 和
  字段一致性；损坏、路径逃逸、不完整 segment 目录或同路径不同 WAL 内容均 fail-closed。
- 多分区 segment 的 journal sequence 可以交错，但归档水位只推进到所有已验证 manifest 共同覆盖的
  全局连续序号，不越过缺口。
- 重复运行幂等，不覆盖既有归档对象。本步骤不删除、移动或改写任何 WAL 文件。
- 测试未导入、实例化或调用供应商 SDK；EMT 未进入归档运行面。

## 验收结果

```text
archive/WAL targeted tests: 14 passed
realtime tests: 185 passed, 12 subtests passed
runtime isolation: PASS
non-owner QMT imports: 0
owner guard control actions: 0
sdk_invoked: false
```

## 下一退出条件

WAL segment 安全回收必须作为独立步骤实现：只有完整 segment 已通过本归档校验，并且持久派生 offset
覆盖该段全部 journal sequence 时才能删除。回收还必须引入持久 sequence floor，使 WAL 在历史前段已
归档回收后仍可 fail-closed 启动；活动部分段永远不能删除。
