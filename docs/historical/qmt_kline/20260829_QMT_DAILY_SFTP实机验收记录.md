# QMT DAILY SFTP 实机验收记录

## 1. 结论

```text
SFTP_REAL_ENVIRONMENT_STATUS = PASS
```

本记录依据操作员于2026-08-29提供的Windows转换输出和Linux终端校验输出建立。验收范围仅为`Windows外部转换 → 真实SFTP → Linux落地 → SHA-256/manifest校验`，不包含ClickHouse、`PUBLISHED`或ACK。

## 2. 测试批次

```text
run_id = acceptance_daily_20260828_20260829T163723_55d23a908c
endpoint = 60.190.249.91:22
manifest_sha256 = d943e2ca337848d4f713890aac4d296b6b721e700793db06384862085c00dae0
files = 18
rows = 954
bytes = 188181
```

输入是已经通过正式DAILY离线验证的1只烟测completed批次。测试未修改该历史QMT批次。

## 3. 已验证行为

1. Windows外部Python完成Parquet + ZSTD转换并返回`VALIDATION_PASS`；
2. 上传使用整批`<run_id>.<attempt_id>.partial`目录；
3. 数据文件先上传，manifest最后上传；
4. 完成后将整批目录原子rename为`<run_id>`；
5. Linux重新计算manifest及18个文件的SHA-256；
6. Linux核对文件数、总行数和总字节数后返回`LINUX_TRANSFER_VALIDATION_PASS`；
7. Windows与Linux得到的manifest SHA-256完全一致。

## 4. 未验证范围

- 本次为手工真实SFTP联调，不等于连接配置、凭证管理和调度已经生产化；
- 未连接ClickHouse，未验证物理DDL或loader；
- 未进入`PUBLISHED`；
- 未生成或验证`ack.json`；
- 未执行5555只批次传输性能测试。

## 5. 后续门禁

现有`SftpPublisher`必须继续由离线测试覆盖每文件`.partial`、manifest最后、整批原子rename、相同manifest幂等重传和同`run_id`不同manifest冲突拒绝。真实ClickHouse联调只能在物理设计另行冻结后进行。
