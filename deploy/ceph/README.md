# Ceph RGW 归档

生产使用单独的 Ceph 集群。部署前固定 MON 多数派、CRUSH 故障域、RGW 入口和认证，以及每个相关池的 `size`、`min_size`、PG 状态、满盘门槛与恢复限速。若目标承诺允许单主机故障，副本必须分散在不同存储主机，逐个核对对象、索引及元数据池。对象客户端持有最小 S3 权限，写入者可 PutObject、GetObjectVersion 和 GetBucketVersioning；应用常规账号不能删除已登记的对象版本或修改 bucket 策略。回收账号单独保管。

`Rgw` 在上传前后要求可信服务校验存储策略。版本号来自 S3 PUT，并在带版本的 GET 上校验大小与 SHA-256。只有读回与同步 PG 事务都通过才可确认 manifest。重复 PUT 可能留下未登记对象版本。回收时用 PG 备份保留范围、持久清单与对象版本对账，不能凭 LIST 推断提交。保留策略不得删除仍被清单引用的版本。

实验脚本 `bootstrap.lab.sh` 使用单容器内的稀疏文件和 1 副本，只测试 API 与进程级故障。生产通过获准的 Ceph 运维方案部署。恢复演练分别关闭一个 RGW、一个 OSD、一个 MON 与一个存储主机，记录每次故障是否满足承诺及客户端能否读到已经登记的版本。接近满盘时冻结新归档登记，保留节点 journal，修复池后验证对象与 manifest 再放行。[Ceph 部署文档](https://docs.ceph.com/en/squid/install/manual-deployment/) · [RGW 对象操作](https://docs.ceph.com/en/squid/radosgw/s3/objectops/)
