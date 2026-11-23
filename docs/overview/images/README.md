# 数据中台概览图示

本目录的三张 PNG 分别说明整体架构、实时数据流和历史采集发布流，对应[数据中台概览](../数据中台概览.md)。Wiki 使用上传后的同内容附件，源码镜像使用本目录的相对路径。

图示源代码为 `scripts/docs/render_data_platform_overview.py`。在具备 Pillow 和中文字体的文档开发环境，从仓库根目录运行：

```text
python scripts/docs/render_data_platform_overview.py
```

渲染器优先使用 Windows 微软雅黑，也支持已安装的 Noto CJK 或文泉驿字体；不会安装字体或依赖。图片生成不启动任何数据服务，不连接行情源或数据库。更新时同时核对端口映射、Windows/Linux 职责、最新值合同和存储清理边界，查看三张结果图，再更新 Wiki 附件和图示引用。

原始出口与功能出口有进程和队列边界，上游 source、datacenter 和主机仍共享。Hikyuu 行情的 Windows 采集交付与 Linux 非行情日增是独立职责，不应在图示中合成一个采集进程。
