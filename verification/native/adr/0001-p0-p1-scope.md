# P0 P1 开发基线与验收范围
2026-12-01。按用户选择，使用仓库配置完成开发前置验收。生产 Profile、全市场样本、最终性能目标保持 UNVERIFIED。
P1 实现可独立构建的 C++20 运行时与离线桥，传递不透明规范载荷；qmt-core 的输出明确为 transport observation，不假装实现 P2/P3 业务引擎。
L2Lane 的 max_orders 默认是 100000，底层 L2Fitter 默认 65536；冻结实际 lane 路径的 100000，不混用两层默认值。没有策略文件时保持 unverified 单位、tick 和切面。
rigtorp 固定 commit，Boost 固定 1.87.0；nlohmann/json 3.11.3 只用于离线桥和配置边缘，不进入未来领域 step。许可证与摘要见 dependencies.lock.json。
过载采用 fail-closed：同一 FIFO 预留控制空间，接纳失败尝试记 Gap 并关闭所有输入通道，排空已接纳内容；不在 SDK 回调中无限自旋，也不在此阶段实现在线恢复。
P0 金样是人工可推导最小切片，26 类规则以旧测试矩阵冻结。新领域等价必须在 P2/P3 实现后另验。单机/跨 NUMA、Linux、实际 SDK 与生产规模逐项记录，不将当前开发机成绩外推。
