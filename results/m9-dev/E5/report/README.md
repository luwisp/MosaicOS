# E5 调度实验

模式为 development，已记录 4/4 批，正确交付 96/96。

开发验证仅运行 S5，种子 10199，使用本机与 school 两台主机。正式矩阵完成 0/144 批，各项性能收益均未验证。

| 负载 | 正确数 | 整批耗时 ms | 平均周转 ms | 交互 P95 ms | 后台最长等待 ms | 保护次数 | 各主机并发峰值 |
|---|---|---|---|---|---|---|---|
| W1 | 24/24 | 1487.62 | 764.33 | 218.50 | 102.37 | 0 | local 8、school 7 |
| W2 | 24/24 | 4000.98 | 1762.08 | — | 1385.20 | 0 | local 8、school 8 |
| W3 | 24/24 | 13989.99 | 5966.94 | 5401.86 | 4748.00 | 0 | local 2、school 2 |
| W4 | 24/24 | 20595.75 | 13454.51 | — | — | 0 | local 8、school 4 |

本次采用开发批次结束后归档的原始回执。每份 raw.json.gz 解压后的 SHA-256 与原文件逐字节一致。清单中的源代码摘要记录归档时版本，不能据此确认运行时的全部源文件版本。

在项目目录运行 `python -m scripts.bench_dispatch verify --out results/m9-dev/scheduling` 可用原始回执重算。在新的输出目录运行 `python -m scripts.bench_dispatch run --development --remote school --out results/m9-dev/rerun` 可重新执行四批。

缺测 0 批，其中开始后中止 0 批。记录到 0 项预算或证据异常。

结果仅覆盖受控双机负载。耗时单位为毫秒。CPU 和内存来自主机心跳样本，短时峰值可能落在两次采样之间。实测并发使用同一主机 Daemon 的本地起止时刻。离线四槽曲线仅用冻结画像估算。

各批数值见 [summary.json](summary.json)，各目标结果见 [verdicts.csv](../verdicts.csv)。
