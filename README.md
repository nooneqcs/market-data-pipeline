# market-data-pipeline

期货行情数据链路：离线历史仓库 + 实时行情管道。两个子项目独立可跑、可复现。

## 结构

- `kafka-realtime/` — SimNow CTP → Kafka → Redis / ClickHouse 实时管道
- `tdx-offline/`  — 通达信 .lc5 → ClickHouse 离线 K 线仓库

## 实测（i5-7400 / 16GB / WD10EZEX 机械盘）

**离线 tdx-offline**
- 9994 个 .lc5，282,722,609 行，8.4 GB
- 全量导入 8.6 分钟（516.7s），MergeTree 按天分区
- 增补某天 14.8 秒（只读文件尾部）；删某天 DROP PARTITION 秒级
- 单股查询 8ms，截面查询 0.198s

**实时 kafka-realtime**
- 13~14 个合约，单分区约 20.4 条/秒
- 2026-12-11 上午盘 09:00-11:30 落库 184,024 行，单进程追平无积压
- Redis 逐条实时（毫秒级），ClickHouse 1 秒攒批
- at-least-once：先入库再提交 Kafka 位点，崩溃可续传

## 为什么放一起

两条都是把行情落 ClickHouse，但解决不同问题：
- 离线：历史全量、可回溯、按天删改
- 实时：当日增量、低延迟、可断点恢复

## 数据说明

原始行情与 .lc5 数据为授权数据，不入库；仓库只含解析、导入与管道代码。
细节见各子目录 README。
