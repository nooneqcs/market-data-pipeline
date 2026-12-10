行情数据管道：通达信 .lc5 -> ClickHouse
========================================

【项目概述】
把 A股 5分钟 K线（通达信 .lc5，2.83亿行 / 8.4GB）导入 ClickHouse（按天分区），
支撑回测与横截面分析。核心目标：全量快、每日增倍快、删某天干净、数据正确。

【数据】
- 源：通达信 .lc5，每只股票一个文件，32字节/记录，跨约 730 个交易日。
- 字段：m_date(u2) m_time(u2) O/H/L/C(f4) amount(f4) volume(u4)。
- 价格：float32 真实价（不 /100）；时间：北京时区，存 UTC 秒。
- 规模：9994 文件，282,722,609 行。

【最终方案】
ClickHouse 表 kline_5m：
    ENGINE = MergeTree
    PARTITION BY toYYYYMMDD(ts)      -- 按天分区
    ORDER BY (symbol, ts)

三种操作：
- 全量导入：./run_full_A.sh（单遍读 + 40月内存缓冲 + STOP MERGES）
- 增倍某天：TARGET=YYYYMMDD python3 lc5_incr.py（只读 .lc5 末尾）
- 删某天：  ALTER TABLE kline_5m DROP PARTITION 'YYYYMMDD'

【实测性能（i5-7400 / 16GB / SATA 机械盘）】
- 全量 2.83 亿行：        8.6 分钟
- 增倍某天（读末尾）：    15 秒
- 删某天：                秒级
- 单股查询（热）：        8 ms

【方案演进】
1. PostgreSQL 行存：25MB/s、16.6 分钟。瓶颈是 8KB 页 vs 机械盘随机写
   （iostat 实测 wareq-sz=8KB）。
2. Native 文件中转 + 逐月 INSERT：16 分钟（阶段1 写 native 8.3min + 阶段2 7.5min），
   多写了 17GB 中转文件。
3. A 版（最终）：8.6 分钟。单遍读 .lc5 + 40 月内存缓冲 + STOP MERGES，省掉 17GB 中转。

【关键设计】
- 按天分区：删/增某天秒级（DROP / REPLACE PARTITION）。
- 全量必须分批：按天 1400 分区，一次导会撞 max_partitions_per_insert_block=100
  （Code 252）。解法：单遍读 -> 40 个月内存缓冲（约1.2GB）-> 某月满就 INSERT
  （每月 22 个天分区 < 100）。
- STOP MERGES：导入期间停后台合并，IO 全给写入。
- 增倍读末尾：.lc5 最新数据在文件末尾，只 seek 读最近 20 天（15 秒，不扫 8.4GB）。
- 删天 = DROP PARTITION：删分区目录，秒级、无残留（不用 DELETE 重写）。
- 正确性：set -e + 每步校验 + 原子操作，不重不漏。

【踩坑记录】
- 假成功：worker 不检查 HTTP status，INSERT 失败也报成功 -> 必须加 resp.status 检查。
- 100 分区限制：单 INSERT block 跨 >100 分区被拒（Code 252）-> 按月分批。
- float32 精度：.lc5 价格是 float32，round(2) 在 float32 上无效，要先升 float64。
- 时区：北京时区存 UTC，减 28800 秒。
- DELETE mutation 重写整个 part：月分区删一天要重写整月（5-10min）-> 改按天分区 + DROP。
- 数据目录漂移：ClickHouse 单二进制数据目录随启动 cwd 变（store vs data）-> 要固定。
- 命令重复粘贴：长命令易重复执行/错乱 -> 固化成 .sh 一条跑。

【文件】
- lc5_to_ch_native.py  基础：.lc5 解析 + native_block（Native 二进制编码）
- lc5_to_ch_A.py       全量 A 版：单遍读 + 40 月缓冲 + flush INSERT
- lc5_incr.py          增倍：读 .lc5 末尾 + 过滤目标日（15 秒）
- run_full_A.sh        一键全量：清表 -> 停 merge -> 导入 -> 恢复 merge -> 验证
- run_import.sh        早期全量（月分区/逐月）

【使用】
  ./run_full_A.sh
  TARGET=20260213 python3 lc5_incr.py
  ~/clickhouse client -q "ALTER TABLE kline_5m DROP PARTITION '20260213'"

【局限】
- 全量 8.6 分钟的瓶颈是"写 25GB 到按天分区表"（机械盘 + 1400 目录），再快需 SSD。
- .lc5 是"每股票一文件含全历史"，增倍靠读末尾（15s），补历史中间某天需全扫（约4min）。
