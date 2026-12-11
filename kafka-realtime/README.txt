kafka-pipeline  (SimNow CTP -> Kafka -> Redis / ClickHouse)
===========================================================

一、目标
  用可真实运行的仿真行情(SimNow)打通一条完整实时行情管道：
  CTP 行情 -> Kafka -> 消费端 -> Redis(实时快照) + ClickHouse(历史 tick)。
  定位：数据链路方向的作品集项目，同时作为自建量化系统的接入层。

二、架构
  SimNow 前置 182.254.243.31:30012
      |  CTP MdApi OnRtnDepthMarketData
      v
  ctp_to_kafka (C++ 常驻)  --JSON-->  Kafka market_ticks (单分区, 9092)
                                            |
                                            v
                                     consumer.py (python)
                                       |              |
                                       v              v
                        Redis quote:<InstrumentID>   ClickHouse market_tick
                        逐条实时(毫秒级)             1 秒攒批, 按交易日分区

  容器：apache/kafka:3.7.0 (9092)、redis:7 (6379)，docker compose 起停。

三、数据字段(ctp_to_kafka.cpp 输出的 JSON)
  InstrumentID   合约代码
  ActionDay      自然日 YYYYMMDD：拼 ts 用，夜盘也是当天
  TradingDay     交易日 YYYYMMDD：夜盘归属下一交易日，按它分区
  UpdateTime     HH:MM:SS
  UpdateMillisec 毫秒
  LastPrice      最新价
  BidPrice1      买一价

  关键：ActionDay 与 TradingDay 必须分开。夜盘 21:00 的 tick，TradingDay 是次日，
  若用它拼时间戳，数据会跳到“未来”。ts 用 ActionDay，交易日单独存一列。

四、ClickHouse 表
  CREATE TABLE market_tick (
    instrument  String,
    ts          DateTime64(3),
    trading_day Date,
    last_price  Float64,
    bid_price1  Float64
  ) ENGINE = MergeTree()
    PARTITION BY toYYYYMMDD(trading_day)
    ORDER BY (instrument, ts);
  按交易日分区：删某一天 = DROP PARTITION，秒级。

五、运行
  # 1. Kafka / Redis
  docker compose up -d

  # 2. CTP 采集(账号密码走环境变量 SIMNOW_USER / SIMNOW_PASS)
  stdbuf -oL -eL ./ctp_to_kafka > /tmp/ctp.log 2>&1 &

  # 3. 消费端(GROUP 必须显式传；默认 ch_demo 会静默空等)
  GROUP=ch_live nohup python3 -u consumer.py > /tmp/consumer.log 2>&1 &

  # 4. 验收
  ~/clickhouse client -q "SELECT count(), min(ts), max(ts), uniqExact(instrument) FROM market_tick"
  docker exec kafka-pipeline-kafka-1 /opt/kafka/bin/kafka-consumer-groups.sh \
      --bootstrap-server localhost:9092 --describe --group ch_live

六、实测(2026-12-11 上午盘 09:00-11:30)
  落库总量        184024 行(13 个合约；au2705 已订阅但当天无成交)
  时间范围        2026-12-11 08:59:00 ~ 11:30:00
  平均吞吐        约 20.4 条/秒(184024 行 / 9000 秒，单分区)
  消费端          单进程追平无积压(LAG 稳定 0~几十)
  ClickHouse      1 秒攒批，库内 max(ts) 落后实时约 1 秒(设计如此)
  Redis           逐条实时写，毫秒级
  重复行          39 行(0.02%)，at-least-once 重启重放所致
  分区            20261211(按交易日)

七、踩过的坑
  1. stdout 重定向到文件是全缓冲，日志看不见。C++ 用 stdbuf -oL -eL，Python 用 -u。
  2. 复用同一个 http.client.HTTPConnection 时，ClickHouse 会关闭空闲 keep-alive
     连接，下次 request 抛 CannotSendRequest: Request-sent 把进程弄死。
     解法：每次 flush 新建 HTTPConnection(timeout=5) 并 close。
  3. pkill -f consumer.py 硬杀会打断 group join，留下半死成员，新消费者静默等待
     最长 max.poll.interval(默认 5 分钟)。解法：SIGTERM -> KeyboardInterrupt ->
     finally c.close()(LeaveGroup)；已卡死则 kafka-consumer-groups.sh --delete 重建。
  4. group_id 不显式传会退回 ch_demo，位点停在末尾，表现为“卡死”。
  5. auto-commit 早于入库，崩溃会丢“已提交未入库”的行。已改手动提交：
     flush 成功后再按记录 offset commit，做到 at-least-once。

八、TODO
  - at-least-once 重放会产生少量重复行，可换 ReplacingMergeTree 或加去重
  - 端到端延迟统计(msg.timestamp -> now，P50/P99)
  - 补 5 档买卖价、成交量、持仓量等字段
  - Redis 加 TTL / 持久化；Kafka/Redis 加 volume 防容器重建丢数据
