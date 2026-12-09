# Kafka 实时行情管道
SimNow(CTP MdApi) → Kafka(market_ticks) → consumer.py → Redis(quote:<inst>)
- 中间件：docker-compose（apache/kafka:3.7.0 + redis:7）
- 采集：ctp_to_kafka.cpp（librdkafka + CTP MdApi）
- 消费：consumer.py（kafka → redis）
