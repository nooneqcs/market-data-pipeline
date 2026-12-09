# TDX 历史行情入库（TDX → PostgreSQL）

解析通达信本地二进制行情 → 批量入库 PostgreSQL。

## 技术栈
Python 3.14 · numpy · pandas · psycopg2 · SQLAlchemy · PostgreSQL 18

## 数据规模（日线）
- 5436 只（沪 2403 / 深 3029 / 北 4）
- 706 万行，6 分 50 秒

## 实现要点
- numpy.dtype 按 32B 定长记录解析，向量化提取日期/价格
- PostgreSQL COPY FROM 批量入库（非逐行 INSERT）
- 单连接复用、固定 DDL、异常跳过、去重排序

## 运行
export PG_PASS=...
python3 tdx_load.py

## 说明
数据目录不入库；仅代码与文档。
