#!/bin/bash
set -e
cd ~/projects/tdx-loader
CH="$HOME/clickhouse"

echo "== 清表 + 建表 =="
$CH client -q "DROP TABLE IF EXISTS kline_5m"
$CH client -q "CREATE TABLE kline_5m (symbol String, ts DateTime, open Float64, high Float64, low Float64, close Float64, amount Float64, volume Int64) ENGINE = MergeTree() PARTITION BY toYYYYMM(ts) ORDER BY (symbol, ts)"

echo "== 停 merge =="
$CH client -q "SYSTEM STOP MERGES kline_5m"

echo "== 导入 =="
python3 lc5_to_ch_native.py

echo "== 恢复 merge =="
$CH client -q "SYSTEM START MERGES kline_5m"

echo "== 验证 =="
$CH client -q "SELECT count(*) AS total FROM kline_5m"
$CH client -q "SELECT count(*), min(ts), max(ts) FROM kline_5m WHERE symbol='sh600000'"

