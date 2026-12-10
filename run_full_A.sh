#!/bin/bash
set -e
cd ~/projects/tdx-loader
CH="$HOME/clickhouse"

echo "== 清表 =="
$CH client -q "TRUNCATE TABLE kline_5m"

echo "== 停 merge =="
$CH client -q "SYSTEM STOP MERGES kline_5m"

echo "== 导入（A 版）=="
python3 lc5_to_ch_A.py

echo "== 恢复 merge =="
$CH client -q "SYSTEM START MERGES kline_5m"

echo "== 验证 =="
$CH client -q "SELECT count(*) AS total FROM kline_5m"
$CH client -q "SELECT count(*) AS sh600000 FROM kline_5m WHERE symbol='sh600000'"
$CH client -q "SELECT partition FROM system.parts WHERE table='kline_5m' AND active LIMIT 3"
