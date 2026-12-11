#!/usr/bin/env python3
import os, time
import numpy as np
import http.client, urllib.parse
from multiprocessing import Pool
from lc5_to_ch_native import DT_IN, native_block

ROOT = '/home/xjg/data/vipdoc_new'
Q = urllib.parse.quote('INSERT INTO kline_5m FORMAT Native')
FILES_PER_TASK = 50
TARGET = int(os.environ.get('TARGET', '20260213'))
TAIL_DAYS = 20          # 末尾只读最近 20 天

def _mask(arr):
    di = arr['m_date'].astype('int64')
    y = di//2048+2004; mo=(di%2048)//100; dd=(di%2048)%100
    return (y*10000 + mo*100 + dd) == TARGET

def parse_tail(path):
    size = os.path.getsize(path)
    n = size // 32
    n_back = min(n, 48 * TAIL_DAYS)
    with open(path, 'rb') as f:
        f.seek((n - n_back) * 32)
        buf = f.read()
    arr = np.frombuffer(buf, dtype=DT_IN)
    m = _mask(arr)
    return arr[m] if m.any() else None

def parse_full(path):
    arr = np.fromfile(path, dtype=DT_IN)
    return arr[_mask(arr)]

_conn = None
def _post(body):
    global _conn
    last = None
    for _ in range(5):
        try:
            if _conn is None:
                _conn = http.client.HTTPConnection('127.0.0.1', 8123)
            _conn.request('POST', '/?query='+Q, body, {'Content-Type':'application/octet-stream'})
            resp = _conn.getresponse(); rb = resp.read()
            if resp.status != 200:
                raise RuntimeError(f"{resp.status}: {rb[:200]!r}")
            return
        except (BrokenPipeError, ConnectionResetError) as e:
            last = e
            try: _conn.close()
            except Exception: pass
            _conn = None
            time.sleep(1)
    raise RuntimeError(f"retry fail: {last}")

def worker(task):
    parts = []; rows = 0
    for sym, path in task:
        if not os.path.exists(path):
            continue
        sub = parse_tail(path)
        if sub is None:                 # 末尾没找到 → 回退全读（补历史用）
            sub = parse_full(path)
        if len(sub) == 0:
            continue
        parts.append(native_block(sym, sub))
        rows += len(sub)
    if not parts:
        return 0
    _post(b''.join(parts))
    return rows

def main():
    files = []
    for mk in ('sh','sz','bj'):
        p = os.path.join(ROOT, mk, 'fzline')
        if os.path.isdir(p):
            for fn in sorted(os.listdir(p)):
                if fn.endswith('.lc5'):
                    files.append((fn[:-4], os.path.join(p, fn)))
    tasks = [files[i:i+FILES_PER_TASK] for i in range(0, len(files), FILES_PER_TASK)]
    print(f'目标 {TARGET}, 文件 {len(files)}, 任务 {len(tasks)}', flush=True)
    t0 = time.time(); total = 0
    with Pool(4) as pool:
        for n in pool.imap_unordered(worker, tasks):
            total += n
    print(f'完成 {total:,} 行, {time.time()-t0:.1f}s', flush=True)

if __name__ == '__main__':
    main()
