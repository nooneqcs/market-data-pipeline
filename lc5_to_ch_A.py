#!/usr/bin/env python3
import os, time
import numpy as np
import http.client, urllib.parse
from lc5_to_ch_native import DT_IN, native_block

ROOT = '/home/xjg/data/vipdoc_new'
Q = urllib.parse.quote('INSERT INTO kline_5m FORMAT Native')
THRESH = 500000      # 每月缓冲 50 万行就 flush（40 缓冲 ≈ 1.2GB 内存）

_conn = None
def _post(body):
    global _conn
    if _conn is None:
        _conn = http.client.HTTPConnection('127.0.0.1', 8123)
    _conn.request('POST', '/?query='+Q, body, {'Content-Type':'application/octet-stream'})
    resp = _conn.getresponse(); resp.read()
    if resp.status != 200:
        raise RuntimeError(resp.status)

def main():
    files = []
    for mk in ('sh','sz','bj'):
        p = os.path.join(ROOT, mk, 'fzline')
        if os.path.isdir(p):
            for fn in sorted(os.listdir(p)):
                if fn.endswith('.lc5'):
                    files.append((fn[:-4], os.path.join(p, fn)))
    print(f'文件 {len(files)}', flush=True)
    buf = {}   # ym -> [payload list, rowcount]
    t0 = time.time(); total = 0
    for i, (sym, path) in enumerate(files, 1):
        arr = np.fromfile(path, dtype=DT_IN)
        if len(arr) == 0: continue
        di = arr['m_date'].astype('int64')
        y = di//2048+2004; mo = (di%2048)//100
        ym = (y*100 + mo).astype('int64')
        for m in np.unique(ym):
            sub = arr[ym == m]
            b = buf.setdefault(int(m), [[], 0])
            b[0].append(native_block(sym, sub)); b[1] += len(sub)
            if b[1] >= THRESH:
                _post(b''.join(b[0])); total += b[1]
                buf[int(m)] = [[], 0]
        if i % 1000 == 0:
            print(f'{i}/{len(files)}, {time.time()-t0:.0f}s', flush=True)
    for m, b in buf.items():          # 收尾 flush
        if b[1]:
            _post(b''.join(b[0])); total += b[1]
    print(f'完成 {total:,} 行, {time.time()-t0:.1f}s', flush=True)

if __name__ == '__main__':
    main()
