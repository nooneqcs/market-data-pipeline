#!/usr/bin/env python3
import os, time
import numpy as np
import http.client, urllib.parse
from multiprocessing import Pool

ROOT = '/home/xjg/data/vipdoc_new'
Q = urllib.parse.quote('INSERT INTO kline_5m FORMAT Native')
DT_IN = np.dtype([('m_date','<u2'),('m_time','<u2'),('O','<f4'),('H','<f4'),
                  ('L','<f4'),('C','<f4'),('A','<f4'),('V','<u4'),('R','<u4')])
FILES_PER_TASK = 50

def _varint(n):
    out = bytearray()
    while True:
        b = n & 0x7f; n >>= 7
        if n: out.append(b | 0x80)
        else: out.append(b); break
    return bytes(out)

def _str(b):
    return _varint(len(b)) + b

def ymd_to_days(y, m, d):
    y = y - (m <= 2)
    era = np.where(y >= 0, y, y - 399) // 400
    yoe = y - era * 400
    mp = np.where(m > 2, m - 3, m + 9)
    doy = (153 * mp + 2) // 5 + d - 1
    doe = yoe * 365 + yoe // 4 - yoe // 100 + doy
    return era * 146097 + doe - 719468

def native_block(sym, arr):
    n = len(arr)
    di = arr['m_date'].astype('int64')
    y = di//2048+2004; mo=(di%2048)//100; dd=(di%2048)%100
    hh = arr['m_time'].astype('int64')//60; mi = arr['m_time'].astype('int64')%60
    days = ymd_to_days(y, mo, dd)                       # 自 1970-01-01 天数
    ts_unix = (days*86400 + hh*3600 + mi*60-28800).astype('<u4')   # Unix 秒
    sb = sym.encode('ascii')
    sym_col = (_varint(len(sb)) + sb) * n
    cols = [
        (b'symbol', b'String',   sym_col),
        (b'ts',     b'DateTime', ts_unix.tobytes()),
        (b'open',   b'Float64',  arr['O'].astype('<f8').tobytes()),
        (b'high',   b'Float64',  arr['H'].astype('<f8').tobytes()),
        (b'low',    b'Float64',  arr['L'].astype('<f8').tobytes()),
        (b'close',  b'Float64',  arr['C'].astype('<f8').tobytes()),
        (b'amount', b'Float64',  arr['A'].astype('<f8').tobytes()),
        (b'volume', b'Int64',    arr['V'].astype('<i8').tobytes()),
    ]
    out = [_varint(len(cols)), _varint(n)]
    for name, typ, data in cols:
        out.append(_str(name)); out.append(_str(typ)); out.append(data)
    return b''.join(out)

_conn = None
def worker(task):
    global _conn
    if _conn is None:
        _conn = http.client.HTTPConnection('127.0.0.1', 8123)
    parts = []; rows = 0
    for sym, path in task:
        arr = np.fromfile(path, dtype=DT_IN)
        if len(arr) == 0: continue
        parts.append(native_block(sym, arr)); rows += len(arr)
    if not parts: return 0
    body = b''.join(parts)
    _conn.request('POST', '/?query='+Q, body, {'Content-Type': 'application/octet-stream'})
    resp = _conn.getresponse()
    rb = resp.read()
    if resp.status != 200:
        raise RuntimeError(f"INSERT failed {resp.status}: {rb[:200]!r}")

    return rows

def main():
    files = []
    for mk in ('sh','sz','bj'):
        p = os.path.join(ROOT, mk, 'fzline')
        if os.path.isdir(p):
            for fn in sorted(os.listdir(p)):
                if fn.endswith('.lc5'): files.append((fn[:-4], os.path.join(p, fn)))
    tasks = [files[i:i+FILES_PER_TASK] for i in range(0, len(files), FILES_PER_TASK)]
    print(f"总文件 {len(files)}, 任务 {len(tasks)}", flush=True)
    t0 = time.time(); total = 0; done = 0
    with Pool(4) as pool:
        for n in pool.imap_unordered(worker, tasks):
            total += n; done += 1
            if done % 10 == 0:
                el = time.time()-t0
                print(f"{done}/{len(tasks)}, {total:,} 行, {el:.0f}s, {total/el:,.0f} 行/s", flush=True)
    el = time.time()-t0
    print(f"完成 {total:,} 行, {el:.1f}s, {total/el:,.0f} 行/s", flush=True)

if __name__ == '__main__':
    main()

