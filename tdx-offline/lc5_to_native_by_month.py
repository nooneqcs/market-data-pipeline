#!/usr/bin/env python3
import os, time
import numpy as np
from lc5_to_ch_native import DT_IN, native_block

ROOT = '/home/xjg/data/vipdoc_new'
OUT  = '/home/xjg/data/by_month'
os.makedirs(OUT, exist_ok=True)

handle = {}
def get_h(ym):
    if ym not in handle:
        handle[ym] = open(f'{OUT}/{ym}.native', 'wb')
    return handle[ym]

def main():
    files = []
    for mk in ('sh','sz','bj'):
        p = os.path.join(ROOT, mk, 'fzline')
        if os.path.isdir(p):
            for fn in sorted(os.listdir(p)):
                if fn.endswith('.lc5'):
                    files.append((fn[:-4], os.path.join(p, fn)))
    print(f'文件 {len(files)}', flush=True)
    t0 = time.time()
    for i, (sym, path) in enumerate(files, 1):
        arr = np.fromfile(path, dtype=DT_IN)
        if len(arr) == 0:
            continue
        di = arr['m_date'].astype('int64')
        y = di//2048+2004; mo = (di%2048)//100
        ym = (y*100 + mo).astype('int64')
        for m in np.unique(ym):
            get_h(int(m)).write(native_block(sym, arr[ym == m]))
        if i % 1000 == 0:
            print(f'{i}/{len(files)}, {time.time()-t0:.0f}s', flush=True)
    for h in handle.values():
        h.close()
    print(f'完成 {time.time()-t0:.1f}s, 月份 {len(handle)}', flush=True)

if __name__ == '__main__':
    main()

