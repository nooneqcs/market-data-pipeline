import os, io, logging
import numpy as np
import pandas as pd
from sqlalchemy import create_engine
from psycopg2 import sql

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

DAY_DTYPE = np.dtype([('Date','u4'),('Open','u4'),('High','u4'),('Low','u4'),('Close','u4'),
                      ('Amount','f4'),('Volume','u4'),('Reserve','u4')])
MIN_DTYPE = np.dtype([('m_date','u2'),('m_time','u2'),('Open','f4'),('High','f4'),('Low','f4'),
                      ('Close','f4'),('Amount','f4'),('Volume','u4'),('Reserve','u4')])

def read_day(path):
    df = pd.DataFrame(np.fromfile(path, dtype=DAY_DTYPE))
    df['year']  = df['Date'] // 10000
    df['month'] = (df['Date'] % 10000) // 100
    df['day']   = df['Date'] % 100
    for c in ('Open','High','Low','Close'):
        df[c] = df[c] / 100.0
    df.index = pd.to_datetime(df[['year','month','day']])
    df = df.drop(columns=['Date','year','month','day','Reserve'])
    return df.sort_index().loc[~df.index.duplicated(keep='last')]

def read_min(path):
    df = pd.DataFrame(np.fromfile(path, dtype=MIN_DTYPE))
    df['year']   = df['m_date'] // 2048 + 2004
    df['month']  = (df['m_date'] % 2048) // 100
    df['day']    = df['m_date'] % 2048 % 100
    df['hour']   = df['m_time'] // 60
    df['minute'] = df['m_time'] % 60
    df.index = pd.to_datetime(df[['year','month','day','hour','minute']])
    df = df.drop(columns=['m_date','m_time','Reserve','year','month','day','hour','minute'])
    return df.sort_index().loc[~df.index.duplicated(keep='last')]

DDL = """
CREATE TABLE IF NOT EXISTS {tbl} (
    "index"  TIMESTAMP NOT NULL,
    "Open"   DOUBLE PRECISION,
    "High"   DOUBLE PRECISION,
    "Low"    DOUBLE PRECISION,
    "Close"  DOUBLE PRECISION,
    "Amount" DOUBLE PRECISION,
    "Volume" BIGINT
);
"""

def load_dir(engine, directory, prefixes, reader):
    if not os.path.isdir(directory):
        logging.warning("skip (no dir): %s", directory); return
    ok = fail = 0
    conn = engine.raw_connection()
    try:
        cur = conn.cursor()
        for fn in sorted(os.listdir(directory)):
            stem, ext = os.path.splitext(fn)
            if ext.lower() not in ('.day', '.lc5', '.lc1'): continue
            if prefixes and not stem.lower().startswith(tuple(p.lower() for p in prefixes)): continue
            try:
                df = reader(os.path.join(directory, fn))
                if df.empty: continue
                tbl = sql.Identifier(stem)
                cur.execute(sql.SQL(DDL).format(tbl=tbl))
                cur.execute(sql.SQL("TRUNCATE {}").format(tbl))
                buf = io.StringIO(); df.to_csv(buf, sep='\t', header=False, index=True); buf.seek(0)
                cur.copy_from(buf, stem, null='')
                conn.commit(); ok += 1
                logging.info("OK   %s rows=%d", stem, len(df))
            except Exception as e:
                conn.rollback(); fail += 1
                logging.error("FAIL %s: %s", stem, e)
    finally:
        conn.close()
    logging.info("done %s: ok=%d fail=%d", directory, ok, fail)

if __name__ == '__main__':
    engine = create_engine("postgresql+psycopg2://postgres:%s@localhost:5432/day" % os.environ["PG_PASS"])
    BASE = os.path.expanduser("~/data/vipdoc")
    SZ = ['sz000','sz001','sz002','sz003','sz300','sz301','sz399001']
    SH = ['sh600','sh601','sh603','sh605','sh688','sh999999']
    BJ = ['bj8','bj4']
    load_dir(engine, f"{BASE}/sz/lday", SZ, read_day)
    load_dir(engine, f"{BASE}/sh/lday", SH, read_day)
    load_dir(engine, f"{BASE}/bj/lday", BJ, read_day)
