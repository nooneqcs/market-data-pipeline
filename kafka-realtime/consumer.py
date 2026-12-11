from kafka import KafkaConsumer
from kafka.structs import TopicPartition, OffsetAndMetadata
import redis, json, datetime, http.client, urllib.parse, os, signal, time

FROM  = os.environ.get("FROM", "latest")
GROUP = os.environ.get("GROUP", "ch_demo")
IDLE  = int(os.environ.get("IDLE_MS", "0"))

r = redis.Redis(host="localhost", port=6379, decode_responses=True,
                socket_connect_timeout=5, socket_timeout=5)
c = KafkaConsumer("market_ticks", bootstrap_servers="localhost:9092",
                  auto_offset_reset=FROM, group_id=GROUP,
                  enable_auto_commit=False,          # 手动提交：先入库，再提交位点
                  consumer_timeout_ms=(IDLE if IDLE > 0 else 2147483647))

Q = urllib.parse.quote("INSERT INTO market_tick FORMAT JSONEachRow")
buf = []
pending = {}          # TopicPartition -> 下一条应提交的 offset
last_flush = time.time()

def _bye(signum, frame):
    raise KeyboardInterrupt()      # 转入 finally：flush 剩余 + close 退组

signal.signal(signal.SIGTERM, _bye)
signal.signal(signal.SIGINT, _bye)

def flush():
    global buf, pending, last_flush
    if not buf:
        return
    body = "\n".join(json.dumps(x) for x in buf).encode()
    conn = http.client.HTTPConnection("127.0.0.1", 8123, timeout=5)   # 每次新建，不复用
    try:
        conn.request("POST", "/?query=" + Q, body,
                     {"Content-Type": "application/octet-stream"})
        resp = conn.getresponse()
        txt = resp.read().decode("utf-8", "replace")
        if resp.status != 200:
            raise RuntimeError(f"CH insert failed {resp.status}: {txt}")
        if pending:                    # 只有入库成功才提交
            try:
                c.commit(offsets={tp: OffsetAndMetadata(off, "") for tp, off in pending.items()})
            except Exception as e:
                print("commit failed", e)
        print("flushed", len(buf), datetime.datetime.now().strftime("%H:%M:%S"))
        buf = []
        pending = {}
        last_flush = time.time()
    finally:
        conn.close()

def _d(v):
    return f"{v[0:4]}-{v[4:6]}-{v[6:8]}" if v and len(v) == 8 else None

def tick_ts(t):
    day = _d(t.get("ActionDay")) or datetime.date.today().isoformat()
    ut  = t.get("UpdateTime") or "00:00:00"
    ms  = t.get("UpdateMillisec") or 0
    return f"{day} {ut}.{int(ms):03d}"

def trading_day(t):
    return _d(t.get("TradingDay")) or datetime.date.today().isoformat()

print("consumer start:", GROUP, FROM)
try:
    for msg in c:
        try:
            t = json.loads(msg.value)
            r.set(f"quote:{t['InstrumentID']}", json.dumps(t, ensure_ascii=False))
            buf.append({"instrument": t["InstrumentID"],
                        "ts": tick_ts(t),
                        "trading_day": trading_day(t),
                        "last_price": float(t.get("LastPrice") or 0),
                        "bid_price1": float(t.get("BidPrice1") or 0)})
            pending[TopicPartition(msg.topic, msg.partition)] = msg.offset + 1
        except Exception as e:
            print("bad msg", msg.value[:200], e)
            continue
        if len(buf) >= 100 or time.time() - last_flush >= 1.0:
            flush()
except KeyboardInterrupt:
    print("bye, shutting down")
finally:
    flush()
    try:
        c.close()                  # 主动 LeaveGroup，不再留僵尸成员
    except Exception as e:
        print("close failed", e)
