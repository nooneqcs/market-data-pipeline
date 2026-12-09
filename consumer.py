from kafka import KafkaConsumer
import redis, json

r = redis.Redis(host="localhost", port=6379, decode_responses=True)
c = KafkaConsumer("market_ticks", bootstrap_servers="localhost:9092",
                  auto_offset_reset="latest", group_id="demo")
print("consuming...")
for msg in c:
    t = json.loads(msg.value)
    r.set(f"quote:{t['InstrumentID']}", json.dumps(t))
    print("cached", t)
