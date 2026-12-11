from kafka import KafkaProducer
import json, time, random

p = KafkaProducer(bootstrap_servers="localhost:9092",
                  value_serializer=lambda v: json.dumps(v).encode())
inst, px = "au2612", 837.0
while True:
    px += random.uniform(-0.5, 0.5)
    tick = {"InstrumentID": inst, "LastPrice": round(px, 2),
            "BidPrice1": round(px - 0.2, 2)}
    p.send("market_ticks", tick); p.flush()
    print("sent", tick)
    time.sleep(0.5)
