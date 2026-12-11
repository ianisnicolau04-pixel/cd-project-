import time
import json
import random
import threading
import paho.mqtt.client as mqtt

MQTT_BROKER = "localhost"

DEVICES = [
    {"id": "pm_01", "room": "kitchen", "metric": "power", "rate": 1.0, "size": 250},
    {"id": "pm_02", "room": "living",  "metric": "power", "rate": 1.0, "size": 250},
    {"id": "pm_03", "room": "garage",  "metric": "power", "rate": 1.0, "size": 250},
    {"id": "pm_04", "room": "hvac",    "metric": "power", "rate": 1.0, "size": 250},
    {"id": "th_01", "room": "bedroom1","metric": "temp",  "rate": 0.5, "size": 150},
    {"id": "th_02", "room": "bedroom2","metric": "temp",  "rate": 0.5, "size": 150},
    {"id": "th_03", "room": "living",  "metric": "temp",  "rate": 0.5, "size": 150},
    {"id": "amb_01","room": "bath",    "metric": "hum",   "rate": 1.0, "size": 100},
    {"id": "amb_02","room": "hall",    "metric": "hum",   "rate": 1.0, "size": 100},
    {"id": "amb_03","room": "balcony", "metric": "hum",   "rate": 1.0, "size": 100},
]

def run_device(dev):
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION1, client_id=f"pub_{dev['id']}")
    client.connect(MQTT_BROKER, 1883, 60)
    topic = f"home/{dev['room']}/{dev['id']}/{dev['metric']}"
    seq = 0
    interval = 1.0 / dev["rate"]

    while True:
        seq += 1
        t_pub = time.time_ns()
        val = round(random.uniform(200.0, 2500.0) if dev["metric"] == "power" else random.uniform(18.0, 26.0), 2)
        
        data = {"device_id": dev["id"], "seq": seq, "t_pub": t_pub, "val": val}
        raw = json.dumps(data)
        pad = dev["size"] - len(raw.encode('utf-8')) - 12
        if pad > 0:
            data["pad"] = "X" * pad
            raw = json.dumps(data)

        client.publish(topic, raw, qos=0)
        time.sleep(interval)

if __name__ == "__main__":
    print(f"[*] Starting {len(DEVICES)} sensors...")
    for dev in DEVICES:
        t = threading.Thread(target=run_device, args=(dev,), daemon=True)
        t.start()
    while True:
        time.sleep(1)
