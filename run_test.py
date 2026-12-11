import time
import json
import csv
import os
import random
import threading
import paho.mqtt.client as mqtt
from influxdb_client import InfluxDBClient, Point
from influxdb_client.client.write_api import SYNCHRONOUS

CSV_FILE = "measurements.csv"

# Initializare InfluxDB
client_influx = InfluxDBClient(url="http://localhost:8086", token="my-super-secret-auth-token-12345", org="telecom")
write_api = client_influx.write_api(write_options=SYNCHRONOUS)

with open(CSV_FILE, mode='w', newline='') as f:
    writer = csv.writer(f)
    writer.writerow(["device_id", "metric", "room", "seq", "t_pub", "t_sub", "t_db_ack"])

# 1. Subscriber Bridge
def on_message(client, userdata, msg):
    t_sub = time.time_ns()
    try:
        payload = json.loads(msg.payload.decode('utf-8'))
        device_id = payload.get("device_id")
        seq = payload.get("seq")
        t_pub = payload.get("t_pub")
        val = payload.get("val")

        parts = msg.topic.split('/')
        room = parts[1] if len(parts) > 1 else "unknown"
        metric = parts[3] if len(parts) > 3 else "val"

        point = Point(metric).tag("device_id", device_id).tag("room", room).field("value", float(val))
        write_api.write(bucket="smarthome", org="telecom", record=point)
        t_db_ack = time.time_ns()

        with open(CSV_FILE, mode='a', newline='') as f:
            writer = csv.writer(f)
            writer.writerow([device_id, metric, room, seq, t_pub, t_sub, t_db_ack])

        if seq % 10 == 0:
            print(f"[+] Inregistrat: {device_id} seq={seq}")
    except Exception as e:
        print(f"Eroare procesare: {e}")

sub_client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION1, client_id="test_bridge")
sub_client.on_message = on_message
sub_client.connect("localhost", 1883, 60)
sub_client.subscribe("home/#", qos=0)
sub_client.loop_start()

# 2. Publishers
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

running = True
def run_dev(dev):
    pub = mqtt.Client(mqtt.CallbackAPIVersion.VERSION1, client_id=f"dev_{dev['id']}")
    pub.connect("localhost", 1883, 60)
    topic = f"home/{dev['room']}/{dev['id']}/{dev['metric']}"
    seq = 0
    interval = 1.0 / dev["rate"]
    while running:
        seq += 1
        t_pub = time.time_ns()
        val = round(random.uniform(200.0, 2500.0) if dev["metric"] == "power" else random.uniform(18.0, 26.0), 2)
        data = {"device_id": dev["id"], "seq": seq, "t_pub": t_pub, "val": val}
        raw = json.dumps(data)
        pad = dev["size"] - len(raw.encode('utf-8')) - 12
        if pad > 0:
            data["pad"] = "X" * pad
            raw = json.dumps(data)
        pub.publish(topic, raw, qos=0)
        time.sleep(interval)
    pub.disconnect()

threads = []
for dev in DEVICES:
    t = threading.Thread(target=run_dev, args=(dev,), daemon=True)
    t.start()
    threads.append(t)

print("[*] Rulare pornita. Colectam date timp de 45 de secunde...")
time.sleep(45)
running = False
time.sleep(2)
sub_client.loop_stop()
sub_client.disconnect()
print("[*] Test finalizat cu succes.")
