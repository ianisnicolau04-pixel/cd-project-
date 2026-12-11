import time
import json
import csv
import os
import paho.mqtt.client as mqtt
from influxdb_client import InfluxDBClient, Point
from influxdb_client.client.write_api import SYNCHRONOUS

INFLUX_URL = "http://localhost:8086"
INFLUX_TOKEN = "my-super-secret-auth-token-12345"
INFLUX_ORG = "telecom"
INFLUX_BUCKET = "smarthome"
MQTT_BROKER = "localhost"
CSV_FILE = "measurements.csv"

client_influx = InfluxDBClient(url=INFLUX_URL, token=INFLUX_TOKEN, org=INFLUX_ORG)
write_api = client_influx.write_api(write_options=SYNCHRONOUS)

if not os.path.exists(CSV_FILE):
    with open(CSV_FILE, mode='w', newline='') as f:
        writer = csv.writer(f)
        writer.writerow(["device_id", "metric", "room", "seq", "t_pub", "t_sub", "t_db_ack"])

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
        write_api.write(bucket=INFLUX_BUCKET, org=INFLUX_ORG, record=point)
        t_db_ack = time.time_ns()

        with open(CSV_FILE, mode='a', newline='') as f:
            writer = csv.writer(f)
            writer.writerow([device_id, metric, room, seq, t_pub, t_sub, t_db_ack])

    except Exception as e:
        pass

mqtt_client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION1, client_id="influx_bridge")
mqtt_client.on_message = on_message
mqtt_client.connect(MQTT_BROKER, 1883, 60)
mqtt_client.subscribe("home/#", qos=0)

print("[*] Bridge running.")
mqtt_client.loop_forever()
