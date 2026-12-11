import argparse
import csv
import json
import os
import queue
import signal
import threading
import time

import numpy as np
import paho.mqtt.client as mqtt
from influxdb_client import InfluxDBClient, Point, WritePrecision
from influxdb_client.client.write_api import SYNCHRONOUS

INFLUX_URL = "http://localhost:8086"
INFLUX_TOKEN = "my-super-secret-auth-token-12345"
INFLUX_ORG = "telecom"
INFLUX_BUCKET = "smarthome"
BROKER = "localhost"
KPI_INTERVAL = 5
BATCH_SIZE = 500

messages = queue.Queue()
running = True

seen = set()
highest_seq = {}
duplicates = 0
window_l1 = []
window_l2 = []


def read_settings():
    parser = argparse.ArgumentParser()
    parser.add_argument("--qos", type=int, default=0, choices=[0, 1])
    parser.add_argument("--run-id", default="live")
    return parser.parse_args()


def on_message(client, userdata, msg):
    messages.put((time.time_ns(), msg.topic, msg.payload))


def stop(signal_number, frame):
    global running
    running = False


def take_batch():
    batch = []
    try:
        batch.append(messages.get(timeout=1))
    except queue.Empty:
        return batch
    while len(batch) < BATCH_SIZE and not messages.empty():
        batch.append(messages.get())
    return batch


def save_batch(batch, writer, write_api):
    global duplicates

    rows = []
    points = []
    for t_sub, topic, payload in batch:
        try:
            data = json.loads(payload)
            device_id = data["device_id"]
            seq = data["seq"]
            t_pub = data["t_pub"]
            value = float(data["value"])
        except (ValueError, KeyError):
            continue

        parts = topic.split("/")
        room = parts[1]
        metric = parts[3]

        duplicate = (device_id, seq) in seen
        seen.add((device_id, seq))
        rows.append([device_id, metric, room, seq, t_pub, t_sub, duplicate])

        if duplicate:
            duplicates += 1
        else:
            highest_seq[device_id] = max(highest_seq.get(device_id, 0), seq)
            point = Point(metric).tag("device_id", device_id).tag("room", room).field("value", value)
            points.append(point.time(t_pub, WritePrecision.NS))

    if points:
        write_api.write(bucket=INFLUX_BUCKET, org=INFLUX_ORG, record=points)
    t_db_ack = time.time_ns()

    for device_id, metric, room, seq, t_pub, t_sub, duplicate in rows:
        if duplicate:
            writer.writerow([device_id, metric, room, seq, t_pub, t_sub, "", 1])
        else:
            writer.writerow([device_id, metric, room, seq, t_pub, t_sub, t_db_ack, 0])
            window_l1.append((t_sub - t_pub) / 1e6)
            window_l2.append((t_db_ack - t_sub) / 1e6)


def percentile(values, p):
    if not values:
        return 0.0
    return float(np.percentile(values, p))


def save_kpi(write_api, run_id):
    expected = sum(highest_seq.values())
    pdr = 100 * len(seen) / expected if expected else 0.0

    point = Point("kpi").tag("run", run_id)
    point.field("l1_p50_ms", percentile(window_l1, 50))
    point.field("l1_p95_ms", percentile(window_l1, 95))
    point.field("l2_p50_ms", percentile(window_l2, 50))
    point.field("l2_p95_ms", percentile(window_l2, 95))
    point.field("msgs_per_s", len(window_l1) / KPI_INTERVAL)
    point.field("pdr_percent", pdr)
    point.field("duplicates", duplicates)
    write_api.write(bucket=INFLUX_BUCKET, org=INFLUX_ORG, record=point)

    window_l1.clear()
    window_l2.clear()


def save_messages(settings):
    os.makedirs("results/logs", exist_ok=True)
    log_file = open(f"results/logs/{settings.run_id}.csv", "w", newline="")
    writer = csv.writer(log_file)
    writer.writerow(["device_id", "metric", "room", "seq", "t_pub", "t_sub", "t_db_ack", "duplicate"])

    influx = InfluxDBClient(url=INFLUX_URL, token=INFLUX_TOKEN, org=INFLUX_ORG)
    write_api = influx.write_api(write_options=SYNCHRONOUS)

    next_kpi = time.time() + KPI_INTERVAL
    while running or not messages.empty():
        batch = take_batch()
        if batch:
            save_batch(batch, writer, write_api)
        if time.time() >= next_kpi:
            save_kpi(write_api, settings.run_id)
            log_file.flush()
            next_kpi += KPI_INTERVAL

    log_file.close()
    influx.close()


def main():
    settings = read_settings()
    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)

    worker = threading.Thread(target=save_messages, args=(settings,))
    worker.start()

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f"bridge_{settings.run_id}")
    client.on_message = on_message
    client.connect(BROKER, 1883, 60)
    client.subscribe("home/#", qos=settings.qos)
    client.loop_start()
    print(f"Bridge running (QoS {settings.qos}, run {settings.run_id}). Press Ctrl+C to stop.", flush=True)

    while running:
        time.sleep(0.2)

    client.disconnect()
    client.loop_stop()
    worker.join()
    print(f"Bridge stopped. {len(seen)} messages saved, {duplicates} duplicates.", flush=True)


if __name__ == "__main__":
    main()
