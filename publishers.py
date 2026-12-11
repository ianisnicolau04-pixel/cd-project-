import argparse
import json
import random
import threading
import time

import paho.mqtt.client as mqtt

ROOMS = ["kitchen", "living", "bedroom1", "bedroom2", "bath", "hall", "garage", "office"]

DEVICE_TYPES = {
    "power": {"metric": "power", "rate": 1.0, "size": 250},
    "thermostat": {"metric": "temperature", "rate": 0.5, "size": 150},
    "ambient": {"metric": "humidity", "rate": 0.5, "size": 100},
}

BURST_FACTOR = 5
BURST_START = 30
BURST_LENGTH = 10
BURST_PERIOD = 60

SETPOINT = 21.0


def read_settings():
    parser = argparse.ArgumentParser()
    parser.add_argument("--broker", default="localhost")
    parser.add_argument("--devices", type=int, default=10)
    parser.add_argument("--qos", type=int, default=0, choices=[0, 1])
    parser.add_argument("--load", default="steady", choices=["steady", "bursty"])
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument("--duration", type=float, default=120)
    return parser.parse_args()


def make_devices(count):
    power_count = round(count * 0.6)
    thermostat_count = round(count * 0.2)
    ambient_count = count - power_count - thermostat_count

    devices = []
    for kind, how_many in [("power", power_count), ("thermostat", thermostat_count), ("ambient", ambient_count)]:
        for number in range(1, how_many + 1):
            device = dict(DEVICE_TYPES[kind])
            device["kind"] = kind
            device["id"] = f"{kind}_{number:03d}"
            device["room"] = ROOMS[len(devices) % len(ROOMS)]
            devices.append(device)
    return devices


def is_burst(elapsed, load):
    if load != "bursty":
        return False
    return BURST_START <= elapsed % BURST_PERIOD < BURST_START + BURST_LENGTH


def current_rate(device, elapsed, load):
    if is_burst(elapsed, load):
        return device["rate"] * BURST_FACTOR
    return device["rate"]


def make_value(device, rng, temperature):
    if device["kind"] == "power":
        return round(rng.uniform(200, 2500), 2)
    if device["kind"] == "thermostat":
        return round(temperature, 2)
    return round(rng.uniform(35, 65), 2)


def make_payload(device, seq, value):
    message = {"device_id": device["id"], "seq": seq, "t_pub": time.time_ns(), "value": value}
    text = json.dumps(message)
    missing = device["size"] - len(text) - len(', "pad": ""')
    if missing > 0:
        message["pad"] = "x" * missing
        text = json.dumps(message)
    return text


def run_device(device, client, settings, start_time, sent):
    rng = random.Random(f"{settings.seed}-{device['id']}")
    topic = f"home/{device['room']}/{device['id']}/{device['metric']}"
    seq = 0

    temperature = rng.uniform(19, 23)
    heating = temperature < SETPOINT
    last_check = start_time
    next_report = start_time + rng.uniform(0, 1 / device["rate"])

    while True:
        now = time.time()
        elapsed = now - start_time
        if elapsed >= settings.duration:
            break

        send_now = False

        if device["kind"] == "thermostat":
            if heating:
                temperature += 0.1 * (now - last_check)
            else:
                temperature -= 0.1 * (now - last_check)
            last_check = now

            if heating and temperature > SETPOINT + 0.5:
                heating = False
                send_now = True
            elif not heating and temperature < SETPOINT - 0.5:
                heating = True
                send_now = True

        if now >= next_report:
            send_now = True
            next_report += 1 / current_rate(device, elapsed, settings.load)

        if send_now:
            seq += 1
            value = make_value(device, rng, temperature)
            client.publish(topic, make_payload(device, seq, value), qos=settings.qos)

        wait = next_report - time.time()
        time.sleep(min(max(wait, 0), 0.5))

    sent[device["id"]] = seq


def main():
    settings = read_settings()
    devices = make_devices(settings.devices)

    clients = []
    for device in devices:
        client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=device["id"])
        client.connect(settings.broker, 1883, 60)
        client.loop_start()
        clients.append(client)

    time.sleep(2)
    print(f"{len(devices)} devices, QoS {settings.qos}, {settings.load} load, seed {settings.seed}, {settings.duration} s", flush=True)

    start_time = time.time()
    sent = {}
    threads = []
    for device, client in zip(devices, clients):
        thread = threading.Thread(target=run_device, args=(device, client, settings, start_time, sent))
        thread.start()
        threads.append(thread)

    for thread in threads:
        thread.join()

    time.sleep(3)
    for client in clients:
        client.disconnect()
        client.loop_stop()

    report = []
    for device in devices:
        report.append({"device_id": device["id"], "metric": device["metric"], "messages_sent": sent[device["id"]]})
    print(json.dumps(report), flush=True)


if __name__ == "__main__":
    main()
