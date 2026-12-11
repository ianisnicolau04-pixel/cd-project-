import argparse
import csv
import json
import os
import signal
import subprocess
import sys
import time

import pandas as pd

SCALES = [10, 50, 100]
QOS_LEVELS = [0, 1]
LOADS = ["steady", "bursty"]
WARMUP = 20
RESULTS_FILE = "results/runs.csv"
COLUMNS = ["devices", "qos", "load", "seed", "duration", "sent", "received", "duplicates", "pdr",
           "samples", "l1_p50", "l1_p95", "l1_p99", "l1_max", "l2_p50", "l2_p95", "msgs_per_s",
           "bytes_device_side", "bytes_all"]


def start_capture(path):
    subprocess.run(["docker", "rm", "-f", "mqtt_capture"], capture_output=True)
    command = ["docker", "run", "--rm", "--name", "mqtt_capture", "--network", "container:mosquitto_broker",
               "--cap-add", "NET_RAW", "--cap-add", "NET_ADMIN", "--entrypoint", "tcpdump",
               "smarthome-devices", "-i", "eth0", "-nn", "-e", "-q", "-tt", "tcp", "port", "1883"]
    return subprocess.Popen(command, stdout=open(path, "w"), stderr=open(path + ".err", "w"))


def stop_capture(capture):
    subprocess.run(["docker", "stop", "mqtt_capture"], capture_output=True)
    capture.wait()


def count_bytes(path, start, end):
    gateway = subprocess.run(["docker", "inspect", "mosquitto_broker", "--format",
                              "{{range .NetworkSettings.Networks}}{{.Gateway}}{{end}}"],
                             capture_output=True, text=True).stdout.strip()
    device_side = 0
    total = 0
    with open(path) as file:
        for line in file:
            try:
                moment = float(line.split()[0])
                size = int(line.split(" length ")[1].split(":")[0])
            except (ValueError, IndexError):
                continue
            if start <= moment < end:
                total += size
                if f" {gateway}." not in line:
                    device_side += size
    return device_side, total


def read_sent(output):
    for line in output.splitlines():
        if line.startswith("["):
            return sum(item["messages_sent"] for item in json.loads(line))
    raise RuntimeError("publishers did not finish:\n" + output[-1000:])


def run_once(devices, qos, load, seed, duration):
    run_id = f"matrix_{devices}dev_qos{qos}_{load}_seed{seed}"
    capture_file = f"results/{run_id}.capture"

    capture = start_capture(capture_file)
    bridge = subprocess.Popen([sys.executable, "bridge.py", "--qos", str(qos), "--run-id", run_id],
                              stdout=subprocess.DEVNULL)
    time.sleep(4)
    try:
        publishers = subprocess.run(["docker", "compose", "run", "--rm", "-T", "devices",
                                     "--devices", str(devices), "--qos", str(qos), "--load", load,
                                     "--seed", str(seed), "--duration", str(duration)],
                                    capture_output=True, text=True)
        time.sleep(3)
    finally:
        bridge.send_signal(signal.SIGINT)
        bridge.wait()
        stop_capture(capture)

    sent = read_sent(publishers.stdout)
    log = pd.read_csv(f"results/logs/{run_id}.csv")
    unique = log[log["duplicate"] == 0]

    start = log["t_pub"].min() / 1e9 + WARMUP
    end = log["t_pub"].min() / 1e9 + duration
    kept = unique[unique["t_pub"] / 1e9 >= start]
    l1 = (kept["t_sub"] - kept["t_pub"]) / 1e6
    l2 = (kept["t_db_ack"] - kept["t_sub"]) / 1e6

    device_bytes, all_bytes = count_bytes(capture_file, start, end)
    os.remove(capture_file)
    os.remove(capture_file + ".err")

    values = [devices, qos, load, seed, duration, sent, len(unique), len(log) - len(unique),
              100 * len(unique) / sent, len(kept), l1.quantile(0.5), l1.quantile(0.95), l1.quantile(0.99),
              l1.max(), l2.quantile(0.5), l2.quantile(0.95), len(kept) / (duration - WARMUP),
              device_bytes / len(kept), all_bytes / len(kept)]
    values = [float(v) if isinstance(v, float) else v for v in values]
    return dict(zip(COLUMNS, values))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--seeds", type=int, nargs="+", default=[1, 2, 3, 4, 5])
    parser.add_argument("--duration", type=float, default=120)
    settings = parser.parse_args()

    os.makedirs("results", exist_ok=True)
    done = set()
    if os.path.exists(RESULTS_FILE):
        for row in csv.DictReader(open(RESULTS_FILE)):
            done.add((row["devices"], row["qos"], row["load"], row["seed"]))
    else:
        with open(RESULTS_FILE, "w", newline="") as file:
            csv.writer(file).writerow(COLUMNS)

    for seed in settings.seeds:
        for devices in SCALES:
            for qos in QOS_LEVELS:
                for load in LOADS:
                    if (str(devices), str(qos), load, str(seed)) in done:
                        continue
                    result = run_once(devices, qos, load, seed, settings.duration)
                    with open(RESULTS_FILE, "a", newline="") as file:
                        csv.DictWriter(file, COLUMNS).writerow(result)
                    print({k: round(v, 2) if isinstance(v, float) else v for k, v in result.items()}, flush=True)


if __name__ == "__main__":
    main()
