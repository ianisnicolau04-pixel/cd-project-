import os

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

T_VALUES = {2: 12.706, 3: 4.303, 4: 3.182, 5: 2.776}
GROUP = ["devices", "qos", "load"]
KPIS = {
    "l1_p50": ("L1 latency p50 (device to subscriber)", "ms"),
    "l1_p95": ("L1 latency p95 (device to subscriber)", "ms"),
    "l2_p50": ("L2 latency p50 (subscriber to database)", "ms"),
    "l2_p95": ("L2 latency p95 (subscriber to database)", "ms"),
    "pdr": ("Packet delivery ratio", "%"),
    "msgs_per_s": ("Throughput", "messages per second"),
    "bytes_all": ("Bytes on the wire per delivered message", "bytes"),
    "bytes_device_side": ("Bytes per message, device side only", "bytes"),
}


def confidence(values):
    if len(values) < 2:
        return np.nan
    return T_VALUES[len(values)] * values.std() / np.sqrt(len(values))


def main():
    runs = pd.read_csv("results/runs.csv")
    groups = runs.groupby(GROUP)

    table = groups.size().rename("runs").to_frame()
    table["samples_per_run"] = groups["samples"].mean().round()
    table["duplicates"] = groups["duplicates"].sum()
    for kpi in KPIS:
        table[kpi] = groups[kpi].mean()
        table[kpi + "_ci95"] = groups[kpi].apply(confidence)
    table.round(2).to_csv("results/summary.csv")
    print(table.round(2).to_string())

    os.makedirs("results/plots", exist_ok=True)
    scales = sorted(runs["devices"].unique())
    for kpi, (title, unit) in KPIS.items():
        plt.figure(figsize=(7, 4))
        series = [(0, "steady"), (0, "bursty"), (1, "steady"), (1, "bursty")]
        for number, (qos, load) in enumerate(series):
            heights = [table[kpi].get((s, qos, load), np.nan) for s in scales]
            errors = [table[kpi + "_ci95"].get((s, qos, load), np.nan) for s in scales]
            positions = np.arange(len(scales)) + (number - 1.5) * 0.2
            plt.bar(positions, heights, 0.18, yerr=np.nan_to_num(errors), capsize=3, label=f"QoS {qos}, {load}")
        plt.xticks(range(len(scales)), scales)
        plt.xlabel("number of devices")
        plt.ylabel(unit)
        plt.title(title)
        plt.legend()
        plt.tight_layout()
        plt.savefig(f"results/plots/{kpi}.png")
        plt.close()


if __name__ == "__main__":
    main()
