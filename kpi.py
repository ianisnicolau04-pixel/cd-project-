import pandas as pd
import numpy as np
import matplotlib.pyplot as plt

df = pd.read_csv("measurements.csv")
if len(df) < 30:
    print("Not enough data")
    exit()

# Scoatem primele 15% ca warm-up
df = df.iloc[int(len(df) * 0.15):].copy()

# Calcul latenta L1 (Device -> Subscriber) in milisecunde
df["L1_ms"] = (df["t_sub"] - df["t_pub"]) / 1e6

p50 = np.percentile(df["L1_ms"], 50)
p95 = np.percentile(df["L1_ms"], 95)

print("\n--- MIDTERM RESULTS ---")
print(f"Analyzed messages: {len(df)}")
print(f"L1 latency p50 (median): {p50:.2f} ms")
print(f"L1 latency p95 (back):   {p95:.2f} ms")
print("-------------------------\n")

plt.figure(figsize=(7, 4))
plt.hist(df["L1_ms"], bins=30, color='skyblue', edgecolor='black')
plt.axvline(p50, color='orange', linestyle='dashed', linewidth=2, label=f'p50: {p50:.2f}ms')
plt.axvline(p95, color='red', linestyle='dashed', linewidth=2, label=f'p95: {p95:.2f}ms')
plt.title("L1 latency distribution (Device -> Subscriber)")
plt.xlabel("latency (ms)")
plt.ylabel("message number")
plt.legend()
plt.tight_layout()
plt.savefig("grafic_midterm.png")
print("[*] graph saved!")
