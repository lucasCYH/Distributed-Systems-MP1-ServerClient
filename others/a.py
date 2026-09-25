import numpy as np
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

# ---- 1. 讀 metrics log,依 pattern 分組,µs -> ms ----
# log 每行格式: time,client,-1,full,DURATION_us,cmd=metrics|grep '<PATTERN>'
LOGFILE = "profile.csv"   # 換成你的檔名

# pattern -> (顯示名稱, 頻率標籤)  順序 = 畫圖順序
CATS = {
    "FATAL_CORE_DUMP_CORRUPT_BUFFER_9999": "Rare",
    "DATABASE_TRANSACTION_TIMEOUT_WARN":   "Infrequent",
    "HTTP_REQUEST_GET_INDEX_SUCCESS_200":  "Frequent",
}

groups = {label: [] for label in CATS.values()}

for line in open(LOGFILE):
    line = line.strip()
    if not line or "full" not in line:
        continue
    parts = line.split(",")
    try:
        duration_us = float(parts[4])          # 第5欄 = 延遲(µs)
    except (IndexError, ValueError):
        continue
    for pat, label in CATS.items():
        if pat in line:
            groups[label].append(duration_us / 1000.0)   # µs -> ms
            break

# ---- 2. 算 mean / SD ----
names = list(groups.keys())
means, sds = [], []
print(f"{'Pattern':<28}{'N':>4}{'Mean(ms)':>12}{'SD(ms)':>10}")
for name in names:
    v = np.array(groups[name])
    m, s = v.mean(), v.std(ddof=1)   # ddof=1 = 樣本標準差
    means.append(m); sds.append(s)
    print(f"{name.splitlines()[0]:<28}{len(v):>4}{m:>12.3f}{s:>10.3f}")

# ---- 3. 畫長條圖 + 誤差線 (mean ± SD) ----
plt.rcParams.update({"font.size": 12, "font.family": "DejaVu Sans"})
fig, ax = plt.subplots(figsize=(8, 5.5))
xs = np.arange(len(names))
colors = ["#4C78A8", "#F58518", "#54A24B"]

ax.bar(xs, means, yerr=sds, capsize=8, color=colors, width=0.6,
       edgecolor="white", linewidth=1.2,
       error_kw=dict(ecolor="#333", lw=1.6, capthick=1.6))

for x, m, s in zip(xs, means, sds):
    ax.text(x, m + s + 4, f"{m:.1f}±{s:.1f}",
            ha="center", va="bottom", fontsize=11, fontweight="bold")

ax.set_xticks(xs); ax.set_xticklabels(names)
ax.set_ylabel("Query latency (ms)")
ax.set_title("Distributed grep latency by pattern frequency\n(mean ± SD)",
             fontweight="bold")
ax.spines[["top", "right"]].set_visible(False)
ax.grid(axis="y", alpha=0.3)
ax.set_ylim(0, max(m + s for m, s in zip(means, sds)) * 1.18)

plt.tight_layout()
plt.savefig("latency_plot.png", dpi=160)
print("saved latency_plot.png")