# -*- coding: utf-8 -*-
import subprocess
import sys

try:
    import matplotlib
except ImportError:
    subprocess.check_call([sys.executable, "-m", "pip", "install", "-q", "matplotlib"])
    import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import duckdb

sys.path.insert(0, "/kit/araclar")
from ortak import S3_ADRES, S3_ANAHTAR, S3_GIZLI, s3

plt.rcParams["font.family"] = "DejaVu Sans"

con = duckdb.connect()
con.execute("LOAD delta; LOAD httpfs;")
con.execute(
    f"CREATE OR REPLACE SECRET s3_yerel (TYPE S3, KEY_ID '{S3_ANAHTAR}', SECRET '{S3_GIZLI}', "
    f"REGION 'us-east-1', ENDPOINT '{S3_ADRES.split('//')[1]}', URL_STYLE 'path', USE_SSL false);"
)

istemci = s3()
t1_var = bool(istemci.list_objects_v2(Bucket="tablolar", Prefix="iot_t1/_delta_log/").get("Contents"))
t2_var = bool(istemci.list_objects_v2(Bucket="tablolar", Prefix="iot_t2/_delta_log/").get("Contents"))

if t1_var:
    df_t1 = con.execute("SELECT * FROM delta_scan('s3://tablolar/iot_t1')").fetchdf()
else:
    df_t1 = con.execute("""
        SELECT bolge, EXTRACT(HOUR FROM olay_ts)::INT AS saat,
               AVG(sicaklik) AS ort_sicaklik, AVG(nem) AS ort_nem, AVG(titresim) AS ort_titresim
        FROM read_parquet('s3://islenmis/iot/temiz/*/*.parquet')
        GROUP BY 1, 2 ORDER BY 1, 2
    """).fetchdf()

if t2_var:
    df_t2 = con.execute("SELECT * FROM delta_scan('s3://tablolar/iot_t2')").fetchdf()
else:
    df_t2 = con.execute("""
        SELECT model, kurulum_yili,
               COUNT(*) AS toplam_kayit,
               SUM(CASE WHEN anomali_bayragi THEN 1 ELSE 0 END) * 100.0 / COUNT(*) AS anomali_orani
        FROM read_parquet('s3://islenmis/iot/temiz/*/*.parquet')
        GROUP BY 1, 2 ORDER BY 1, 2
    """).fetchdf()

# --- T1 GRAFİĞİ ---
saat_kol = [c for c in df_t1.columns if "saat" in c][0]
sic_kol = [c for c in df_t1.columns if "sicaklik" in c and ("ort" in c or "avg" in c)][0]

fig, ax = plt.subplots(figsize=(9.5, 4.6), dpi=160)
for bolge, grp in df_t1.groupby("bolge"):
    grp_s = grp.sort_values(saat_kol)
    ax.plot(grp_s[saat_kol], grp_s[sic_kol], marker="o", markersize=3.5, linewidth=1.8, label=bolge)

ax.set_title("T1 — Gün İçinde Bölgelere Göre Ortalama Sıcaklık Değişimi (°C)", fontsize=11.5, fontweight="bold", pad=10)
ax.set_xlabel("Saat (00–23 UTC)", fontsize=10)
ax.set_ylabel("Ortalama Sıcaklık (°C)", fontsize=10)
ax.set_xticks(range(0, 24, 2))
ax.set_ylim(5, 36.5)
ax.grid(True, linestyle="--", alpha=0.4)
ax.legend(ncol=4, fontsize=8.5, loc="upper center", frameon=True)
plt.tight_layout()
plt.savefig("/kit/kanit/c_t1_grafik.png")
plt.close()

# --- T2 GRAFİĞİ (2 Panelli: Model Özeti + Model x Kurulum Yılı Isı Haritası) ---
oran_kol = [c for c in df_t2.columns if "anomali" in c and ("oran" in c or "yuzde" in c or "pct" in c)]
if not oran_kol:
    oran_kol = [c for c in df_t2.columns if "anomali" in c]
oran_kol = oran_kol[0]

fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11, 4.4), dpi=160, gridspec_kw={"width_ratios": [1, 1.45]})

# Sol panel: Model bazında ortalama anomali oranı
model_ozet = df_t2.groupby("model", as_index=False)[oran_kol].mean().sort_values(oran_kol, ascending=True)
renkler = ["#dc2626" if m == "TX-200" else "#0284c7" for m in model_ozet["model"]]
bars = ax1.barh(model_ozet["model"], model_ozet[oran_kol], color=renkler, height=0.55)
ax1.set_title("Sensör Modeline Göre Ort. Anomali (%)", fontsize=10.5, fontweight="bold")
ax1.set_xlabel("Ortalama Anomali Oranı (%)", fontsize=9.5)
ax1.set_xlim(0, max(model_ozet[oran_kol]) * 1.28)
ax1.grid(True, axis="x", linestyle="--", alpha=0.4)
for b in bars:
    w = b.get_width()
    ax1.text(w + 0.015, b.get_y() + b.get_height() / 2, f"%{w:.2f}", va="center", ha="left", fontsize=8.5, fontweight="bold")

# Sağ panel: Model x Kurulum Yılı ısı haritası
pivot = df_t2.pivot(index="model", columns="kurulum_yili", values=oran_kol).reindex(model_ozet["model"][::-1])
im = ax2.imshow(pivot.values, cmap="YlOrRd", aspect="auto", vmin=0.0, vmax=max(1.5, np.nanmax(pivot.values)))
ax2.set_title("Model × Kurulum Yılı Anomali Oranı (%)", fontsize=10.5, fontweight="bold")
ax2.set_xticks(range(len(pivot.columns)))
ax2.set_xticklabels([str(y) for y in pivot.columns], fontsize=8.5)
ax2.set_yticks(range(len(pivot.index)))
ax2.set_yticklabels(pivot.index, fontsize=8.5)
ax2.set_xlabel("Kurulum Yılı", fontsize=9.5)

for i in range(len(pivot.index)):
    for j in range(len(pivot.columns)):
        val = pivot.values[i, j]
        if not np.isnan(val):
            renk_yazi = "white" if val > 0.85 else "#1e293b"
            ax2.text(j, i, f"{val:.2f}", ha="center", va="center", color=renk_yazi, fontsize=7.5, fontweight="bold")

cbar = fig.colorbar(im, ax=ax2, fraction=0.046, pad=0.04)
cbar.set_label("Anomali (%)", fontsize=8.5)

fig.suptitle("T2 — Sensör Modeli ve Kurulum Yılına Göre Anomali Dağılımı", fontsize=12, fontweight="bold", y=1.01)
plt.tight_layout()
plt.savefig("/kit/kanit/c_t2_grafik.png", bbox_inches="tight")
plt.close()
print("UTF-8 ve çakışmasız T1/T2 grafikleri başarıyla üretildi.")
