# -*- coding: utf-8 -*-
"""Z10 iki grafik: T1 ve T2 sorularını A'nın Delta tablolarından (iot_t1, iot_t2) çizer.

Çalıştırma (önce `spark-submit is/iot_t1_t2.py` ile tablolar üretilmiş olmalı):
  docker compose exec -T araclar python is/c_grafik_uret.py

Çıktılar:
  kanit/c_t1_grafik.png        T1: bölge × saat ortalama sıcaklık / nem / titreşim (14 günün ölçüm ağırlıklı ortalaması)
  kanit/c_t2_grafik.png        T2: model × kurulum yılı anomali oranı ve veri kaybı oranı
  kanit/c_t1_t2_grafik_veri.txt grafiklerdeki sayıların metin dökümü (rapordaki cümleler buradan)

8 Ara (B): ilk sürüm Delta tablosu yoksa temiz Parquet'in sabit eşikli bayrağına düşüyordu; T2 grafiği bu yüzden
K-09a tanımlı iot_t2 ile uyuşmuyordu. Artık yalnız Delta tabloları okunur, yoksa hata verir.
"""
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
METIN = "#1f2937"
IKINCIL = "#6b7280"
IZGARA = "#e5e7eb"
# Doğrulanmış kategorik sıra (dataviz referans paleti, 7 dilim; validate_palette.js light: PASS)
RENKLER = ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17", "#6a4ce2"]

istemci = s3()
for tablo in ("iot_t1", "iot_t2"):
    if not istemci.list_objects_v2(Bucket="tablolar", Prefix=f"{tablo}/_delta_log/").get("Contents"):
        sys.exit(f"s3://tablolar/{tablo} yok: önce `spark-submit is/iot_t1_t2.py` çalıştırın")

con = duckdb.connect()
con.execute("LOAD delta; LOAD httpfs;")
con.execute(
    f"CREATE OR REPLACE SECRET s3_yerel (TYPE S3, KEY_ID '{S3_ANAHTAR}', SECRET '{S3_GIZLI}', "
    f"REGION 'us-east-1', ENDPOINT '{S3_ADRES.split('//')[1]}', URL_STYLE 'path', USE_SSL false);"
)

t1_satir = con.execute("SELECT count(*) FROM delta_scan('s3://tablolar/iot_t1')").fetchone()[0]
t1 = con.execute("""
    SELECT bolge, saat,
           sum(ort_sicaklik * olcum_sayisi) / sum(olcum_sayisi) AS sicaklik,
           sum(ort_nem * olcum_sayisi) / sum(olcum_sayisi)      AS nem,
           sum(ort_titresim * olcum_sayisi) / sum(olcum_sayisi) AS titresim,
           sum(olcum_sayisi) AS olcum
    FROM delta_scan('s3://tablolar/iot_t1')
    GROUP BY 1, 2 ORDER BY 1, 2
""").fetchdf()
t2 = con.execute("SELECT * FROM delta_scan('s3://tablolar/iot_t2') ORDER BY model, kurulum_yili").fetchdf()

# Bölge sırası: öğlen sıcaklığına göre (lejant çizgilerle aynı sırada okunur); renk bölgeye sabit
oglen = t1[t1.saat == 12].sort_values("sicaklik", ascending=False)
bolgeler = list(oglen.bolge)
renk = {b: RENKLER[i] for i, b in enumerate(sorted(t1.bolge.unique()))}


def eksen_sade(ax):
    for k in ("top", "right"):
        ax.spines[k].set_visible(False)
    for k in ("left", "bottom"):
        ax.spines[k].set_color("#9ca3af")
    ax.tick_params(colors=METIN, labelsize=11)
    ax.grid(True, axis="y", color=IZGARA, linewidth=0.8)
    ax.set_axisbelow(True)


# ---------------- T1 ----------------
fig, eksenler = plt.subplots(1, 3, figsize=(11, 4.6), dpi=170, gridspec_kw={"width_ratios": [1.35, 1, 1]})
olcutler = [("sicaklik", "Sıcaklık (°C)"), ("nem", "Nem (%)"), ("titresim", "Titreşim (kit birimsiz)")]
for ax, (kol, baslik) in zip(eksenler, olcutler):
    for b in bolgeler:
        g = t1[t1.bolge == b].sort_values("saat")
        ax.plot(g.saat, g[kol], color=renk[b], linewidth=2, label=b)
    ax.set_title(baslik, fontsize=13, color=METIN, loc="left", fontweight="bold")
    ax.set_xticks(range(0, 24, 6))
    ax.set_xlim(0, 23)
    ax.set_xlabel("Saat (UTC)", fontsize=11.5, color=IKINCIL)
    if kol in ("nem", "titresim"):
        ax.set_ylim(0, t1[kol].max() * 1.15)  # sıfırdan: düz eğri gerçekten düz görünsün
    eksen_sade(ax)
# Sıcaklık panelinde doğrudan etiket (sağ uç); üst üste binmeyi önlemek için en az 1,6 °C aralık
ax = eksenler[0]
son = t1[t1.saat == 23].set_index("bolge").sicaklik.sort_values()
konum, onceki = {}, -1e9
for b, v in son.items():
    y = max(v, onceki + 2.1)
    konum[b], onceki = y, y
for b, y in konum.items():
    ax.text(23.4, y, b, color=METIN, fontsize=11, va="center")
ax.set_xlim(0, 23)
ax.margins(x=0)
fig.subplots_adjust(wspace=0.75)
eksenler[1].legend(loc="upper center", bbox_to_anchor=(0.55, -0.2), ncol=4, fontsize=11.5, frameon=False)
fig.suptitle("T1 — Gün içinde bölgelere göre değişim (14 gün, saatlik ortalama)",
             fontsize=14, color=METIN, fontweight="bold", x=0.01, ha="left")
plt.savefig("/kit/kanit/c_t1_grafik.png", bbox_inches="tight")
plt.close()

# ---------------- T2 ----------------
modeller = sorted(t2.model.unique())
yillar = sorted(t2.kurulum_yili.unique())


def isi_haritasi(ax, kol, cmap, baslik, birim_bicim):
    m = t2.pivot(index="model", columns="kurulum_yili", values=kol).reindex(index=modeller, columns=yillar)
    deger = m.values.astype(float)
    renk_haritasi = plt.get_cmap(cmap).copy()
    renk_haritasi.set_bad("#f3f4f6")
    ust = np.nanmax(deger)
    im = ax.imshow(np.ma.masked_invalid(deger), cmap=renk_haritasi, vmin=0, vmax=ust, aspect="auto")
    for i in range(len(modeller)):
        for j in range(len(yillar)):
            v = deger[i, j]
            if np.isnan(v):
                ax.text(j, i, "—", ha="center", va="center", fontsize=11.5, color=IKINCIL)
            else:
                ax.text(j, i, birim_bicim(v), ha="center", va="center", fontsize=11.5,
                        color="white" if v > 0.55 * ust else METIN)
    ax.set_xticks(range(len(yillar)))
    ax.set_xticklabels([str(y)[2:] for y in yillar], fontsize=11.5)
    ax.set_yticks(range(len(modeller)))
    ax.set_yticklabels(modeller, fontsize=11.5)
    ax.set_xlabel("Kurulum yılı (20..)", fontsize=11.5, color=IKINCIL)
    ax.set_title(baslik, fontsize=13, color=METIN, loc="left", fontweight="bold")
    for k in ax.spines.values():
        k.set_visible(False)
    ax.set_xticks(np.arange(-0.5, len(yillar)), minor=True)
    ax.set_yticks(np.arange(-0.5, len(modeller)), minor=True)
    ax.grid(which="minor", color="white", linewidth=2)
    ax.tick_params(which="minor", length=0)
    ax.tick_params(colors=METIN)
    cb = plt.colorbar(im, ax=ax, fraction=0.04, pad=0.02)
    cb.outline.set_visible(False)
    cb.ax.tick_params(labelsize=10.5, colors=METIN)


fig, (a1, a2) = plt.subplots(1, 2, figsize=(11, 4.4), dpi=170)
isi_haritasi(a1, "anomali_orani", "Blues", "Anomali oranı (%), K-09a",
             lambda v: f"{v:.2f}".replace(".", ","))
isi_haritasi(a2, "veri_kaybi_orani", "Oranges", "Veri kaybı oranı (%)",
             lambda v: f"{v:.1f}".replace(".", ","))
fig.suptitle("T2 — Model × kurulum yılına göre anomali ve veri kaybı  (— : o yıl o modelden sensör yok)",
             fontsize=14, color=METIN, fontweight="bold", x=0.01, ha="left")
plt.tight_layout()
plt.savefig("/kit/kanit/c_t2_grafik.png", bbox_inches="tight")
plt.close()

# ---------------- metin dökümü ----------------
s = []
s.append("=== Z10 iki grafiğin verisi (is/c_grafik_uret.py; kaynak A'nın Delta tabloları) ===")
s.append(f"iot_t1 satır: {t1_satir} (tarih × saat × bölge) · iot_t2 satır: {len(t2)} (model × kurulum_yili)")
s.append("")
s.append("T1 — 14 günün ölçüm ağırlıklı saatlik ortalaması (°C):")
for b in bolgeler:
    g = t1[t1.bolge == b].set_index("saat")
    s.append(f"  {b:<12} en düşük {g.sicaklik.min():6.2f} (saat {int(g.sicaklik.idxmin()):02d}) · "
             f"en yüksek {g.sicaklik.max():6.2f} (saat {int(g.sicaklik.idxmax()):02d}) · "
             f"gün içi fark {g.sicaklik.max() - g.sicaklik.min():5.2f} · nem ort {g.nem.mean():5.1f} · "
             f"titreşim ort {g.titresim.mean():.3f}")
s.append("")
s.append("T2 — model × kurulum yılı (anomali_orani %, veri_kaybi_orani %, sensör sayısı):")
for _, r in t2.iterrows():
    s.append(f"  {r.model:<7} {int(r.kurulum_yili)}  anomali {r.anomali_orani:6.3f}  kayıp {r.veri_kaybi_orani:7.3f}  "
             f"sensör {int(r.sensor_sayisi)}")
mod = t2.groupby("model")[["anomali_sayisi", "gerceklesen_olcum"]].sum().pipe(lambda d: d.anomali_sayisi / d.gerceklesen_olcum * 100)
s.append("")
s.append("Model geneli anomali oranı (Σ anomali / Σ ölçüm, %): " +
         " · ".join(f"{m} {v:.3f}" for m, v in mod.sort_values(ascending=False).items()))
diger = t2[t2.model != "TX-200"]
s.append(f"TX-200 dışı grupların anomali oranı aralığı: {diger.anomali_orani.min():.3f} – {diger.anomali_orani.max():.3f}")
cikti = "\n".join(s)
print(cikti)
with open("/kit/kanit/c_t1_t2_grafik_veri.txt", "w", encoding="utf-8") as f:
    f.write(cikti + "\n")
