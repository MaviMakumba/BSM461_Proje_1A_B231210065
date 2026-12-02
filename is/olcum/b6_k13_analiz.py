# -*- coding: utf-8 -*-
"""B6 / K-13 — watermark deneyinin analizi (b6_k13_deneyi.sh çağırır).

Çalıştırma: docker compose exec -T spark spark-submit is/olcum/b6_k13_analiz.py --etiket k13a --watermarklar "60 minutes,30 seconds,..."
Girdiler: kanit/b4/akis-<etiket>-ham.csv (Kafka dökümü: varış ve olay saati) · s3a://tablolar/_k13_<etiket>_<W> (sayım oynatmaları)
          kanit/b6/k13-durum.csv (her yığın: watermark, durum satırı/belleği, watermark yüzünden atılan satır — Spark'ın sayacı)
Çıktı   : kanit/b6/k13-sonuc-<etiket>.txt
Ölçütler:
  gecikme dağılımı : varış − olay saati (Kafka dökümünden) → gerçek geç oranı, P(gecikme > W) = basit modelin beklediği kayıp
  kayıp (tablo)    : 1 − Σ olcum_sayisi(W) / Σ olcum_sayisi(ref = 60 dk)   (A1'in kendi süzgeçleriyle birebir aynı payda)
  kayıp (Spark)    : numRowsDroppedByWatermark — tekrar ayıklama (dedupe) + pencere (stateStoreSave) işleçlerinin toplamı
  bedel            : en büyük durum satırı / belleği, yığın süresi (medyan, p95)
"""
import argparse
import csv
import statistics

from pyspark.sql import SparkSession, functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--etiket", required=True)
ap.add_argument("--watermarklar", required=True)
a = ap.parse_args()
WS = [w.strip() for w in a.watermarklar.split(",")]


def etiketle(w):
    return w.replace(" seconds", "s").replace(" minutes", "dk").replace(" minute", "dk")


def saniye(w):
    n, b = w.split()
    return float(n) * (60 if b.startswith("minute") else 1)


spark = SparkSession.builder.appName("k13-analiz").config("spark.sql.session.timeZone", "UTC").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
satir = []


def yaz(s=""):
    satir.append(s)
    print(s)


# ── 1. gerçek gecikme dağılımı ──
ham = (spark.read.option("header", True).csv(f"/kit/kanit/b4/akis-{a.etiket}-ham.csv")
       .where(F.col("olay_ms").isNotNull() & F.col("sensor_id").isNotNull() & (F.col("sensor_id") != ""))
       .select(((F.col("varis_ms").cast("long") - F.col("olay_ms").cast("long")) / 1000).alias("gec_s")))
top = ham.count()
gec = ham.where("gec_s > 10")
n_gec = gec.count()
q = gec.approxQuantile("gec_s", [0.0, 0.5, 0.99, 1.0], 0.001)
yaz(f"# B6 / K-13 — watermark deneyi · etiket {a.etiket}")
yaz(f"\n## 1. Gerçek gecikme (Kafka dökümü, varış − olay saati) · {top:,} mesaj")
yaz(f"geç (> 10 s): {n_gec:,} = %{100 * n_gec / top:.2f} · geç olanlarda gecikme en az / medyan / p99 / en çok: "
    + " / ".join(f"{x:.1f}" for x in q) + " s")
beklenen = {}
for w in WS:
    k = ham.where(F.col("gec_s") > saniye(w)).count()
    beklenen[w] = k / top
yaz("basit model (gecikmesi > W olan atılır): " + " · ".join(f"W={etiketle(w)} %{100 * beklenen[w]:.3f}" for w in WS))

# ── 2. sayım oynatmaları: tablo toplamı ↔ referans ──
durum = list(csv.DictReader(open("/kit/kanit/b6/k13-durum.csv", encoding="utf-8")))


def ozet(sorgu, w):
    r = [x for x in durum if x["etiket"] == f"{a.etiket}-{sorgu}-{etiketle(w)}"]
    if not r:
        return None
    ms = sorted(int(x["toplam_ms"]) for x in r)
    return dict(yigin=len(r), girdi=sum(int(x["girdi_satir"]) for x in r),
                atilan_tekrar=sum(int(x["atilan_tekrar_ayiklama"]) for x in r), atilan_pencere=sum(int(x["atilan_pencere"]) for x in r),
                durum_max=max(int(x["durum_satir"]) for x in r), bellek_max=max(int(x["durum_bellek_bayt"]) for x in r),
                ms_med=statistics.median(ms), ms_p95=ms[int(0.95 * (len(ms) - 1))])


toplam = {}
for w in WS:
    try:
        t = spark.read.format("delta").load(f"s3a://tablolar/_k13_{a.etiket}_{etiketle(w)}")
        toplam[w] = t.agg(F.sum("olcum_sayisi")).first()[0] or 0
    except Exception as h:  # noqa: BLE001
        toplam[w] = None
        yaz(f"(tablo okunamadı: W={w}: {h})")
ref = toplam[WS[0]]
yaz(f"\n## 2. Tablo sorgusu (sayim, 30 s'lik yığınlar = canlıdaki K-11a kayıt yolu) · referans W={WS[0]}: Σ olcum_sayisi {ref:,}")
yaz("W | Σ olcum_sayisi | kayıp (tablo, ref'e göre) | Spark sayacı: atılan (tekrar ayıklama + pencere) | basit model | "
    "en büyük durum satırı | en büyük durum belleği (MB) | yığın ms medyan / p95")
for w in WS:
    o = ozet("sayim", w)
    if o is None or toplam[w] is None:
        yaz(f"{w} | eksik")
        continue
    kayip = 1 - toplam[w] / ref
    yaz(f"{w} | {toplam[w]:,} | %{100 * kayip:.3f} ({ref - toplam[w]:,}) | {o['atilan_tekrar']:,} + {o['atilan_pencere']:,} | "
        f"%{100 * beklenen[w]:.3f} | {o['durum_max']:,} | {o['bellek_max'] / 2**20:.1f} | {o['ms_med']:.0f} / {o['ms_p95']:.0f}")

# ── 3. alarm oynatmaları (uyarı sorgusu, 2 s'lik yığınlar) ──
yaz("\n## 3. Uyarı sorgusu (alarm, 2 s'lik yığınlar; tabloya yazmaz) — kayıp yalnız Spark sayacıyla")
yaz("W | yığın | girdi | atılan (tekrar ayıklama + pencere) | atılan / girdi | basit model | en büyük durum satırı | bellek (MB) | yığın ms medyan / p95")
for w in WS[1:]:
    o = ozet("alarm", w)
    if o is None:
        yaz(f"{w} | eksik")
        continue
    at = o["atilan_tekrar"] + o["atilan_pencere"]
    yaz(f"{w} | {o['yigin']} | {o['girdi']:,} | {o['atilan_tekrar']:,} + {o['atilan_pencere']:,} | %{100 * at / o['girdi']:.3f} | "
        f"%{100 * beklenen[w]:.3f} | {o['durum_max']:,} | {o['bellek_max'] / 2**20:.1f} | {o['ms_med']:.0f} / {o['ms_p95']:.0f}")

open(f"/kit/kanit/b6/k13-sonuc-{a.etiket}.txt", "w", encoding="utf-8").write("\n".join(satir) + "\n")
