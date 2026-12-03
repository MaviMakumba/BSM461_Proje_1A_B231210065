# -*- coding: utf-8 -*-
"""B7 / K-14 analizi — öldürülüp yeniden başlatılan koşunun tablosu ↔ kesintisiz kontrol koşusunun tablosu (aynı kayıt, aynı yığınlar).

Çalıştırma (b7_k14_deneyi.sh çağırır):
  docker compose exec spark spark-submit is/olcum/b7_k14_analiz.py --etiket <et> --kosular merge-kontrol,merge-oldur,...
Ölçütler:
  kaynak    : Kafka'daki kayıt, A1 ile AYNI süzgeçlerden (sensör + eşik birleşmesi, üç ölçüsü boş mesaj atılır, K-12 tekrar ayıklama)
              toplu (batch) okunur → beklenen toplam ölçüm. Kontrol tablosunun sum(olcum_sayisi) bununla eşit olmalı (akış kayıpsız mı).
  kayıp     : kontrolde olup deneyde olmayan satır (guncellendi hariç bütün sütunlar; çoklu küme farkı, exceptAll)
  çift      : deneyde olup kontrolde olmayan satır (append'te aynı yığının ikinci kez eklenmesi burada görünür)
  sürüm     : Delta sürüm sayısı; deney − kontrol = yeniden yazılan yığın (MERGE'te tablo değişmeden yeni sürüm)
  uyarı     : konsoldaki ⚠ sayısı ↔ tekil (10 dk rapor penceresi, sensör) — yeniden başlatmada aynı atak için ikinci ⚠
  ara       : her yeniden başlatmada başlatma → ilk tablo yazması arası (s)
Çıktı: kanit/b7/k14-sonuc-<etiket>.txt
"""
import argparse
import csv
import os
import re
from collections import Counter, defaultdict
from datetime import datetime, timezone

from pyspark.sql import SparkSession, functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--etiket", required=True)
ap.add_argument("--kosular", required=True)
ap.add_argument("--k", type=float, default=5.0)
a = ap.parse_args()
KOSULAR = a.kosular.split(",")

spark = SparkSession.builder.appName("b7-k14-analiz").config("spark.sql.session.timeZone", "UTC").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
cikti = []


def yaz(s=""):
    print(s)
    cikti.append(s)


def tablo_yolu(ad):
    return f"s3a://tablolar/_b7_{a.etiket}_{ad.replace('-', '_')}"


# ── kaynak: Kafka kaydı, A1'in süzgeçleriyle toplu okuma ──────────────────────────────────────────────────────
SEMA = "olay_zamani STRING, sensor_id STRING, bolge STRING, sicaklik DOUBLE, nem DOUBLE, titresim DOUBLE"
sensor = spark.read.option("header", True).csv("s3a://ham/boyut/iot/sensorler.csv").select("sensor_id", "bolge")
esik = spark.read.format("delta").load("s3a://tablolar/iot_esik")
esik_genis = (esik.groupBy("bolge", "saat").pivot("olcu", ["sicaklik", "nem", "titresim"])
              .agg(F.first("medyan").alias("m"), F.first("dss").alias("d")))
ham = (spark.read.format("kafka").option("kafka.bootstrap.servers", "kafka:29092").option("subscribe", "sensorler")
       .option("startingOffsets", "earliest").option("endingOffsets", "latest").load())
mesaj = ham.count()
kaynak = (ham.select(F.from_json(F.col("value").cast("string"), SEMA).alias("o"), F.xxhash64("value").alias("parmak_izi"))
          .select("o.olay_zamani", "o.sensor_id", "o.sicaklik", "o.nem", "o.titresim", "parmak_izi")
          .where(F.col("sensor_id").isNotNull())
          .withColumn("olay_zamani", F.to_timestamp("olay_zamani"))
          .join(F.broadcast(sensor), "sensor_id").withColumn("saat", F.hour("olay_zamani"))
          .join(F.broadcast(esik_genis), ["bolge", "saat"])
          .where(F.col("sicaklik").isNotNull() | F.col("nem").isNotNull() | F.col("titresim").isNotNull())
          .dropDuplicates(["parmak_izi", "olay_zamani"]))
beklenen = kaynak.count()

yaz(f"BSM 461 | Grup B231210065 | Rol B | B7 / K-14 teslim garantisi — kill -9 + yeniden başlatma ({a.etiket})")
yaz("Düzen: aynı Kafka kaydı her koşuda yeniden oynatıldı (yığın 60.000 mesaj, sınırlar sabit); kontrol kesintisiz, '-oldur' 3 × kill -9.")
yaz(f"Kafka kaydı: {mesaj:,} mesaj · A1 süzgeçlerinden ve K-12 tekrar ayıklamasından geçen (beklenen ölçüm): {beklenen:,}")
yaz()

# ── tablolar ──────────────────────────────────────────────────────────────────────────────────────────────────
def oku(ad):
    return spark.read.format("delta").load(tablo_yolu(ad)).drop("guncellendi")


def surum(ad):
    h = spark.sql(f"DESCRIBE HISTORY delta.`{tablo_yolu(ad)}`").select("version", "operation").collect()
    return len(h), Counter(r["operation"] for r in h)


ozet = {}
for ad in KOSULAR:
    df = oku(ad).cache()
    st = df.agg(F.count("*").alias("satir"), F.sum("olcum_sayisi").alias("olcum"), F.sum("anomali_sayisi").alias("anomali"),
                F.sum(F.col("esik_asildi").cast("int")).alias("alarm")).first()
    anahtar = df.select("pencere_bas", "anahtar").distinct().count()
    n, ops = surum(ad)
    ozet[ad] = dict(df=df, satir=st["satir"], olcum=st["olcum"] or 0, anomali=st["anomali"] or 0, alarm=st["alarm"] or 0,
                    anahtar=anahtar, surum=n, ops=ops)

yaz("1. Tablolar (guncellendi sütunu karşılaştırmaya girmez; append tablosunda aynı anahtar için çok satır olur, olağan)")
yaz(f"{'koşu':<17}{'satır':>8}{'anahtar':>9}{'Σ olcum_sayisi':>16}{'Σ anomali':>11}{'alarm satırı':>13}{'sürüm':>7}  işlemler")
for ad, o in ozet.items():
    yaz(f"{ad:<17}{o['satir']:>8,}{o['anahtar']:>9,}{o['olcum']:>16,}{o['anomali']:>11,}{o['alarm']:>13,}{o['surum']:>7}  "
        + ", ".join(f"{k} {v}" for k, v in sorted(o["ops"].items())))
yaz()

yaz("2. Kontrol ↔ kaynak (akış kayıpsız mı): merge kontrolünde her (pencere, sensör) satırı o pencerenin SON sayısını taşır")
for ad in KOSULAR:
    if ad.startswith("merge-") and ad.endswith("kontrol"):
        o = ozet[ad]
        yaz(f"   {ad}: Σ olcum_sayisi {o['olcum']:,} ↔ beklenen {beklenen:,} → fark {o['olcum'] - beklenen:+,}")
yaz()

yaz("3. Öldürülen koşu ↔ kontrol (satır satır; exceptAll = çoklu küme farkı)")
yaz(f"{'deney':<17}{'kontrol':<16}{'kayıp satır':>12}{'çift/fazla satır':>18}{'Σ olcum farkı':>15}{'fazla sürüm':>13}")
for ad in KOSULAR:
    if not ad.endswith("oldur"):
        continue
    sink = ad.split("-")[0]
    kontrol = ("merge" if sink == "merge" else "append") + "-kontrol"
    if kontrol not in ozet:
        yaz(f"{ad:<17}{kontrol:<16} (kontrol koşusu yok)")
        continue
    d, k = ozet[ad]["df"], ozet[kontrol]["df"]
    kayip, fazla = k.exceptAll(d).count(), d.exceptAll(k).count()
    yaz(f"{ad:<17}{kontrol:<16}{kayip:>12,}{fazla:>18,}{ozet[ad]['olcum'] - ozet[kontrol]['olcum']:>+15,}"
        f"{ozet[ad]['surum'] - ozet[kontrol]['surum']:>+13}")
    if fazla:
        ornek = d.exceptAll(k).orderBy("pencere_bas", "anahtar").limit(3).collect()
        for r in ornek:
            yaz(f"      fazla örnek: {r['pencere_bas']} {r['anahtar']} olcum={r['olcum_sayisi']} anomali={r['anomali_sayisi']} "
                f"esik_asildi={r['esik_asildi']} en_kotu_dk_oran={r['en_kotu_dk_oran']}")
yaz()

# ── günlükler: öldürmeler, yeniden başlama arası, uyarılar ─────────────────────────────────────────────────────
yaz("4. Öldürmeler ve yeniden başlama (a1 günlüğünden)")
for ad in KOSULAR:
    yol = f"/kit/kanit/b7/a1-{a.etiket}-{ad}.log"
    if not os.path.exists(yol):
        continue
    satirlar = open(yol, encoding="utf-8", errors="replace").read().splitlines()
    # Not (k14a): betiğin eklediği "☠ ö1/ö2" satırları Windows'ta docker exec'in yazmasıyla ezildi → öldürme, bir önceki koşunun
    # ARDINDAN gelen "↻ başlatma" satırından tanınır (ilk başlatma hariç). Kancanın kendi "☠" satırı (ö3) sağlam kalıyor.
    olay, son_baslat, aralar = [], None, []
    acik_yazma, baslatma_sayisi, kayitli = {}, 0, False
    for s in satirlar:
        if s.startswith("↻ başlatma"):
            baslatma_sayisi += 1
            if baslatma_sayisi > 1 and not kayitli:
                yarim = ", ".join(f"{q}#{y}" for q, y in acik_yazma) or "yok"
                olay.append(f"☠ kill -9 (betikten, {len(olay) + 1}. öldürme) · o an süren tablo yazması: {yarim}")
            acik_yazma, kayitli = {}, False
            son_baslat = float(re.search(r"t=([\d.]+)", s).group(1))
        m = re.match(r"✎ yazma (başladı|bitti) (\S+) yığın (\d+) t=([\d.]+)", s)
        if m:
            tur, sorgu, yigin, t = m.group(1), m.group(2), int(m.group(3)), float(m.group(4))
            if tur == "başladı":
                acik_yazma[(sorgu, yigin)] = t
                if son_baslat is not None:
                    aralar.append(round(t - son_baslat, 1))
                    son_baslat = None
            else:
                acik_yazma.pop((sorgu, yigin), None)
        if s.startswith("☠"):
            yarim = ", ".join(f"{q}#{y}" for q, y in acik_yazma) or "yok"
            olay.append(f"{s.split(' t=')[0]} · o an süren tablo yazması: {yarim}")
            acik_yazma, kayitli = {}, True
    if olay:
        yaz(f"   {ad}:")
        for o in olay:
            yaz(f"      {o}")
        yaz(f"      başlatma → ilk tablo yazması (s): {aralar}")
yaz()

yaz("5. Konsol uyarıları (⚠, hızlı yol): toplam ↔ tekil (10 dk rapor penceresi, sensör)")
def rapor(pencere_bas):               # a1_anomali.py rapor_penceresi ile aynı: (1 dk pencerenin sonu − 1 s) → 10 dk'ya taban
    t = datetime.fromisoformat(pencere_bas).replace(tzinfo=timezone.utc).timestamp() + 60 - 1
    return int(t // 600) * 600


uyari = defaultdict(list)
yol = "/kit/kanit/b7/uyarilar.csv"
if os.path.exists(yol):
    for r in csv.DictReader(open(yol, encoding="utf-8")):
        if r["etiket"].startswith(a.etiket + "-"):
            uyari[r["etiket"][len(a.etiket) + 1:]].append(r)
for ad in KOSULAR:
    rs = uyari.get(ad, [])
    tekil = {(rapor(r["pencere_bas"]), r["anahtar"]) for r in rs}
    yaz(f"   {ad:<17} toplam {len(rs):>3} · tekil {len(tekil):>3} · ikinci kez basılan {len(rs) - len(tekil):>3}")
yaz()

os.makedirs("/kit/kanit/b7", exist_ok=True)
with open(f"/kit/kanit/b7/k14-sonuc-{a.etiket}.txt", "w", encoding="utf-8") as f:
    f.write("\n".join(cikti) + "\n")
