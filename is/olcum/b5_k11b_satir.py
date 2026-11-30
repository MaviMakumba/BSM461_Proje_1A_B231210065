# -*- coding: utf-8 -*-
"""B5 / K-11b — akis_iot_a1 satırı (10 dk rapor penceresi × sensör) hangi sayıları taşısın?

Çalıştırma (enjeksiyon deneyi bitince, konu silinmeden):
  docker compose exec spark spark-submit is/olcum/b5_k11b_satir.py <etiket>      # ör. k11b
Aynı Kafka verisinde iki tanım karşılaştırılır:
  (a) en kötü dakika : esik_asildi = o 10 dk'da en az bir 1 dk kayan pencere (10 s adım) A1 kuralını geçti (>%1 VE ≥15);
                       (alarm varsa en kötü dakika alarmlı pencereler arasından seçilir)
                       deger = 10 dk içindeki en yüksek 1 dk oranı; sayılar o pencerenin sayıları.
  (b) 10 dk toplamı  : esik_asildi aynı (alarm aynı kuraldan); deger = 10 dk'daki bütün ölçümlerin sıçrama oranı.
Pencereler A1 ile aynı: olay zamanına göre, her olay 6 kayan pencereye girer; rapor penceresi = pencere bitişinin 10 dk'sı
(a1_anomali.py rapor_penceresi). Burada pencerelerin SON hâli kullanılır (canlıda değerler yığın yığın büyüyerek gelir).
Tekrar ayıklama yok (A1 ile aynı; K-12 henüz yok) — iki tanımı aynı biçimde etkiler.
Ölçülenler: alarm satırlarında deger dağılımı; "tutarsız satır" = alarm var ama satırdaki oran/sayı eşiğin altında
(panoda okuyan biri "%0,6 ise neden alarm?" der); sağlam satırlarda deger dağılımı; ayrım = alarm en küçük ÷ sağlam en büyük.
"""
import sys

from pyspark.sql import SparkSession, functions as F

et = sys.argv[1]
spark = (SparkSession.builder.appName("k11b").config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "64").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
SEMA = "olay_zamani STRING, sensor_id STRING, bolge STRING, sicaklik DOUBLE, nem DOUBLE, titresim DOUBLE"
k = (spark.read.format("kafka").option("kafka.bootstrap.servers", "kafka:29092").option("subscribe", "sensorler")
     .option("startingOffsets", "earliest").load()
     .select(F.from_json(F.col("value").cast("string"), SEMA).alias("o"))
     .select("o.sensor_id", "o.sicaklik", "o.nem", "o.titresim", F.to_timestamp("o.olay_zamani").cast("double").alias("z"))
     .where(F.col("sensor_id").isNotNull() & F.col("z").isNotNull()))
sensor = spark.read.option("header", True).csv("s3a://ham/boyut/iot/sensorler.csv").select("sensor_id", "bolge")
esik = (spark.read.format("delta").load("s3a://tablolar/iot_esik").groupBy("bolge", "saat")
        .pivot("olcu", ["sicaklik", "nem", "titresim"]).agg(F.first("medyan").alias("m"), F.first("dss").alias("d")))


def asti(o):
    return F.coalesce(F.abs(F.col(o) - F.col(f"{o}_m")) > 5 * F.col(f"{o}_d"), F.lit(False))


k = (k.join(F.broadcast(sensor), "sensor_id").withColumn("saat", F.hour(F.col("z").cast("timestamp")))
     .join(F.broadcast(esik), ["bolge", "saat"])
     .where(F.col("sicaklik").isNotNull() | F.col("nem").isNotNull() | F.col("titresim").isNotNull())
     .select("sensor_id", "z", (asti("sicaklik") | asti("nem") | asti("titresim")).cast("int").alias("an"))
     .cache())
print(f"mesaj: {k.count():,}")

# 1 dk kayan pencere, 10 s adım: olayın girdiği 6 pencere başlangıcı
kayan = (k.withColumn("i", F.explode(F.sequence(F.lit(0), F.lit(5))))
         .withColumn("bas", F.floor(F.col("z") / 10) * 10 - F.col("i") * 10)
         .groupBy("sensor_id", "bas").agg(F.count("*").alias("n"), F.sum("an").alias("a"))
         .withColumn("oran", 100 * F.col("a") / F.col("n"))
         .withColumn("alarm", (F.col("oran") > 1.0) & (F.col("a") >= 15))
         .withColumn("rapor", F.floor((F.col("bas") + 60 - 1) / 600) * 600))
w_en = F.struct(F.col("alarm"), F.col("oran"), F.col("a"), F.col("n"))   # alarmlı pencereler önce, sonra en yüksek oran
a_tanim = (kayan.groupBy("rapor", "sensor_id")
           .agg(F.max(F.col("alarm").cast("int")).cast("boolean").alias("esik_asildi"), F.max(w_en).alias("en"))
           .select("rapor", "sensor_id", "esik_asildi", F.col("en.oran").alias("deger_a"),
                   F.col("en.a").alias("anomali_a"), F.col("en.n").alias("olcum_a")))
b_tanim = (k.withColumn("rapor", F.floor(F.col("z") / 600) * 600).groupBy("rapor", "sensor_id")
           .agg(F.count("*").alias("olcum_b"), F.sum("an").alias("anomali_b"))
           .withColumn("deger_b", 100 * F.col("anomali_b") / F.col("olcum_b")))
t = a_tanim.join(b_tanim, ["rapor", "sensor_id"], "full").fillna({"esik_asildi": False}).cache()
# Kenar: koşunun başı/sonu yarım pencere. Verisi medyan pencerenin yarısından az olan rapor pencereleri dışarıda;
# kalanların doluluğu (pencere ölçüm sayısı ÷ medyan) alarm tablosunda gösterilir (yarım pencerede (b) oranı şişer).
dolu = t.groupBy("rapor").agg(F.sum("olcum_b").alias("top"))
med = dolu.agg(F.percentile_approx("top", 0.5)).first()[0]
dolu = dolu.withColumn("doluluk", F.round(F.col("top") / F.lit(med), 2)).where(F.col("doluluk") >= 0.5)
t = t.join(dolu.select("rapor", "doluluk"), "rapor")
t.createOrReplaceTempView("t")

out = [f"# K-11b · etiket {et} · aynı Kafka verisi · rapor penceresi 10 dk × sensör "
       f"(verisi medyan pencerenin yarısından az olan uç pencereler hariç)", ""]


def yaz(baslik, sql):
    r = spark.sql(sql)
    out.append(f"## {baslik}")
    out.append(" | ".join(r.columns))
    for x in r.collect():
        out.append(" | ".join("" if v is None else (f"{v:.3f}" if isinstance(v, float) else str(v)) for v in x))
    out.append("")


yaz("Rapor pencereleri", "SELECT from_unixtime(rapor, 'HH:mm') rapor, doluluk, count(*) satir, "
    "sum(CAST(esik_asildi AS INT)) alarmli_satir FROM t GROUP BY rapor, doluluk ORDER BY rapor")
yaz("Alarm satırları: iki tanımda deger (%) ve sayılar", """
SELECT from_unixtime(rapor, 'HH:mm') rapor, doluluk, sensor_id, round(deger_a,2) deger_a_enkotu_dk, anomali_a, olcum_a,
       round(deger_b,2) deger_b_10dk, anomali_b, olcum_b
FROM t WHERE esik_asildi ORDER BY rapor, sensor_id""")
yaz("Tutarsız satır: alarm VAR ama satırdaki sayı A1 kuralını (oran > %1 VE ≥ 15 sıçrama) geçmiyor", """
SELECT count(*) alarmli,
       sum(CAST(NOT (deger_a > 1 AND anomali_a >= 15) AS INT)) tutarsiz_a,
       sum(CAST(NOT (deger_b > 1 AND anomali_b >= 15) AS INT)) tutarsiz_b FROM t WHERE esik_asildi""")
yaz("Sağlam satırlar (alarm yok): deger (%) dağılımı", """
SELECT count(*) satir,
       round(percentile(deger_a, 0.5),3) a_medyan, round(percentile(deger_a, 0.99),3) a_p99, round(max(deger_a),3) a_en_cok,
       round(percentile(deger_b, 0.5),3) b_medyan, round(percentile(deger_b, 0.99),3) b_p99, round(max(deger_b),3) b_en_cok
FROM t WHERE NOT esik_asildi""")
yaz("Ters tutarsızlık: alarm YOK ama satırdaki oran %1'in üstünde (okuyan 'oran eşiği geçmiş, neden alarm yok?' der; "
    "kural oran > %1 VE ≥ 15 sıçrama)", """
SELECT count(*) saglam_satir,
       sum(CAST(deger_a > 1 AS INT)) oran_1_ustu_a, max(anomali_a) FILTER (WHERE deger_a > 1) bu_satirlarda_en_cok_sicrama_a,
       sum(CAST(deger_b > 1 AS INT)) oran_1_ustu_b
FROM t WHERE NOT esik_asildi""")
yaz("Ayrım: alarm satırının EN KÜÇÜK değeri ÷ sağlam satırın EN BÜYÜK değeri (büyük = panoda kolay ayrılır)", """
SELECT round(min(deger_a) FILTER (WHERE esik_asildi),2) alarm_en_kucuk_a, round(max(deger_a) FILTER (WHERE NOT esik_asildi),2) saglam_en_buyuk_a,
       round(min(deger_a) FILTER (WHERE esik_asildi) / max(deger_a) FILTER (WHERE NOT esik_asildi),1) ayrim_a,
       round(min(deger_b) FILTER (WHERE esik_asildi),2) alarm_en_kucuk_b, round(max(deger_b) FILTER (WHERE NOT esik_asildi),2) saglam_en_buyuk_b,
       round(min(deger_b) FILTER (WHERE esik_asildi) / max(deger_b) FILTER (WHERE NOT esik_asildi),1) ayrim_b FROM t""")
metin = "\n".join(out)
print(metin)
open(f"/kit/kanit/b5/k11b-sonuc-{et}.txt", "w", encoding="utf-8").write(metin + "\n")
