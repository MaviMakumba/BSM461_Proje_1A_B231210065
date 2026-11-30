# -*- coding: utf-8 -*-
"""B5 / K-12 — Tekrar ayıklama: hangi anahtar, ne kadar süre hatırlamak yeter, ayıklamazsak sonuç ne kadar değişir?

Çalıştırma (bir koşudan sonra, konu silinmeden): docker compose exec spark spark-submit is/olcum/b5_k12_tekrar.py <etiket>
Ölçülenler (Kafka'daki bütün mesajlar, toplu okuma):
  1. Anahtar seçenekleri: (i) ham mesaj (value baytları = bütün alanlar) · (ii) ayrıştırılmış bütün alanlar · (iii) (sensor_id, olay_zamani)
     → her biriyle kaç mesaj "tekrar" sayılıp atılır; (iii)'ün (i)'den fazla attığı = yanlışlıkla atılan GERÇEK ölçüm.
  2. Birebir tekrar çiftleri Kafka'ya ne kadar arayla girdi (CreateTime farkı, ofset farkı) → ayıklama durumunun ne kadar süre tutulması gerekir.
  3. Ayıklamanın A1'e etkisi: tekrarların kaçı sıçrama (anomali) → anomali sayısı ve oranı ne kadar şişiyor.
"""
import sys

from pyspark.sql import SparkSession, Window, functions as F

et = sys.argv[1]
spark = (SparkSession.builder.appName("k12").config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "64").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
SEMA = "olay_zamani STRING, sensor_id STRING, bolge STRING, sicaklik DOUBLE, nem DOUBLE, titresim DOUBLE"
k = (spark.read.format("kafka").option("kafka.bootstrap.servers", "kafka:29092").option("subscribe", "sensorler")
     .option("startingOffsets", "earliest").load()
     .select(F.col("value").cast("string").alias("ham"), "partition", "offset", F.col("timestamp").cast("double").alias("kz"))
     .withColumn("o", F.from_json("ham", SEMA)).select("*", "o.*").drop("o").cache())
n = k.count()
alanlar = ["olay_zamani", "sensor_id", "bolge", "sicaklik", "nem", "titresim"]
d_ham = k.select("ham").distinct().count()
d_alan = k.select(*alanlar).distinct().count()
d_sz = k.where(F.col("sensor_id").isNotNull()).select("sensor_id", "olay_zamani").distinct().count()
n_sid = k.where(F.col("sensor_id").isNotNull()).count()
d_ham_sid = k.where(F.col("sensor_id").isNotNull()).select("ham").distinct().count()

out = [f"# K-12 tekrar ayıklama · etiket {et} · Kafka'daki bütün mesajlar", "",
       "## 1. Anahtar seçenekleri — kaç mesaj atılır",
       "anahtar | kalan | atılan | atılan %",
       f"(i) ham mesaj (value) | {d_ham:,} | {n - d_ham:,} | {100 * (n - d_ham) / n:.3f}",
       f"(ii) ayrıştırılmış bütün alanlar | {d_alan:,} | {n - d_alan:,} | {100 * (n - d_alan) / n:.3f}",
       f"(iii) (sensor_id, olay_zamani) [sensor_id'li {n_sid:,} mesaj] | {d_sz:,} | {n_sid - d_sz:,} | {100 * (n_sid - d_sz) / n_sid:.3f}",
       f"→ (iii)'ün fazladan attığı GERÇEK ölçüm (sensor_id'li mesajlarda): {d_ham_sid - d_sz:,}", ""]

# 2. Birebir tekrar çiftleri: aynı value'nun ilk ve sonraki kopyaları arasındaki fark
w = Window.partitionBy("ham").orderBy("kz", "partition", "offset")
kop = (k.withColumn("sira", F.row_number().over(w)).withColumn("ilk_kz", F.first("kz").over(w))
       .withColumn("ilk_p", F.first("partition").over(w)).withColumn("ilk_o", F.first("offset").over(w))
       .where(F.col("sira") > 1)
       .select((F.col("kz") - F.col("ilk_kz")).alias("fark_s"), (F.col("partition") == F.col("ilk_p")).alias("ayni_bolum"),
               (F.col("offset") - F.col("ilk_o")).alias("ofset_fark"), "sira")).cache()
st = kop.agg(F.count("*").alias("kopya"), F.max("sira").alias("en_cok_kopya"),
             F.max("fark_s").alias("en_buyuk_fark_s"), F.expr("percentile(fark_s, 0.99)").alias("p99_fark_s"),
             F.sum(F.col("ayni_bolum").cast("int")).alias("ayni_bolum"), F.max("ofset_fark").alias("en_buyuk_ofset_fark")).first()
out += ["## 2. Birebir tekrarlar ne kadar arayla geldi (Kafka CreateTime)",
        f"kopya {st['kopya']:,} · bir mesajın en çok kopya sayısı {st['en_cok_kopya']} · aynı bölümde {st['ayni_bolum']:,}/{st['kopya']:,} · "
        f"en büyük ofset farkı {st['en_buyuk_ofset_fark']} · CreateTime farkı: p99 {st['p99_fark_s']:.3f} s, en çok {st['en_buyuk_fark_s']:.3f} s", ""]

# 3. A1'e etkisi: tekrarlar sıçrama mı?
sensor = spark.read.option("header", True).csv("s3a://ham/boyut/iot/sensorler.csv").select("sensor_id", F.col("bolge").alias("b"))
esik = (spark.read.format("delta").load("s3a://tablolar/iot_esik").groupBy("bolge", "saat")
        .pivot("olcu", ["sicaklik", "nem", "titresim"]).agg(F.first("medyan").alias("m"), F.first("dss").alias("d")))


def asti(o):
    return F.coalesce(F.abs(F.col(o) - F.col(f"{o}_m")) > 5 * F.col(f"{o}_d"), F.lit(False))


z = (k.where(F.col("sensor_id").isNotNull()).drop("bolge").join(F.broadcast(sensor), "sensor_id").withColumnRenamed("b", "bolge")
     .withColumn("saat", F.hour(F.to_timestamp("olay_zamani"))).join(F.broadcast(esik), ["bolge", "saat"])
     .where(F.col("sicaklik").isNotNull() | F.col("nem").isNotNull() | F.col("titresim").isNotNull())
     .withColumn("an", (asti("sicaklik") | asti("nem") | asti("titresim")).cast("int")))
ham_say = z.agg(F.count("*").alias("n"), F.sum("an").alias("a")).first()
tekil = z.dropDuplicates(["ham"]).agg(F.count("*").alias("n"), F.sum("an").alias("a")).first()
out += ["## 3. A1'e etkisi (A1'in saydığı mesajlar: sensor_id'li, eşikle eşleşen, en az bir ölçüsü dolu)",
        "durum | ölçüm | sıçrama | oran %",
        f"ayıklamasız | {ham_say['n']:,} | {ham_say['a']:,} | {100 * ham_say['a'] / ham_say['n']:.4f}",
        f"ham mesajla ayıklanmış | {tekil['n']:,} | {tekil['a']:,} | {100 * tekil['a'] / tekil['n']:.4f}",
        f"fark | {ham_say['n'] - tekil['n']:,} | {ham_say['a'] - tekil['a']:,} | "
        f"{100 * ham_say['a'] / ham_say['n'] - 100 * tekil['a'] / tekil['n']:+.4f} puan"]
metin = "\n".join(out)
print(metin)
open(f"/kit/kanit/b5/k12-sonuc-{et}.txt", "w", encoding="utf-8").write(metin + "\n")
