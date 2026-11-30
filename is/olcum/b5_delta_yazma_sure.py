# -*- coding: utf-8 -*-
"""B5 / K-11a tanı — Akış olmadan tek bir küçük Delta yazması (200 satır) ne kadar sürüyor? Süre nerede harcanıyor?

Çalıştırma: docker compose exec spark spark-submit is/olcum/b5_delta_yazma_sure.py
Her deneme 6 kez; ilki ısınma sayılmaz. Tablo s3a://tablolar/_tani_delta (deneme sonunda kalır, elle silinir).
Denenenler: append · MERGE · MERGE + coalesce(1) · MERGE + Delta istatistik toplama kapalı · yalnız düz Parquet yazma (Delta'sız, kıyas).
"""
import statistics as st
import time

from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("delta-tani").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
YOL = "s3a://tablolar/_tani_delta"
kaynak = (spark.range(200).select(F.format_string("sensor-%03d", "id").alias("anahtar"), F.rand().alias("deger"),
                                  F.current_timestamp().alias("guncellendi")))
kaynak.write.format("delta").mode("overwrite").save(YOL)


def merge(df):
    df.createOrReplaceTempView("k")
    spark.sql(f"MERGE INTO delta.`{YOL}` t USING k s ON t.anahtar = s.anahtar "
              "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *")


denemeler = {
    "append": lambda: kaynak.write.format("delta").mode("append").save(YOL),
    "merge": lambda: merge(kaynak),
    "merge + coalesce(1)": lambda: merge(kaynak.coalesce(1)),
    "düz parquet (Delta'sız)": lambda: kaynak.write.mode("overwrite").parquet("s3a://tablolar/_tani_parquet"),
}
sonuc = []
for ad, f in denemeler.items():
    s = []
    for i in range(6):
        t0 = time.time()
        f()
        s.append(time.time() - t0)
    sonuc.append((ad, s[1:]))
spark.conf.set("spark.databricks.delta.stats.collect", "false")
s = []
for i in range(6):
    t0 = time.time()
    merge(kaynak)
    s.append(time.time() - t0)
sonuc.append(("merge, istatistik kapalı", s[1:]))
surum = spark.sql(f"DESCRIBE HISTORY delta.`{YOL}`").count()
satirlar = ["# Delta yazma tanısı · 200 satır · 5 ölçüm (ilk ısınma hariç) · SeaweedFS S3", "deneme | medyan s | en az s | en çok s"]
satirlar += [f"{ad} | {st.median(v):.2f} | {min(v):.2f} | {max(v):.2f}" for ad, v in sonuc]
satirlar.append(f"tablo sürümü (deneme sonunda): {surum}")
metin = "\n".join(satirlar)
print(metin)
open("/kit/kanit/b5/delta-yazma-tani.txt", "w", encoding="utf-8").write(metin + "\n")
