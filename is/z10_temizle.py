# -*- coding: utf-8 -*-
"""Üye C · Z10 Veri Temizleme, Karantina ve Zenginleştirme Hattı (Bronz -> Gümüş)"""
import sys
import time
import duckdb
from pyspark.sql import SparkSession, functions as F

sys.path.insert(0, "/kit/araclar")
from ortak import S3_ADRES, S3_ANAHTAR, S3_GIZLI, s3

spark = (
    SparkSession.builder
    .appName("BSM461-Z10-Temizleme")
    .config("spark.sql.shuffle.partitions", "16")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

t0 = time.perf_counter()

ham = spark.read.json("s3a://ham/iot/*/*.jsonl")
sensorler = spark.read.option("header", "true").csv("s3a://ham/boyut/iot/sensorler.csv")

toplam_ham = ham.count()

# 1. Tekrar (duplicate) kayıtları ayıkla
tekil = ham.dropDuplicates()
tekrar_silinen = toplam_ham - tekil.count()

# 2. Geçerlilik kuralları (eksik alanlar ve fiziksel sınırlar)
gecerli_kosul = (
    F.col("sensor_id").isNotNull()
    & F.col("bolge").isNotNull()
    & F.col("sicaklik").isNotNull()
    & F.col("nem").isNotNull()
    & F.col("titresim").isNotNull()
    & F.col("sicaklik").between(-50.0, 100.0)
    & F.col("nem").between(0.0, 100.0)
    & (F.col("titresim") >= 0.0)
    & F.to_timestamp("olay_zamani").isNotNull()
)

karantina = tekil.filter(~gecerli_kosul)
karantina_sayisi = karantina.count()

# 3. Temiz veriyi boyut tablosuyla (Broadcast Join) zenginleştir ve uç değer bayrağı ekle
temiz = (
    tekil.filter(gecerli_kosul)
    .withColumn("olay_ts", F.to_timestamp("olay_zamani")).withColumn("tarih", F.to_date("olay_ts"))
    .withColumn(
        "anomali_bayragi",
        F.when((F.col("sicaklik") > 50.0) | (F.col("titresim") > 2.5), F.lit(True)).otherwise(F.lit(False))
    )
    .join(F.broadcast(sensorler.select("sensor_id", "model", "kurulum_yili")), on="sensor_id", how="left")
)
temiz_sayisi = temiz.count()
anomali_sayisi = temiz.filter(F.col("anomali_bayragi")).count()

# 4. S3 'islenmis' kovasına Parquet olarak yaz
temiz.write.mode("overwrite").partitionBy("tarih").parquet("s3a://islenmis/iot/temiz")
karantina.write.mode("overwrite").parquet("s3a://islenmis/iot/karantina")

sure = time.perf_counter() - t0

# 5. Depolama Biçimi Karşılaştırması (JSONL vs Temiz Parquet)
istemci = s3()
ham_nesneler = [
    o for o in istemci.list_objects_v2(Bucket="ham", Prefix="iot/").get("Contents", [])
    if o["Key"].endswith(".jsonl")
]
temiz_nesneler = [
    o for o in istemci.list_objects_v2(Bucket="islenmis", Prefix="iot/temiz/").get("Contents", [])
    if o["Key"].endswith(".parquet")
]
ham_mb = sum(o["Size"] for o in ham_nesneler) / (1024 * 1024)
temiz_mb = sum(o["Size"] for o in temiz_nesneler) / (1024 * 1024)
kazanc_yuzde = (1.0 - (temiz_mb / ham_mb)) * 100.0 if ham_mb > 0 else 0.0

con = duckdb.connect()
con.execute("LOAD httpfs;")
con.execute(
    f"SET s3_endpoint='{S3_ADRES.split('//')[1]}'; SET s3_access_key_id='{S3_ANAHTAR}'; "
    f"SET s3_secret_access_key='{S3_GIZLI}'; SET s3_url_style='path'; SET s3_use_ssl=false;"
)
t_jsonl = time.perf_counter()
con.execute("SELECT COUNT(*) FROM read_json_auto('s3://ham/iot/*/*.jsonl')").fetchone()
jsonl_okuma = time.perf_counter() - t_jsonl

t_parq = time.perf_counter()
con.execute("SELECT COUNT(*) FROM read_parquet('s3://islenmis/iot/temiz/*/*.parquet')").fetchone()
parq_okuma = time.perf_counter() - t_parq

satirlar = [
    "=== Z10 VERİ TEMİZLEME VE ZENGİNLEŞTİRME ÖZETİ (SPARK 3.5) ===",
    f"1. Ham giriş kaydı (s3://ham/iot)          : {toplam_ham:,}",
    f"2. Silinen tam tekrar (duplicate)          : -{tekrar_silinen:,} (%{tekrar_silinen/toplam_ham*100:.3f})",
    f"3. Karantinaya alınan eksik/hatalı kayıt   : -{karantina_sayisi:,} (%{karantina_sayisi/toplam_ham*100:.3f})",
    f"4. Temiz + zenginleştirilmiş (s3://islenmis): {temiz_sayisi:,} (%{temiz_sayisi/toplam_ham*100:.3f})",
    f"   └─ İçindeki uç değer (anomali) işaretli : {anomali_sayisi:,} (%{anomali_sayisi/temiz_sayisi*100:.3f})",
    f"Toplam çalışma süresi (okuma+temiz+yazma)  : {sure:.2f} s",
    "",
    "--- Depolama Biçimi Karşılaştırması (JSONL vs Parquet) ---",
    f"Ham JSONL boyutu ({len(ham_nesneler)} dosya)    : {ham_mb:.2f} MB (DuckDB okuma: {jsonl_okuma:.2f} s)",
    f"Temiz Parquet boyutu (14 gün)  : {temiz_mb:.2f} MB ({temiz_sayisi:,} satır, DuckDB okuma: {parq_okuma:.2f} s)",
    f"Disk sıkıştırma kazancı        : %{kazanc_yuzde:.1f} daha az yer",
]

cikti = "\n".join(satirlar)
print(cikti)
with open("/kit/kanit/c_z10_temizleme_ozeti.txt", "w", encoding="utf-8") as f:
    f.write(cikti + "\n")

spark.stop()
