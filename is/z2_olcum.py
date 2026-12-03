# -*- coding: utf-8 -*-
"""Rol A — Z2: Biçim ve Sıkıştırma Karşılaştırması (K-15 Kanonik Veri).

Girdi:
  s3a://ham/iot/tarih=*/*.jsonl (3.000.000 satır, 14 JSONL dosyası)

Çıktılar (C'nin islenmis/iot/temiz dizinine dokunmaz):
  s3a://islenmis/z2_deney/parquet_snappy
  s3a://islenmis/z2_deney/parquet_zstd
  s3a://islenmis/z2_deney/parquet_gzip

Kayıtlar:
  kanit/z2-k15-olcum.txt
  kanit/olcum/A.csv (mevcut 10 sütunlu şemaya uyumlu, idempotent güncelleme)
"""
import csv
import pathlib
import sys
import time
from pyspark.sql import SparkSession, functions as F, types as T

TARIH_ETIKET = "2026-12-02"
MAKINE = "AMD Ryzen 7 8845HS / 32 GiB RAM"
VERI_BOYUTU = "3000000 olay (K-15)"
HAM_KOK = "s3a://ham/iot"
HAM_GLOB = "s3a://ham/iot/tarih=*/*.jsonl"
DENEY_KOK = "s3a://islenmis/z2_deney"
DOSYA_HEDEF = 14

HAM_SEMA = T.StructType([
    T.StructField("olay_zamani", T.StringType(), True),
    T.StructField("sensor_id", T.StringType(), True),
    T.StructField("bolge", T.StringType(), True),
    T.StructField("sicaklik", T.DoubleType(), True),
    T.StructField("nem", T.DoubleType(), True),
    T.StructField("titresim", T.DoubleType(), True),
])


def s3a_boyut_say(spark: SparkSession, s3a_uri: str, uzanti: str) -> tuple[int, int]:
    """Hadoop FileSystem API ile S3A yolundaki veri dosyalarının toplam baytını ve sayısını döndürür."""
    jvm = spark._jvm
    hconf = spark._jsc.hadoopConfiguration()
    uri = jvm.java.net.URI(s3a_uri)
    fs = jvm.org.apache.hadoop.fs.FileSystem.get(uri, hconf)
    yol = jvm.org.apache.hadoop.fs.Path(s3a_uri)
    if not fs.exists(yol):
        raise FileNotFoundError(f"S3A yolu bulunamadi: {s3a_uri}")

    toplam_bayt = 0
    dosya_sayisi = 0
    it = fs.listFiles(yol, True)
    while it.hasNext():
        durum = it.next()
        ad = durum.getPath().getName()
        if ad.endswith(uzanti) and not ad.startswith("_") and not ad.startswith("."):
            toplam_bayt += int(durum.getLen())
            dosya_sayisi += 1
    return toplam_bayt, dosya_sayisi


def analitik_sorgu(df) -> tuple[int, int]:
    """Sütun budama + filtreleme + gruplama içeren analitik okuma iş yükü."""
    satirlar = (
        df.select("sensor_id", "sicaklik", "nem")
        .filter(F.col("sicaklik").isNotNull() & (F.col("sicaklik") > 20.0))
        .groupBy("sensor_id")
        .agg(
            F.avg("nem").alias("ort_nem"),
            F.count("*").alias("sayi"),
        )
        .collect()
    )
    toplam_eslesen = sum(int(r["sayi"]) for r in satirlar)
    return len(satirlar), toplam_eslesen


def a_csv_guncelle(yeni_satirlar: list[list[str]]) -> int:
    csv_yol = pathlib.Path("kanit/olcum/A.csv")
    csv_yol.parent.mkdir(parents=True, exist_ok=True)
    baslik = ["tarih", "kisi", "bilesen", "olcum", "deger", "birim", "tekrar", "veri_boyutu", "makine", "not"]

    korunan: list[list[str]] = []
    if csv_yol.exists():
        with csv_yol.open("r", encoding="utf-8", newline="") as f:
            okuyucu = list(csv.reader(f))
        if okuyucu:
            baslik = okuyucu[0]
            for satir in okuyucu[1:]:
                if not satir:
                    continue
                if len(satir) >= 4 and satir[2] == "Z2" and satir[3].startswith("k15_"):
                    continue
                korunan.append(satir)

    tum = [baslik] + korunan + yeni_satirlar
    with csv_yol.open("w", encoding="utf-8", newline="") as f:
        yazici = csv.writer(f)
        yazici.writerows(tum)
    return len(tum) - 1


def main() -> int:
    spark = (
        SparkSession.builder
        .appName("rol-a-z2-k15-olcum")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        print("=== 1. K-15 HAM VERI DOGRULAMA VE PARQUET KODLAMA ===")
        ham_df = spark.read.schema(HAM_SEMA).json(HAM_GLOB)
        ham_satir = ham_df.count()
        print(f"Ham JSONL satir sayisi: {ham_satir:,}")
        if ham_satir != 3000000:
            raise RuntimeError(f"Beklenen K-15 3.000.000 satir, okunan: {ham_satir:,}")

        codecler = [
            ("parquet_snappy", "snappy"),
            ("parquet_zstd", "zstd"),
            ("parquet_gzip", "gzip"),
        ]

        yazma_sureleri: dict[str, float] = {}
        for klasor, codec in codecler:
            hedef = f"{DENEY_KOK}/{klasor}"
            t0 = time.perf_counter()
            (
                ham_df.repartition(DOSYA_HEDEF)
                .write
                .mode("overwrite")
                .option("compression", codec)
                .parquet(hedef)
            )
            sure = time.perf_counter() - t0
            yazma_sureleri[klasor] = sure
            p_satir = spark.read.parquet(hedef).count()
            if p_satir != ham_satir:
                raise RuntimeError(f"{klasor} satir uyusmazligi: {p_satir} != {ham_satir}")
            print(f"[OK] {klasor:<15} yazildi ({sure:.2f} sn) | dogrulanan satir: {p_satir:,}")

        print("\n=== 2. S3 DEPOLAMA BOYUTLARI (ESIT 3.000.000 KAYIT, 14 DOSYA) ===")
        json_bayt, json_dosya = s3a_boyut_say(spark, HAM_KOK, ".jsonl")
        boyutlar: dict[str, tuple[int, int]] = {"jsonl": (json_bayt, json_dosya)}
        print(f"jsonl           : {json_bayt:>12,} bayt ({json_bayt / (1024**2):6.2f} MiB) | {json_dosya:2d} dosya | oran: 1.00x")

        for klasor, _ in codecler:
            b, d = s3a_boyut_say(spark, f"{DENEY_KOK}/{klasor}", ".parquet")
            boyutlar[klasor] = (b, d)
            kat = json_bayt / b
            tasarruf = (1.0 - (b / json_bayt)) * 100.0
            print(
                f"{klasor:<15} : {b:>12,} bayt ({b / (1024**2):6.2f} MiB) | {d:2d} dosya | "
                f"oran: {kat:4.2f}x | tasarruf: %{tasarruf:.2f}"
            )

        print("\n=== 3. 3 TEKRARLI ANALITIK OKUMA SURELERI (S3'TEN TAZE OKUMA) ===")
        kaynaklar = [
            ("jsonl", lambda: spark.read.schema(HAM_SEMA).json(HAM_GLOB)),
            ("parquet_snappy", lambda: spark.read.parquet(f"{DENEY_KOK}/parquet_snappy")),
            ("parquet_zstd", lambda: spark.read.parquet(f"{DENEY_KOK}/parquet_zstd")),
            ("parquet_gzip", lambda: spark.read.parquet(f"{DENEY_KOK}/parquet_gzip")),
        ]

        okuma_sureleri: dict[str, list[float]] = {}
        referans_eslesen = None
        for isim, okuyucu_fn in kaynaklar:
            ts: list[float] = []
            for r in range(1, 4):
                t0 = time.perf_counter()
                grup_n, eslesen_n = analitik_sorgu(okuyucu_fn())
                sure = time.perf_counter() - t0
                if referans_eslesen is None:
                    referans_eslesen = eslesen_n
                elif eslesen_n != referans_eslesen:
                    raise RuntimeError(f"Sorgu sonucu uyusmazligi ({isim}): {eslesen_n} != {referans_eslesen}")
                ts.append(sure)
                print(f" - {isim:<15} Tekrar {r}: {sure:.3f} sn (grup={grup_n}, eslesen={eslesen_n:,})")
            okuma_sureleri[isim] = ts
            print(f"   => {isim:<15} Ortalama: {sum(ts)/len(ts):.3f} sn | Medyan: {sorted(ts)[1]:.3f} sn\n")

        satirlar_txt = [
            "BSM 461 | Grup B231210065 | Rol A | Z2 Biçim ve Sıkıştırma Ölçüm Kanıtı (K-15)",
            f"Tarih: {TARIH_ETIKET}",
            f"Veri: K-15 kanonik veri ({HAM_GLOB}, 3.000.000 satır, {json_dosya} dosya)",
            f"Sorgu: sicaklik > 20.0 filtresi + sensor_id bazli avg(nem) & count(*) | Eslesen satir: {referans_eslesen:,}",
            "",
            "1. Depolama Boyutları ve Yazma Süreleri (Eşit 3.000.000 satır, 14 dosya):",
            "Biçim           | Boyut (Bayt) | Boyut (MiB) | Dosya | JSON'a Oran | Tasarruf | Yazma (sn)",
            "----------------|--------------|-------------|-------|-------------|----------|-----------",
            f"{'jsonl':<15} | {json_bayt:>12,} | {json_bayt/(1024**2):>11.2f} | {json_dosya:>5d} | {'1.00x':>11} | {'%0.00':>8} | {'-':>10}",
        ]
        for klasor, _ in codecler:
            b, d = boyutlar[klasor]
            kat = json_bayt / b
            tasarruf = (1.0 - (b / json_bayt)) * 100.0
            satirlar_txt.append(
                f"{klasor:<15} | {b:>12,} | {b/(1024**2):>11.2f} | {d:>5d} | {kat:>10.2f}x | %{tasarruf:>7.2f} | {yazma_sureleri[klasor]:>10.2f}"
            )

        satirlar_txt.extend([
            "",
            "2. 3 Tekrarlı Analitik Okuma Süreleri (sn):",
            "Biçim           | Tekrar 1 | Tekrar 2 | Tekrar 3 | Ortalama | Medyan | JSON'a Hızlanma",
            "----------------|----------|----------|----------|----------|--------|----------------",
        ])
        json_ort = sum(okuma_sureleri["jsonl"]) / 3.0
        for isim, _ in kaynaklar:
            ts = okuma_sureleri[isim]
            ort = sum(ts) / 3.0
            med = sorted(ts)[1]
            hiz = json_ort / ort
            satirlar_txt.append(
                f"{isim:<15} | {ts[0]:>8.3f} | {ts[1]:>8.3f} | {ts[2]:>8.3f} | {ort:>8.3f} | {med:>6.3f} | {hiz:>14.2f}x"
            )

        kanit_yol = pathlib.Path("kanit/z2-k15-olcum.txt")
        kanit_yol.parent.mkdir(parents=True, exist_ok=True)
        kanit_yol.write_text("\n".join(satirlar_txt) + "\n", encoding="utf-8")
        print(f"[OK] Kanit yazildi: {kanit_yol}")

        csv_ek = []
        for isim, (b, d) in boyutlar.items():
            oran_not = f"{d} dosya; JSON'a gore {json_bayt/b:.2f}x kuculme" if isim != "jsonl" else f"{d} ham JSONL dosyasi"
            csv_ek.append([
                TARIH_ETIKET, "A", "Z2", f"k15_{isim}_boyut", str(b), "bayt", "1",
                VERI_BOYUTU, MAKINE, oran_not,
            ])
        for klasor, sure in yazma_sureleri.items():
            csv_ek.append([
                TARIH_ETIKET, "A", "Z2", f"k15_{klasor}_yazma_suresi", f"{sure:.3f}", "sn", "1",
                VERI_BOYUTU, MAKINE, "repartition(14) ile K-15 ham JSONL -> Parquet yazimi",
            ])
        for isim, ts in okuma_sureleri.items():
            for idx, val in enumerate(ts, 1):
                csv_ek.append([
                    TARIH_ETIKET, "A", "Z2", f"k15_{isim}_okuma_suresi", f"{val:.3f}", "sn", str(idx),
                    VERI_BOYUTU, MAKINE, f"sicaklik>20 groupBy sensor_id avg(nem) (eslesen={referans_eslesen})",
                ])

        toplam_kayit = a_csv_guncelle(csv_ek)
        print(f"[OK] kanit/olcum/A.csv guncellendi (toplam veri satiri: {toplam_kayit})")
        return 0
    except Exception as exc:
        print(f"[HATA] Z2 olcum hatasi: {exc}", file=sys.stderr)
        return 1
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())