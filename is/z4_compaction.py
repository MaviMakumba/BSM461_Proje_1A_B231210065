# -*- coding: utf-8 -*-
"""Rol A — Z4: Object Storage Bölümleme, Küçük Dosya Yükü ve Compaction Ölçümü.

Girdi:
  s3a://ham/iot/tarih=*/*.jsonl (K-15 kanonik veri, 3.000.000 satır, 14 gün)

Çıktılar (C'nin islenmis/iot/temiz dizinine dokunmaz):
  s3a://islenmis/z4_deney/kucuk_dosyalar (280 küçük Parquet/Zstd dosyası, gün başına 20)
  s3a://islenmis/z4_deney/kompakt        (14 kompakt Parquet/Zstd dosyası, gün başına 1)

Kayıtlar:
  kanit/z4-compaction-olcum.txt
  kanit/olcum/A.csv (10 sütunlu şema, idempotent güncelleme)
"""
import csv
import pathlib
import sys
import time
from pyspark.sql import SparkSession, functions as F, types as T

TARIH_ETIKET = "2026-12-02"
MAKINE = "AMD Ryzen 7 8845HS / 32 GiB RAM"
VERI_BOYUTU = "3000000 olay (K-15)"
HAM_GLOB = "s3a://ham/iot/tarih=*/*.jsonl"
KUCUK_YOL = "s3a://islenmis/z4_deney/kucuk_dosyalar"
KOMPAKT_YOL = "s3a://islenmis/z4_deney/kompakt"
ORNEK_GUN = "2026-11-15"

HAM_SEMA = T.StructType([
    T.StructField("olay_zamani", T.StringType(), True),
    T.StructField("sensor_id", T.StringType(), True),
    T.StructField("bolge", T.StringType(), True),
    T.StructField("sicaklik", T.DoubleType(), True),
    T.StructField("nem", T.DoubleType(), True),
    T.StructField("titresim", T.DoubleType(), True),
])


def s3a_dosya_istatistik(spark: SparkSession, s3a_uri: str, uzanti: str = ".parquet") -> dict:
    jvm = spark._jvm
    hconf = spark._jsc.hadoopConfiguration()
    uri = jvm.java.net.URI(s3a_uri)
    fs = jvm.org.apache.hadoop.fs.FileSystem.get(uri, hconf)
    yol = jvm.org.apache.hadoop.fs.Path(s3a_uri)
    if not fs.exists(yol):
        raise FileNotFoundError(f"S3A yolu bulunamadi: {s3a_uri}")

    boyutlar: list[int] = []
    it = fs.listFiles(yol, True)
    while it.hasNext():
        durum = it.next()
        ad = durum.getPath().getName()
        if ad.endswith(uzanti) and not ad.startswith("_") and not ad.startswith("."):
            boyutlar.append(int(durum.getLen()))

    if not boyutlar:
        raise RuntimeError(f"Veri dosyasi bulunamadi: {s3a_uri}")

    return {
        "dosya_sayisi": len(boyutlar),
        "toplam_bayt": sum(boyutlar),
        "min_bayt": min(boyutlar),
        "ort_bayt": sum(boyutlar) / len(boyutlar),
        "max_bayt": max(boyutlar),
    }


def tam_tarama_sorgu(df) -> tuple[int, int]:
    satirlar = (
        df.select("sensor_id", "sicaklik", "nem")
        .filter(F.col("sicaklik").isNotNull() & (F.col("sicaklik") > 20.0))
        .groupBy("sensor_id")
        .agg(F.avg("nem").alias("ort_nem"), F.count("*").alias("sayi"))
        .collect()
    )
    return len(satirlar), sum(int(r["sayi"]) for r in satirlar)


def tek_gun_sorgu(df, gun: str) -> tuple[int, int]:
    satirlar = (
        df.filter((F.col("tarih") == gun) & F.col("sicaklik").isNotNull() & (F.col("sicaklik") > 20.0))
        .select("sensor_id", "nem")
        .groupBy("sensor_id")
        .agg(F.avg("nem").alias("ort_nem"), F.count("*").alias("sayi"))
        .collect()
    )
    return len(satirlar), sum(int(r["sayi"]) for r in satirlar)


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
                if len(satir) >= 4 and satir[2] == "Z4" and satir[3].startswith("k15_z4_"):
                    continue
                korunan.append(satir)

    tum = [baslik] + korunan + yeni_satirlar
    with csv_yol.open("w", encoding="utf-8", newline="") as f:
        csv.writer(f).writerows(tum)
    return len(tum) - 1


def main() -> int:
    spark = (
        SparkSession.builder
        .appName("rol-a-z4-compaction")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        print("=== 1. KUCUK DOSYA SENARYOSU URETIMI (280 DOSYA, TARIH BOLUMLU, ZSTD) ===")
        ham_df = (
            spark.read.schema(HAM_SEMA).json(HAM_GLOB)
            .withColumn(
                "tarih",
                F.regexp_extract(F.input_file_name(), r"tarih=([0-9]{4}-[0-9]{2}-[0-9]{2})", 1),
            )
        )
        t0 = time.perf_counter()
        (
            ham_df.repartition(20)
            .sortWithinPartitions("tarih")
            .write.mode("overwrite")
            .option("compression", "zstd")
            .partitionBy("tarih")
            .parquet(KUCUK_YOL)
        )
        kucuk_yazma_sn = time.perf_counter() - t0
        kucuk_satir = spark.read.parquet(KUCUK_YOL).count()
        if kucuk_satir != 3000000:
            raise RuntimeError(f"Kucuk dosya satir uyusmazligi: {kucuk_satir}")
        kucuk_ist = s3a_dosya_istatistik(spark, KUCUK_YOL)
        print(
            f"[OK] Kucuk dosyalar yazildi ({kucuk_yazma_sn:.2f} sn) | "
            f"{kucuk_ist['dosya_sayisi']} dosya | toplam {kucuk_ist['toplam_bayt']/(1024**2):.2f} MiB | "
            f"ort {kucuk_ist['ort_bayt']/1024:.1f} KiB/dosya"
        )

        print("\n=== 2. COMPACTION ONCESI (KUCUK DOSYALAR) 3 TEKRARLI OKUMA ===")
        kucuk_tam_ts: list[float] = []
        ref_tam = None
        for r in range(1, 4):
            t0 = time.perf_counter()
            g, n = tam_tarama_sorgu(spark.read.parquet(KUCUK_YOL))
            s = time.perf_counter() - t0
            if ref_tam is None:
                ref_tam = n
            elif n != ref_tam:
                raise RuntimeError(f"Tam tarama satir farki: {n} != {ref_tam}")
            kucuk_tam_ts.append(s)
            print(f" - Kucuk / Tam tarama (14 gun) Tekrar {r}: {s:.3f} sn (grup={g}, eslesen={n:,})")

        kucuk_gun_ts: list[float] = []
        ref_gun = None
        for r in range(1, 4):
            t0 = time.perf_counter()
            g, n = tek_gun_sorgu(spark.read.parquet(KUCUK_YOL), ORNEK_GUN)
            s = time.perf_counter() - t0
            if ref_gun is None:
                ref_gun = n
            elif n != ref_gun:
                raise RuntimeError(f"Tek gun satir farki: {n} != {ref_gun}")
            kucuk_gun_ts.append(s)
            print(f" - Kucuk / Tek gun ({ORNEK_GUN}) Tekrar {r}: {s:.3f} sn (grup={g}, eslesen={n:,})")

        print("\n=== 3. COMPACTION ISLEMI (280 -> 14 DOSYA, GUN BASINA 1 DOSYA) ===")
        t0 = time.perf_counter()
        (
            spark.read.parquet(KUCUK_YOL)
            .repartition("tarih")
            .sortWithinPartitions("tarih")
            .write.mode("overwrite")
            .option("compression", "zstd")
            .partitionBy("tarih")
            .parquet(KOMPAKT_YOL)
        )
        compaction_sn = time.perf_counter() - t0
        kompakt_satir = spark.read.parquet(KOMPAKT_YOL).count()
        if kompakt_satir != 3000000:
            raise RuntimeError(f"Kompakt satir uyusmazligi: {kompakt_satir}")
        kompakt_ist = s3a_dosya_istatistik(spark, KOMPAKT_YOL)
        print(
            f"[OK] Compaction tamamlandi ({compaction_sn:.2f} sn) | "
            f"{kompakt_ist['dosya_sayisi']} dosya | toplam {kompakt_ist['toplam_bayt']/(1024**2):.2f} MiB | "
            f"ort {kompakt_ist['ort_bayt']/(1024**2):.2f} MiB/dosya"
        )

        print("\n=== 4. COMPACTION SONRASI (KOMPAKT) 3 TEKRARLI OKUMA ===")
        kompakt_tam_ts: list[float] = []
        for r in range(1, 4):
            t0 = time.perf_counter()
            g, n = tam_tarama_sorgu(spark.read.parquet(KOMPAKT_YOL))
            s = time.perf_counter() - t0
            if n != ref_tam:
                raise RuntimeError(f"Kompakt tam tarama satir farki: {n} != {ref_tam}")
            kompakt_tam_ts.append(s)
            print(f" - Kompakt / Tam tarama (14 gun) Tekrar {r}: {s:.3f} sn (grup={g}, eslesen={n:,})")

        kompakt_gun_ts: list[float] = []
        for r in range(1, 4):
            t0 = time.perf_counter()
            g, n = tek_gun_sorgu(spark.read.parquet(KOMPAKT_YOL), ORNEK_GUN)
            s = time.perf_counter() - t0
            if n != ref_gun:
                raise RuntimeError(f"Kompakt tek gun satir farki: {n} != {ref_gun}")
            kompakt_gun_ts.append(s)
            print(f" - Kompakt / Tek gun ({ORNEK_GUN}) Tekrar {r}: {s:.3f} sn (grup={g}, eslesen={n:,})")

        # Ozet metrikler
        kt_ort, kt_med = sum(kucuk_tam_ts) / 3.0, sorted(kucuk_tam_ts)[1]
        ct_ort, ct_med = sum(kompakt_tam_ts) / 3.0, sorted(kompakt_tam_ts)[1]
        kg_ort, kg_med = sum(kucuk_gun_ts) / 3.0, sorted(kucuk_gun_ts)[1]
        cg_ort, cg_med = sum(kompakt_gun_ts) / 3.0, sorted(kompakt_gun_ts)[1]

        tam_hizlanma = kt_ort / ct_ort
        gun_hizlanma = kg_ort / cg_ort
        pruning_hizlanma = ct_ort / cg_ort
        boyut_fark_pct = (1.0 - kompakt_ist["toplam_bayt"] / kucuk_ist["toplam_bayt"]) * 100.0

        txt = [
            "BSM 461 | Grup B231210065 | Rol A | Z4 Object Storage, Bölümleme ve Compaction Kanıtı",
            f"Tarih: {TARIH_ETIKET}",
            f"Veri: K-15 kanonik veri (3.000.000 satır, 14 tarih bölümü, Parquet + Zstd)",
            f"Tam tarama eşleşen satır: {ref_tam:,} | Tek gün ({ORNEK_GUN}) eşleşen satır: {ref_gun:,}",
            "",
            "1. Dosya Sayısı ve Boyut Dağılımı:",
            "Durum            | Dosya | Toplam (MiB) | Min (KiB) | Ort (KiB) | Max (KiB)",
            "-----------------|-------|--------------|-----------|-----------|----------",
            (
                f"{'kucuk_dosyalar':<16} | {kucuk_ist['dosya_sayisi']:>5d} | "
                f"{kucuk_ist['toplam_bayt']/(1024**2):>12.2f} | {kucuk_ist['min_bayt']/1024:>9.1f} | "
                f"{kucuk_ist['ort_bayt']/1024:>9.1f} | {kucuk_ist['max_bayt']/1024:>9.1f}"
            ),
            (
                f"{'kompakt':<16} | {kompakt_ist['dosya_sayisi']:>5d} | "
                f"{kompakt_ist['toplam_bayt']/(1024**2):>12.2f} | {kompakt_ist['min_bayt']/1024:>9.1f} | "
                f"{kompakt_ist['ort_bayt']/1024:>9.1f} | {kompakt_ist['max_bayt']/1024:>9.1f}"
            ),
            f"- Dosya azaltımı: {kucuk_ist['dosya_sayisi']} -> {kompakt_ist['dosya_sayisi']} ({kucuk_ist['dosya_sayisi']/kompakt_ist['dosya_sayisi']:.1f}x)",
            f"- Compaction ek boyut kazanımı (metadata/footer azalması): %{boyut_fark_pct:.2f}",
            f"- Compaction işlem süresi: {compaction_sn:.2f} sn",
            "",
            "2. 3 Tekrarlı Okuma Süreleri (sn):",
            "Senaryo                | Tekrar 1 | Tekrar 2 | Tekrar 3 | Ortalama | Medyan | İyileşme",
            "-----------------------|----------|----------|----------|----------|--------|---------",
            f"{'kucuk / tam (14g)':<22} | {kucuk_tam_ts[0]:>8.3f} | {kucuk_tam_ts[1]:>8.3f} | {kucuk_tam_ts[2]:>8.3f} | {kt_ort:>8.3f} | {kt_med:>6.3f} | {'1.00x':>8}",
            f"{'kompakt / tam (14g)':<22} | {kompakt_tam_ts[0]:>8.3f} | {kompakt_tam_ts[1]:>8.3f} | {kompakt_tam_ts[2]:>8.3f} | {ct_ort:>8.3f} | {ct_med:>6.3f} | {tam_hizlanma:>7.2f}x",
            f"{'kucuk / tek gun':<22} | {kucuk_gun_ts[0]:>8.3f} | {kucuk_gun_ts[1]:>8.3f} | {kucuk_gun_ts[2]:>8.3f} | {kg_ort:>8.3f} | {kg_med:>6.3f} | {'1.00x':>8}",
            f"{'kompakt / tek gun':<22} | {kompakt_gun_ts[0]:>8.3f} | {kompakt_gun_ts[1]:>8.3f} | {kompakt_gun_ts[2]:>8.3f} | {cg_ort:>8.3f} | {cg_med:>6.3f} | {gun_hizlanma:>7.2f}x",
            f"- Kompakt katmanda partition pruning (14g -> 1g) hızlanması: {pruning_hizlanma:.2f}x",
        ]

        kanit_yol = pathlib.Path("kanit/z4-compaction-olcum.txt")
        kanit_yol.parent.mkdir(parents=True, exist_ok=True)
        kanit_yol.write_text("\n".join(txt) + "\n", encoding="utf-8")
        print(f"\n[OK] Kanit yazildi: {kanit_yol}")

        csv_ek = [
            [TARIH_ETIKET, "A", "Z4", "k15_z4_kucuk_dosya_sayisi", str(kucuk_ist["dosya_sayisi"]), "dosya", "1", VERI_BOYUTU, MAKINE, f"tarih bolumlu zstd; ort {kucuk_ist['ort_bayt']/1024:.1f} KiB/dosya"],
            [TARIH_ETIKET, "A", "Z4", "k15_z4_kucuk_toplam_boyut", str(kucuk_ist["toplam_bayt"]), "bayt", "1", VERI_BOYUTU, MAKINE, "compaction oncesi 280 kucuk Parquet/Zstd dosyasi"],
            [TARIH_ETIKET, "A", "Z4", "k15_z4_kompakt_dosya_sayisi", str(kompakt_ist["dosya_sayisi"]), "dosya", "1", VERI_BOYUTU, MAKINE, f"tarih bolumlu zstd; gun basina 1 dosya, ort {kompakt_ist['ort_bayt']/1024:.1f} KiB"],
            [TARIH_ETIKET, "A", "Z4", "k15_z4_kompakt_toplam_boyut", str(kompakt_ist["toplam_bayt"]), "bayt", "1", VERI_BOYUTU, MAKINE, f"compaction sonrasi; boyut farki %{boyut_fark_pct:.2f}"],
            [TARIH_ETIKET, "A", "Z4", "k15_z4_compaction_suresi", f"{compaction_sn:.3f}", "sn", "1", VERI_BOYUTU, MAKINE, "280 kucuk dosya -> 14 kompakt dosya birlestirme suresi"],
        ]
        for idx, val in enumerate(kucuk_tam_ts, 1):
            csv_ek.append([TARIH_ETIKET, "A", "Z4", "k15_z4_kucuk_tam_okuma", f"{val:.3f}", "sn", str(idx), VERI_BOYUTU, MAKINE, "280 dosya / 14 gun tam tarama"])
        for idx, val in enumerate(kompakt_tam_ts, 1):
            csv_ek.append([TARIH_ETIKET, "A", "Z4", "k15_z4_kompakt_tam_okuma", f"{val:.3f}", "sn", str(idx), VERI_BOYUTU, MAKINE, f"14 dosya / 14 gun tam tarama ({tam_hizlanma:.2f}x hizlanma)"])
        for idx, val in enumerate(kucuk_gun_ts, 1):
            csv_ek.append([TARIH_ETIKET, "A", "Z4", "k15_z4_kucuk_tekgun_okuma", f"{val:.3f}", "sn", str(idx), VERI_BOYUTU, MAKINE, f"280 dosya / partition pruning ({ORNEK_GUN})"])
        for idx, val in enumerate(kompakt_gun_ts, 1):
            csv_ek.append([TARIH_ETIKET, "A", "Z4", "k15_z4_kompakt_tekgun_okuma", f"{val:.3f}", "sn", str(idx), VERI_BOYUTU, MAKINE, f"14 dosya / partition pruning ({ORNEK_GUN}, {gun_hizlanma:.2f}x hizlanma)"])

        toplam = a_csv_guncelle(csv_ek)
        print(f"[OK] kanit/olcum/A.csv guncellendi (toplam veri satiri: {toplam})")
        return 0
    except Exception as exc:
        print(f"[HATA] Z4 compaction olcum hatasi: {exc}", file=sys.stderr)
        return 1
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())