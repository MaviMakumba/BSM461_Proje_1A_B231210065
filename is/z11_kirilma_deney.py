# -*- coding: utf-8 -*-
"""Rol A — Z11: Depolama Katmanı (SeaweedFS S3) Kesintisi ve Toparlanma Kırılma Deneyi."""
import argparse
import csv
import json
import pathlib
import sys
import time
from pyspark.sql import SparkSession, functions as F

TARIH_ETIKET = "2026-12-02"
MAKINE = "AMD Ryzen 7 8845HS / 32 GiB RAM"
VERI_BOYUTU = "214285 olay (2026-11-15 K-15)"
KOMPAKT_YOL = "s3a://islenmis/z4_deney/kompakt"
KIRILMA_YOL = "s3a://islenmis/z11_deney/delta_kirilma"
DURUM_DOSYA = pathlib.Path("/tmp/z11_kirilma_durum.json")


def durum_yukle() -> dict:
    if DURUM_DOSYA.exists():
        return json.loads(DURUM_DOSYA.read_text(encoding="utf-8"))
    return {}


def durum_kaydet(veri: dict) -> None:
    DURUM_DOSYA.write_text(json.dumps(veri, ensure_ascii=False, indent=2), encoding="utf-8")


def spark_kur(fail_fast: bool = False) -> SparkSession:
    b = (
        SparkSession.builder
        .appName("rol-a-z11-kirilma-deney")
        .config("spark.sql.session.timeZone", "UTC")
    )
    if fail_fast:
        b = (
            b.config("spark.hadoop.fs.s3a.attempts.maximum", "1")
            .config("spark.hadoop.fs.s3a.retry.limit", "1")
            .config("spark.hadoop.fs.s3a.retry.interval", "500ms")
            .config("spark.hadoop.fs.s3a.retry.throttle.limit", "1")
            .config("spark.hadoop.fs.s3a.connection.establish.timeout", "2000")
            .config("spark.hadoop.fs.s3a.connection.timeout", "2000")
            .config("spark.hadoop.fs.s3a.socket.timeout", "2000")
        )
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR" if fail_fast else "WARN")
    return spark


def hata_ozetle(exc: Exception) -> tuple[str, str]:
    metin = str(exc)
    satirlar = [s.strip() for s in metin.splitlines() if s.strip()]
    sebep = ""
    for s in satirlar:
        if "Caused by:" in s or "UnknownHostException" in s or "ConnectException" in s or "SdkClientException" in s or "IOException" in s:
            sebep = s
    if not sebep and satirlar:
        sebep = satirlar[0]
    return type(exc).__name__, sebep[:220]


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
                if len(satir) >= 4 and satir[2] == "Z11" and satir[3].startswith("k15_z11_"):
                    continue
                korunan.append(satir)

    tum = [baslik] + korunan + yeni_satirlar
    with csv_yol.open("w", encoding="utf-8", newline="") as f:
        csv.writer(f).writerows(tum)
    return len(tum) - 1


def faz_hazirlik() -> int:
    spark = spark_kur(fail_fast=False)
    try:
        df = (
            spark.read.parquet(KOMPAKT_YOL)
            .filter(F.col("tarih") == "2026-11-15")
            .withColumn("faz_etiket", F.lit("v0_kesinti_oncesi"))
        )
        t0 = time.perf_counter()
        df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(KIRILMA_YOL)
        v0_yazma_sn = time.perf_counter() - t0

        t0 = time.perf_counter()
        v0_satir = spark.read.format("delta").load(KIRILMA_YOL).count()
        v0_okuma_sn = time.perf_counter() - t0

        durum_kaydet({
            "v0_satir": v0_satir,
            "v0_yazma_sn": round(v0_yazma_sn, 3),
            "v0_okuma_sn": round(v0_okuma_sn, 3),
        })
        print(f"[FAZ 1 - HAZIRLIK OK] v0={v0_satir:,} satir | yazma={v0_yazma_sn:.3f} sn | okuma={v0_okuma_sn:.3f} sn", flush=True)
        return 0
    finally:
        spark.stop()


def faz_kesinti() -> int:
    durum = durum_yukle()
    spark = spark_kur(fail_fast=True)
    try:
        print("[FAZ 2] S3 kapaliyken Delta OKUMA deneniyor...", flush=True)
        t0 = time.perf_counter()
        try:
            n = spark.read.format("delta").load(KIRILMA_YOL).count()
            raise RuntimeError(f"BEKLENMEYEN DURUM: S3 kapaliyken okuma basarili oldu ({n} satir)!")
        except Exception as exc:
            okuma_hata_sn = time.perf_counter() - t0
            okuma_sinif, okuma_sebep = hata_ozetle(exc)
            print(f"[FAZ 2 - OKUMA HATASI YAKALANDI] ({okuma_hata_sn:.3f} sn) {okuma_sinif}: {okuma_sebep}", flush=True)

        print("[FAZ 2] S3 kapaliyken Delta YAZMA deneniyor...", flush=True)
        t0 = time.perf_counter()
        try:
            (
                spark.range(100)
                .withColumn("faz_etiket", F.lit("v_kesinti_sirasi"))
                .write.format("delta")
                .mode("overwrite")
                .option("overwriteSchema", "true")
                .save(KIRILMA_YOL)
            )
            raise RuntimeError("BEKLENMEYEN DURUM: S3 kapaliyken yazma basarili oldu!")
        except Exception as exc:
            yazma_hata_sn = time.perf_counter() - t0
            yazma_sinif, yazma_sebep = hata_ozetle(exc)
            print(f"[FAZ 2 - YAZMA HATASI YAKALANDI] ({yazma_hata_sn:.3f} sn) {yazma_sinif}: {yazma_sebep}", flush=True)

        durum.update({
            "kesinti_okuma_sn": round(okuma_hata_sn, 3),
            "kesinti_okuma_sinif": okuma_sinif,
            "kesinti_okuma_sebep": okuma_sebep,
            "kesinti_yazma_sn": round(yazma_hata_sn, 3),
            "kesinti_yazma_sinif": yazma_sinif,
            "kesinti_yazma_sebep": yazma_sebep,
        })
        durum_kaydet(durum)
        return 0
    finally:
        spark.stop()


def faz_toparlanma(s3_toparlanma_sn: float) -> int:
    durum = durum_yukle()
    spark = spark_kur(fail_fast=False)
    try:
        t0 = time.perf_counter()
        grup_v0 = spark.read.format("delta").load(KIRILMA_YOL).groupBy("faz_etiket").count().collect()
        toparlanma_okuma_sn = time.perf_counter() - t0
        etiket_v0 = {str(r["faz_etiket"]): int(r["count"]) for r in grup_v0}
        kurtarilan_satir = sum(etiket_v0.values())
        if kurtarilan_satir != durum.get("v0_satir"):
            raise RuntimeError(f"v0 butunluk kaybi: {kurtarilan_satir} != {durum.get('v0_satir')}")

        t0 = time.perf_counter()
        (
            spark.read.parquet(KOMPAKT_YOL)
            .filter(F.col("tarih") == "2026-11-15")
            .withColumn("faz_etiket", F.lit("v1_toparlanma_sonrasi"))
            .write.format("delta")
            .mode("overwrite")
            .save(KIRILMA_YOL)
        )
        v1_yazma_sn = time.perf_counter() - t0
        v1_satir = spark.read.format("delta").load(KIRILMA_YOL).count()
        gecmis_sayisi = spark.sql(f"DESCRIBE HISTORY delta.`{KIRILMA_YOL}`").count()

        esik_n = spark.read.format("delta").load("s3a://tablolar/iot_esik").count()
        t1_n = spark.read.format("delta").load("s3a://tablolar/iot_t1").count()
        t2_n = spark.read.format("delta").load("s3a://tablolar/iot_t2").count()
        if (esik_n, t1_n, t2_n) != (504, 2352, 39):
            raise RuntimeError(f"Ortak tablo uyusmazligi: esik={esik_n}, t1={t1_n}, t2={t2_n}")

        print(
            f"[FAZ 3 - TOPARLANMA OK] v0 korundu={kurtarilan_satir:,} ({toparlanma_okuma_sn:.3f} sn) | "
            f"v1 yazildi={v1_satir:,} ({v1_yazma_sn:.3f} sn) | history={gecmis_sayisi} | "
            f"ortak tablolar OK (esik={esik_n}, t1={t1_n}, t2={t2_n})",
            flush=True,
        )

        txt = [
            "BSM 461 | Grup B231210065 | Rol A | Z11 Kırılma Deneyi (SeaweedFS S3 Kesintisi & Toparlanma)",
            f"Tarih: {TARIH_ETIKET}",
            f"Hedef tablo: {KIRILMA_YOL} (Delta Lake, 2026-11-15 K-15 kesiti)",
            "S3A fail-fast ayarları (Faz 2): attempts.maximum=1, retry.limit=1, retry.interval=500ms, establish/socket timeout=2 sn",
            "",
            "1. Faz 1 — Kesinti Öncesi Sağlam Temel (v0):",
            f"- v0 yazım süresi   : {durum['v0_yazma_sn']:.3f} sn | Satır: {durum['v0_satir']:,}",
            f"- v0 okuma süresi   : {durum['v0_okuma_sn']:.3f} sn",
            "",
            "2. Faz 2 — Kırılma Enjeksiyonu (docker compose stop s3):",
            f"- Delta OKUMA denemesi: HATA ({durum['kesinti_okuma_sn']:.3f} sn) | {durum['kesinti_okuma_sinif']}",
            f"  Kök neden: {durum['kesinti_okuma_sebep']}",
            f"- Delta YAZMA denemesi: HATA ({durum['kesinti_yazma_sn']:.3f} sn) | {durum['kesinti_yazma_sinif']}",
            f"  Kök neden: {durum['kesinti_yazma_sebep']}",
            "",
            "3. Faz 3 — Toparlanma (docker compose start s3) ve Bütünlük Doğrulaması:",
            f"- SeaweedFS S3 sağlıklı (healthy) olma süresi : {s3_toparlanma_sn:.2f} sn",
            f"- Kesinti sonrası v0 okuma doğrulaması        : {kurtarilan_satir:,} satır ({toparlanma_okuma_sn:.3f} sn) | Etiketler: {etiket_v0}",
            f"- Toparlanma sonrası yeni v1 Delta yazımı     : {v1_satir:,} satır ({v1_yazma_sn:.3f} sn) | DESCRIBE HISTORY sürüm sayısı: {gecmis_sayisi}",
            f"- Ortak üretim Delta tabloları doğrulaması    : iot_esik={esik_n}, iot_t1={t1_n}, iot_t2={t2_n} (sıfır veri kaybı)",
            "",
            "Mühendislik Çıkarımı:",
            "- SeaweedFS S3 katmanı devre dışı kaldığında Spark işleri veri bozulmasına yol açmadan fail-fast hata verip durur; tek düğümlü S3 mimarisi erişilebilirlik açısından tek hata noktasıdır (SPOF).",
            "- Kalıcı Docker volume + Delta _delta_log atomik yazım birleşimi sayesinde S3 geri geldiğinde kesinti öncesi tüm veriler ve ortak tablolar %100 korunur ve iş hattı ek onarım gerektirmeden devam eder.",
        ]
        kanit_yol = pathlib.Path("kanit/z11-kirilma-deney.txt")
        kanit_yol.write_text("\n".join(txt) + "\n", encoding="utf-8")
        print(f"[OK] Kanit yazildi: {kanit_yol}", flush=True)

        csv_ek = [
            [TARIH_ETIKET, "A", "Z11", "k15_z11_s3_kesinti_okuma_hata_suresi", f"{durum['kesinti_okuma_sn']:.3f}", "sn", "1", VERI_BOYUTU, MAKINE, f"docker compose stop s3; {durum['kesinti_okuma_sinif']}"],
            [TARIH_ETIKET, "A", "Z11", "k15_z11_s3_kesinti_yazma_hata_suresi", f"{durum['kesinti_yazma_sn']:.3f}", "sn", "1", VERI_BOYUTU, MAKINE, f"docker compose stop s3; {durum['kesinti_yazma_sinif']}"],
            [TARIH_ETIKET, "A", "Z11", "k15_z11_s3_toparlanma_suresi", f"{s3_toparlanma_sn:.3f}", "sn", "1", "SeaweedFS container", MAKINE, "docker compose start s3 -> healthy suresi"],
            [TARIH_ETIKET, "A", "Z11", "k15_z11_toparlanma_korunan_satir", str(kurtarilan_satir), "satir", "1", VERI_BOYUTU, MAKINE, f"v0 kayipsiz korundu; v1={v1_satir} ({v1_yazma_sn:.3f} sn); esik/t1/t2 OK"],
        ]
        toplam = a_csv_guncelle(csv_ek)
        print(f"[OK] kanit/olcum/A.csv guncellendi (toplam veri satiri: {toplam})", flush=True)
        if DURUM_DOSYA.exists():
            DURUM_DOSYA.unlink()
        return 0
    finally:
        spark.stop()


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--faz", choices=["hazirlik", "kesinti", "toparlanma"], required=True)
    parser.add_argument("--s3-toparlanma-sn", type=float, default=0.0)
    args = parser.parse_args()

    if args.faz == "hazirlik":
        return faz_hazirlik()
    if args.faz == "kesinti":
        return faz_kesinti()
    return faz_toparlanma(args.s3_toparlanma_sn)


if __name__ == "__main__":
    sys.exit(main())