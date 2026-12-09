# -*- coding: utf-8 -*-
"""Rol A — Z11: Depolama Katmanı (SeaweedFS S3) Kesintisi ve Toparlanma Kırılma Deneyi."""
import argparse
import json
import math
import pathlib
import sys
import time
from py4j.protocol import Py4JJavaError
from pyspark.sql import SparkSession, functions as F

KOMPAKT_YOL = "s3a://islenmis/z4_deney/kompakt"
KIRILMA_YOL = "s3a://islenmis/z11_deney/delta_kirilma"
DURUM_DOSYA = pathlib.Path("/tmp/z11_kirilma_durum.json")


def durum_yukle(*, kesinti_gerekli: bool = False) -> dict:
    if not DURUM_DOSYA.exists():
        raise RuntimeError("Once hazirlik fazini calistirin.")
    durum = json.loads(DURUM_DOSYA.read_text(encoding="utf-8"))
    if kesinti_gerekli and not {"kesinti_okuma_sn", "kesinti_yazma_sn"} <= durum.keys():
        raise RuntimeError("Toparlanmadan once kesinti fazi basariyla bitmeli.")
    return durum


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


def hata_ozetle(exc: Py4JJavaError) -> tuple[str, str]:
    baglanti_hatalari = ("UnknownHostException", "ConnectException", "ConnectTimeoutException", "SocketTimeoutException")
    for satir in reversed(str(exc).splitlines()):
        if any(hata in satir for hata in baglanti_hatalari):
            return type(exc).__name__, satir.strip()[:220]
    raise RuntimeError("S3 baglanti kesintisi dogrulanamadi.") from exc


def faz_hazirlik() -> int:
    DURUM_DOSYA.unlink(missing_ok=True)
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
        if v0_satir != 214285:
            raise RuntimeError(f"K-15 gunluk kesiti uyusmuyor: {v0_satir} != 214285")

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
    durum = {anahtar: deger for anahtar, deger in durum_yukle().items() if anahtar.startswith("v0_")}
    durum_kaydet(durum)
    spark = spark_kur(fail_fast=True)
    try:
        print("[FAZ 2] S3 kapaliyken Delta OKUMA deneniyor...", flush=True)
        t0 = time.perf_counter()
        try:
            n = spark.read.format("delta").load(KIRILMA_YOL).count()
        except Py4JJavaError as exc:
            okuma_hata_sn = time.perf_counter() - t0
            okuma_sinif, okuma_sebep = hata_ozetle(exc)
            print(f"[FAZ 2 - OKUMA HATASI YAKALANDI] ({okuma_hata_sn:.3f} sn) {okuma_sinif}: {okuma_sebep}", flush=True)

        else:
            raise RuntimeError(f"S3 okuma basarili oldu ({n} satir). Kesinti dogrulanamadi.")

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
        except Py4JJavaError as exc:
            yazma_hata_sn = time.perf_counter() - t0
            yazma_sinif, yazma_sebep = hata_ozetle(exc)
            print(f"[FAZ 2 - YAZMA HATASI YAKALANDI] ({yazma_hata_sn:.3f} sn) {yazma_sinif}: {yazma_sebep}", flush=True)

        else:
            raise RuntimeError("S3 yazma basarili oldu. Kesinti dogrulanamadi; hazirligi tekrarlayin.")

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


def faz_toparlanma(s3_toparlanma_sn: float | None) -> int:
    durum = durum_yukle(kesinti_gerekli=True)
    spark = spark_kur(fail_fast=False)
    try:
        t0 = time.perf_counter()
        grup_v0 = spark.read.format("delta").load(KIRILMA_YOL).groupBy("faz_etiket").count().collect()
        toparlanma_okuma_sn = time.perf_counter() - t0
        etiket_v0 = {str(r["faz_etiket"]): int(r["count"]) for r in grup_v0}
        kurtarilan_satir = sum(etiket_v0.values())
        if etiket_v0 != {"v0_kesinti_oncesi": durum["v0_satir"]}:
            raise RuntimeError(f"v0 satir sayisi veya faz etiketi uyusmuyor: {etiket_v0}")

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
        if v1_satir != kurtarilan_satir:
            raise RuntimeError(f"Toparlanma sonrasi yazilan satir sayisi uyusmuyor: {v1_satir} != {kurtarilan_satir}")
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

        toparlanma_olcumu = "ölçülmedi" if s3_toparlanma_sn is None else f"{s3_toparlanma_sn:.3f} sn"
        txt = [
            "BSM 461 | Grup B231210065 | Rol A | Z11 Kırılma Deneyi (SeaweedFS S3 Kesintisi & Toparlanma)",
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
            f"- SeaweedFS S3 sağlıklı (healthy) olma süresi : {toparlanma_olcumu}",
            f"- Kesinti sonrası v0 okuma doğrulaması        : {kurtarilan_satir:,} satır ({toparlanma_okuma_sn:.3f} sn) | Etiketler: {etiket_v0}",
            f"- Toparlanma sonrası yeni v1 Delta yazımı     : {v1_satir:,} satır ({v1_yazma_sn:.3f} sn) | DESCRIBE HISTORY sürüm sayısı: {gecmis_sayisi}",
            f"- Ortak Delta tablo satır sayıları           : iot_esik={esik_n}, iot_t1={t1_n}, iot_t2={t2_n}",
        ]
        print("\n".join(txt), flush=True)
        DURUM_DOSYA.unlink()
        return 0
    finally:
        spark.stop()


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--faz", choices=["hazirlik", "kesinti", "toparlanma"], required=True)
    parser.add_argument("--s3-toparlanma-sn", type=float, help="S3 baslangicindan healthy olana kadar olculen sure")
    args = parser.parse_args()
    if args.s3_toparlanma_sn is not None and (
        args.faz != "toparlanma" or not math.isfinite(args.s3_toparlanma_sn) or args.s3_toparlanma_sn <= 0
    ):
        parser.error("--s3-toparlanma-sn yalniz toparlanma fazinda pozitif ve sonlu bir sure olabilir")

    if args.faz == "hazirlik":
        return faz_hazirlik()
    if args.faz == "kesinti":
        return faz_kesinti()
    return faz_toparlanma(args.s3_toparlanma_sn)


if __name__ == "__main__":
    sys.exit(main())
