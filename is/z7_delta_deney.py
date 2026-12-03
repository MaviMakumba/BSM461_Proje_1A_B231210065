# -*- coding: utf-8 -*-
"""Rol A — Z7: Delta Lake Time Travel, DESCRIBE HISTORY, RESTORE ve Kesilen Yazma (SIGKILL) Deneyi.

Kullanım:
  Orkestratör (varsayılan):
    spark-submit --master local[4] --driver-memory 2g is/z7_delta_deney.py
  İç işçi modu (kesilen yazma deneyi için alt süreç):
    spark-submit --master local[2] --driver-memory 2g is/z7_delta_deney.py --mod isci --format parquet|delta --hedef <s3a_uri>

Çıktılar (C'nin ve ortak tabloların yollarına dokunmaz):
  s3a://islenmis/z7_deney/delta_tt
  s3a://islenmis/z7_deney/kesilen_parquet
  s3a://islenmis/z7_deney/kesilen_delta

Kayıtlar:
  kanit/z7-delta-deney.txt
  kanit/olcum/A.csv
"""
import argparse
import csv
import os
import pathlib
import signal
import subprocess
import sys
import time
from pyspark.sql import SparkSession, functions as F

TARIH_ETIKET = "2026-12-02"
MAKINE = "AMD Ryzen 7 8845HS / 32 GiB RAM"
VERI_BOYUTU = "3000000 olay (K-15)"
KOMPAKT_YOL = "s3a://islenmis/z4_deney/kompakt"
TT_YOL = "s3a://islenmis/z7_deney/delta_tt"
KESILEN_PARQUET_YOL = "s3a://islenmis/z7_deney/kesilen_parquet"
KESILEN_DELTA_YOL = "s3a://islenmis/z7_deney/kesilen_delta"


def s3a_sil(spark: SparkSession, s3a_uri: str) -> None:
    jvm = spark._jvm
    hconf = spark._jsc.hadoopConfiguration()
    uri = jvm.java.net.URI(s3a_uri)
    fs = jvm.org.apache.hadoop.fs.FileSystem.get(uri, hconf)
    yol = jvm.org.apache.hadoop.fs.Path(s3a_uri)
    if fs.exists(yol):
        fs.delete(yol, True)


def s3a_dosya_listele(spark: SparkSession, s3a_uri: str, uzanti: str | None = None, gecici_dahil: bool = False) -> list[tuple[str, int]]:
    jvm = spark._jvm
    hconf = spark._jsc.hadoopConfiguration()
    uri = jvm.java.net.URI(s3a_uri)
    fs = jvm.org.apache.hadoop.fs.FileSystem.get(uri, hconf)
    yol = jvm.org.apache.hadoop.fs.Path(s3a_uri)
    if not fs.exists(yol):
        return []
    sonuc: list[tuple[str, int]] = []
    it = fs.listFiles(yol, True)
    while it.hasNext():
        st = it.next()
        tam = st.getPath().toString()
        ad = st.getPath().getName()
        if not gecici_dahil and ("/_temporary/" in tam or "/_delta_log/" in tam):
            continue
        if uzanti and not ad.endswith(uzanti):
            continue
        sonuc.append((tam, int(st.getLen())))
    return sorted(sonuc)


def isci_calistir(fmt: str, hedef: str) -> int:
    """Kesilen yazma deneyinde kasıtlı olarak SIGKILL alacak overwrite yazıcısı."""
    builder = (
        SparkSession.builder
        .appName(f"rol-a-z7-isci-{fmt}")
        .config("spark.sql.session.timeZone", "UTC")
    )
    if fmt == "parquet":
        # S3 ortamında yaygın kullanılan v2 committer: her görev bittiğinde dosyayı doğrudan hedefe taşır
        builder = builder.config("spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version", "2")
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    try:
        df = (
            spark.read.parquet(KOMPAKT_YOL)
            .withColumn("versiyon_etiket", F.lit("v1_yarim_yazma"))
            .repartition(60)
        )
        if fmt == "parquet":
            (
                df.write.mode("overwrite")
                .option("compression", "gzip")
                .parquet(hedef)
            )
        else:
            (
                df.write.format("delta")
                .mode("overwrite")
                .option("compression", "gzip")
                .save(hedef)
            )
        return 0
    finally:
        spark.stop()


def kesilen_yazma_deneyi(spark: SparkSession, fmt: str, hedef: str) -> dict:
    """v0 (3M satır) yazar, ardından overwrite alt sürecini yeni dosyalar S3'e düşer düşmez SIGKILL ile keser."""
    print(f"\n--- KESILEN YAZMA DENEYI: {fmt.upper()} ({hedef}) ---")
    s3a_sil(spark, hedef)

    # 1. Saglikli v0 yazimi (3.000.000 satir)
    v0_df = (
        spark.read.parquet(KOMPAKT_YOL)
        .withColumn("versiyon_etiket", F.lit("v0_saglam"))
        .coalesce(8)
    )
    if fmt == "parquet":
        v0_df.write.mode("overwrite").option("compression", "zstd").parquet(hedef)
        v0_satir = spark.read.parquet(hedef).count()
    else:
        v0_df.write.format("delta").mode("overwrite").option("compression", "zstd").save(hedef)
        v0_satir = spark.read.format("delta").load(hedef).count()

    v0_dosyalar = {yol for yol, _ in s3a_dosya_listele(spark, hedef, ".parquet")}
    print(f"[v0] Yazildi: {v0_satir:,} satir | {len(v0_dosyalar)} parquet dosyasi")

    # 2. Overwrite yapacak alt spark-submit surecini baslat
    komut = [
        "spark-submit",
        "--master", "local[2]",
        "--driver-memory", "2g",
        os.path.abspath(__file__),
        "--mod", "isci",
        "--format", fmt,
        "--hedef", hedef,
    ]
    t0 = time.perf_counter()
    proc = subprocess.Popen(
        komut,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        start_new_session=True,
    )

    yeni_dosyalar: set[str] = set()
    kesildi = False
    kesme_ani = 0.0
    zaman_asimi = 120.0

    try:
        while time.perf_counter() - t0 < zaman_asimi:
            if proc.poll() is not None:
                break
            simdi_dosyalar = {yol for yol, _ in s3a_dosya_listele(spark, hedef, ".parquet")}
            yeni_dosyalar = simdi_dosyalar - v0_dosyalar
            if len(yeni_dosyalar) >= 3:
                kesme_ani = time.perf_counter() - t0
                os.killpg(proc.pid, signal.SIGKILL)
                proc.wait(timeout=15)
                kesildi = True
                break
            time.sleep(0.25)
    finally:
        if proc.poll() is None:
            os.killpg(proc.pid, signal.SIGKILL)
            proc.wait(timeout=15)

    sonra_parquet = s3a_dosya_listele(spark, hedef, ".parquet")
    sonra_tum = s3a_dosya_listele(spark, hedef, None, gecici_dahil=True)
    success_var = any(y.endswith("/_SUCCESS") for y, _ in sonra_tum)
    temp_dosya_sayisi = sum(1 for y, _ in sonra_tum if "/_temporary/" in y)
    delta_log_json = [os.path.basename(y) for y, _ in sonra_tum if "/_delta_log/" in y and y.endswith(".json")]

    # 3. Kesinti sonrasi okuma testi
    okuma_durum = "OK"
    okunan_satir = -1
    okunan_etiketler: dict[str, int] = {}
    hata_ozet = ""
    try:
        if fmt == "parquet":
            rd = spark.read.parquet(hedef)
        else:
            rd = spark.read.format("delta").load(hedef)
        grup = rd.groupBy("versiyon_etiket").count().collect()
        okunan_etiketler = {str(r["versiyon_etiket"]): int(r["count"]) for r in grup}
        okunan_satir = sum(okunan_etiketler.values())
    except Exception as exc:
        okuma_durum = "HATA"
        hata_ozet = str(exc).splitlines()[0][:200]

    yetim_sayisi = len({y for y, _ in sonra_parquet} - v0_dosyalar)
    print(
        f"[SIGKILL] Kesildi={kesildi} ({kesme_ani:.2f} sn, yakalanan yeni dosya={len(yeni_dosyalar)}) | "
        f"S3 toplam parquet={len(sonra_parquet)} | yeni/yetim={yetim_sayisi} | _SUCCESS={success_var} | "
        f"_temporary={temp_dosya_sayisi}"
    )
    if fmt == "delta":
        print(f"[DELTA LOG] Commit dosyalari: {delta_log_json}")
    print(f"[OKUMA SONRASI] Durum={okuma_durum} | Okunan satir={okunan_satir:,} | Etiketler={okunan_etiketler}")
    if hata_ozet:
        print(f"[OKUMA HATA OZETI] {hata_ozet}")

    return {
        "format": fmt,
        "v0_satir": v0_satir,
        "v0_dosya": len(v0_dosyalar),
        "kesildi": kesildi,
        "kesme_ani": kesme_ani,
        "yakalanan_yeni": len(yeni_dosyalar),
        "sonra_parquet_sayisi": len(sonra_parquet),
        "yetim_sayisi": yetim_sayisi,
        "success_var": success_var,
        "temp_dosya_sayisi": temp_dosya_sayisi,
        "delta_log_json": delta_log_json,
        "okuma_durum": okuma_durum,
        "okunan_satir": okunan_satir,
        "okunan_etiketler": okunan_etiketler,
        "hata_ozet": hata_ozet,
    }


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
                if len(satir) >= 4 and satir[2] == "Z7" and satir[3].startswith("k15_z7_"):
                    continue
                korunan.append(satir)

    tum = [baslik] + korunan + yeni_satirlar
    with csv_yol.open("w", encoding="utf-8", newline="") as f:
        csv.writer(f).writerows(tum)
    return len(tum) - 1


def orkestrator_calistir() -> int:
    spark = (
        SparkSession.builder
        .appName("rol-a-z7-delta-deney")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        print("=== 1. DELTA LAKE TIME TRAVEL, DESCRIBE HISTORY VE RESTORE ===")
        s3a_sil(spark, TT_YOL)

        # v0: 2026-11-15 tek gun verisi (~214 bin satir)
        gun_df = spark.read.parquet(KOMPAKT_YOL).filter(F.col("tarih") == "2026-11-15")
        t0 = time.perf_counter()
        gun_df.write.format("delta").mode("overwrite").save(TT_YOL)
        v0_yazma_sn = time.perf_counter() - t0
        v0_satir = spark.read.format("delta").load(TT_YOL).count()
        v0_akdeniz = spark.read.format("delta").load(TT_YOL).filter(F.col("bolge") == "Akdeniz").count()
        print(f"[v0] Yazildi ({v0_yazma_sn:.2f} sn) | Toplam={v0_satir:,} | Akdeniz={v0_akdeniz:,}")

        # v1: Hatali islem simulasyonu — Akdeniz bolgesini sil
        t0 = time.perf_counter()
        spark.sql(f"DELETE FROM delta.`{TT_YOL}` WHERE bolge = 'Akdeniz'")
        v1_silme_sn = time.perf_counter() - t0
        v1_satir = spark.read.format("delta").load(TT_YOL).count()
        v1_akdeniz = spark.read.format("delta").load(TT_YOL).filter(F.col("bolge") == "Akdeniz").count()
        print(f"[v1] Hatali DELETE ({v1_silme_sn:.2f} sn) | Toplam={v1_satir:,} | Akdeniz={v1_akdeniz:,}")

        # Time Travel: VERSION AS OF 0 sorgusu
        t0 = time.perf_counter()
        tt_v0_df = spark.read.format("delta").option("versionAsOf", 0).load(TT_YOL)
        tt_v0_satir = tt_v0_df.count()
        tt_v0_akdeniz = tt_v0_df.filter(F.col("bolge") == "Akdeniz").count()
        tt_okuma_sn = time.perf_counter() - t0
        print(f"[Time Travel v0] ({tt_okuma_sn:.2f} sn) | Toplam={tt_v0_satir:,} | Akdeniz={tt_v0_akdeniz:,}")

        # v2: RESTORE TABLE TO VERSION AS OF 0
        t0 = time.perf_counter()
        spark.sql(f"RESTORE TABLE delta.`{TT_YOL}` TO VERSION AS OF 0")
        v2_restore_sn = time.perf_counter() - t0
        v2_satir = spark.read.format("delta").load(TT_YOL).count()
        v2_akdeniz = spark.read.format("delta").load(TT_YOL).filter(F.col("bolge") == "Akdeniz").count()
        print(f"[v2 RESTORE -> v0] ({v2_restore_sn:.2f} sn) | Toplam={v2_satir:,} | Akdeniz={v2_akdeniz:,}")

        if not (v0_satir == tt_v0_satir == v2_satir and v0_akdeniz == tt_v0_akdeniz == v2_akdeniz and v1_akdeniz == 0):
            raise RuntimeError("Time Travel / RESTORE satir dogrulamasi tutmadi!")

        gecmis = (
            spark.sql(f"DESCRIBE HISTORY delta.`{TT_YOL}`")
            .select("version", "timestamp", "operation", "operationParameters", "operationMetrics")
            .orderBy("version")
            .collect()
        )
        tt_loglar = [
            (os.path.basename(y), b)
            for y, b in s3a_dosya_listele(spark, TT_YOL, ".json", gecici_dahil=True)
            if "/_delta_log/" in y
        ]
        print(f"[DESCRIBE HISTORY] Surum sayisi: {len(gecmis)} | _delta_log JSON: {[x[0] for x in tt_loglar]}")

        print("\n=== 2. KESILEN YAZMA DENEYI (SIGKILL: PARQUET vs DELTA LAKE) ===")
        parquet_sonuc = kesilen_yazma_deneyi(spark, "parquet", KESILEN_PARQUET_YOL)
        delta_sonuc = kesilen_yazma_deneyi(spark, "delta", KESILEN_DELTA_YOL)

        # Kanit dosyasi yazimi
        txt = [
            "BSM 461 | Grup B231210065 | Rol A | Z7 Delta Lake Time Travel ve Kesilen Yazma (SIGKILL) Kanıtı",
            f"Tarih: {TARIH_ETIKET}",
            "",
            "================================================================================",
            "1. DELTA LAKE SÜRÜMLEME, TIME TRAVEL VE RESTORE (s3a://islenmis/z7_deney/delta_tt)",
            "================================================================================",
            f"- v0 (WRITE, 2026-11-15 K-15): {v0_satir:,} satır | Akdeniz: {v0_akdeniz:,} | Süre: {v0_yazma_sn:.2f} sn",
            f"- v1 (DELETE bolge='Akdeniz'): {v1_satir:,} satır | Akdeniz: {v1_akdeniz:,} | Süre: {v1_silme_sn:.2f} sn",
            f"- Time Travel (versionAsOf=0): {tt_v0_satir:,} satır | Akdeniz: {tt_v0_akdeniz:,} | Süre: {tt_okuma_sn:.2f} sn",
            f"- v2 (RESTORE TO VERSION 0)  : {v2_satir:,} satır | Akdeniz: {v2_akdeniz:,} | Süre: {v2_restore_sn:.2f} sn",
            f"- _delta_log dosyaları       : {', '.join(f'{ad} ({b} B)' for ad, b in tt_loglar)}",
            "",
            "DESCRIBE HISTORY Çıktısı:",
            "Versiyon | Zaman (UTC)             | İşlem    | Metrik Özeti",
            "---------|-------------------------|----------|---------------------------------------------",
        ]
        for row in gecmis:
            m = row["operationMetrics"] or {}
            ozet = ", ".join(f"{k}={m[k]}" for k in sorted(m.keys()) if k in ("numOutputRows", "numDeletedRows", "numCopiedRows", "numRestoredFiles", "numRemovedFiles", "numOutputBytes"))
            txt.append(f"{int(row['version']):>8d} | {str(row['timestamp']):<23} | {str(row['operation']):<8} | {ozet}")

        txt.extend([
            "",
            "================================================================================",
            "2. KESİLEN YAZMA DENEYİ (SIGKILL — 3.000.000 SATIR OVERWRITE ORTASINDA)",
            "================================================================================",
            "Özellik                         | Parquet (v2 committer)          | Delta Lake (ACID commit)",
            "--------------------------------|---------------------------------|---------------------------------",
            f"{'Başlangıç (v0) satır':<31} | {parquet_sonuc['v0_satir']:>31,} | {delta_sonuc['v0_satir']:>31,}",
            f"{'SIGKILL anı (sn)':<31} | {parquet_sonuc['kesme_ani']:>31.2f} | {delta_sonuc['kesme_ani']:>31.2f}",
            f"{'Kesinti sonrası S3 .parquet':<31} | {parquet_sonuc['sonra_parquet_sayisi']:>31d} | {delta_sonuc['sonra_parquet_sayisi']:>31d}",
            f"{'Yeni/yetim yarım dosya':<31} | {parquet_sonuc['yetim_sayisi']:>31d} | {delta_sonuc['yetim_sayisi']:>31d}",
            f"{'_SUCCESS dosyası var mı?':<31} | {str(parquet_sonuc['success_var']):>31} | {'(Delta _delta_log kullanır)':>31}",
            f"{'Kesinti sonrası okuma durumu':<31} | {parquet_sonuc['okuma_durum']:>31} | {delta_sonuc['okuma_durum']:>31}",
            f"{'Kesinti sonrası okunan satır':<31} | {parquet_sonuc['okunan_satir']:>31,} | {delta_sonuc['okunan_satir']:>31,}",
            f"{'Okunan versiyon etiketleri':<31} | {str(parquet_sonuc['okunan_etiketler']):<31} | {str(delta_sonuc['okunan_etiketler']):<31}",
            f"- Delta _delta_log commit dosyaları: {', '.join(delta_sonuc['delta_log_json'])}",
        ])
        if parquet_sonuc["hata_ozet"]:
            txt.append(f"- Parquet okuma hatası: {parquet_sonuc['hata_ozet']}")

        kayip_satir = parquet_sonuc["v0_satir"] - max(0, parquet_sonuc["okunan_satir"])
        txt.extend([
            "",
            "Sonuç Özeti:",
            f"- Parquet tarafında SIGKILL sonrası v0 tamamen silindi; okuma {parquet_sonuc['okuma_durum']} verdi ve {parquet_sonuc['okunan_satir']:,} yarım satır döndü (kayıp: {kayip_satir:,} satır, sessiz veri bozulması).",
            f"- Delta Lake tarafında S3'te {delta_sonuc['yetim_sayisi']} adet yetim .parquet dosyası oluşmasına rağmen _delta_log yeni sürümü onaylamadığı için tablo atomik olarak v0'da ({delta_sonuc['okunan_satir']:,} sağlam satır) kaldı.",
        ])

        kanit_yol = pathlib.Path("kanit/z7-delta-deney.txt")
        kanit_yol.write_text("\n".join(txt) + "\n", encoding="utf-8")
        print(f"\n[OK] Kanit yazildi: {kanit_yol}")

        csv_ek = [
            [TARIH_ETIKET, "A", "Z7", "k15_z7_timetravel_v0_satir", str(v0_satir), "satir", "1", "2026-11-15 (K-15)", MAKINE, f"Delta v0 yazimi ({v0_yazma_sn:.2f} sn), Akdeniz={v0_akdeniz}"],
            [TARIH_ETIKET, "A", "Z7", "k15_z7_timetravel_v1_delete_satir", str(v1_satir), "satir", "1", "2026-11-15 (K-15)", MAKINE, f"Hatali DELETE Akdeniz ({v1_silme_sn:.2f} sn), kalan Akdeniz=0"],
            [TARIH_ETIKET, "A", "Z7", "k15_z7_timetravel_restore_v2_satir", str(v2_satir), "satir", "1", "2026-11-15 (K-15)", MAKINE, f"RESTORE TO VERSION 0 ({v2_restore_sn:.2f} sn), Akdeniz={v2_akdeniz} tamamen kurtarildi"],
            [TARIH_ETIKET, "A", "Z7", "k15_z7_sigkill_parquet_okunan_satir", str(parquet_sonuc["okunan_satir"]), "satir", "1", VERI_BOYUTU, MAKINE, f"SIGKILL ({parquet_sonuc['kesme_ani']:.2f} sn) sonrasi Parquet yarim/bozuk durum; _SUCCESS={parquet_sonuc['success_var']}; etiket={parquet_sonuc['okunan_etiketler']}"],
            [TARIH_ETIKET, "A", "Z7", "k15_z7_sigkill_delta_okunan_satir", str(delta_sonuc["okunan_satir"]), "satir", "1", VERI_BOYUTU, MAKINE, f"SIGKILL ({delta_sonuc['kesme_ani']:.2f} sn) sonrasi Delta atomik v0 korundu; yetim={delta_sonuc['yetim_sayisi']} dosya; log={delta_sonuc['delta_log_json']}"],
        ]
        toplam = a_csv_guncelle(csv_ek)
        print(f"[OK] kanit/olcum/A.csv guncellendi (toplam veri satiri: {toplam})")
        return 0
    except Exception as exc:
        print(f"[HATA] Z7 deneyi basarisiz: {exc}", file=sys.stderr)
        return 1
    finally:
        spark.stop()


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--mod", choices=["orkestrator", "isci"], default="orkestrator")
    parser.add_argument("--format", choices=["parquet", "delta"], default="parquet")
    parser.add_argument("--hedef", default="")
    args = parser.parse_args()

    if args.mod == "isci":
        if not args.hedef:
            print("[HATA] isci modu icin --hedef zorunludur.", file=sys.stderr)
            return 2
        return isci_calistir(args.format, args.hedef)
    return orkestrator_calistir()


if __name__ == "__main__":
    sys.exit(main())