# -*- coding: utf-8 -*-
"""Rol A — Z5: Spark Optimizasyonu, Yürütme Planı (explain) ve Karşılaştırmalı Ölçüm.

İş Yükü:
  s3a://islenmis/z4_deney/kompakt (3.000.000 satır, Parquet/Zstd, tarih bölümlü)
  JOIN s3a://tablolar/iot_t1 (2.352 satır, Delta Lake) ON (tarih, saat, bolge)
  -> Bölge x Sensör bazında sıcaklık/nem sapması ve kayıt sayısı hesaplaması

Karşılaştırılan 3 Yapılandırma (3'er tekrar, özdeş çıktı doğrulamalı):
  1. baz_sortmerge_200 : shuffle.partitions=200, AQE=false, autoBroadcast=-1 (SortMergeJoin)
  2. varsayilan_spark  : shuffle.partitions=200, AQE=true,  autoBroadcast=10MB (Spark 3.5 varsayılanı)
  3. optimize_rol_a    : shuffle.partitions=16,  AQE=true,  açık broadcast() (Rol A optimize)

Kayıtlar:
  kanit/z5-spark-opt-olcum.txt
  kanit/z5-explain-planlari.txt
  kanit/olcum/A.csv
"""
import argparse
import contextlib
import csv
import io
import pathlib
import sys
import time
from pyspark.sql import SparkSession, functions as F

TARIH_ETIKET = "2026-12-02"
MAKINE = "AMD Ryzen 7 8845HS / 32 GiB RAM"
VERI_BOYUTU = "3000000 olay x 2352 t1 (K-15)"
KOMPAKT_YOL = "s3a://islenmis/z4_deney/kompakt"
T1_YOL = "s3a://tablolar/iot_t1"


def sorgu_olustur(spark: SparkSession, acik_broadcast: bool):
    ham = (
        spark.read.parquet(KOMPAKT_YOL)
        .select("olay_zamani", "sensor_id", "bolge", "sicaklik", "nem", "tarih")
        .filter(F.col("bolge").isNotNull() & F.col("sicaklik").isNotNull() & F.col("nem").isNotNull())
        .withColumn("tarih", F.to_date("tarih"))
        .withColumn("saat", F.hour(F.to_timestamp("olay_zamani")))
        .dropDuplicates(["olay_zamani", "sensor_id", "sicaklik", "nem"])
    )

    t1 = (
        spark.read.format("delta").load(T1_YOL)
        .select(
            F.to_date("tarih").alias("tarih"),
            F.col("saat").cast("int").alias("saat"),
            F.col("bolge"),
            F.col("ort_sicaklik"),
            F.col("ort_nem"),
        )
    )
    sag = F.broadcast(t1) if acik_broadcast else t1

    return (
        ham.join(sag, on=["tarih", "saat", "bolge"], how="inner")
        .withColumn("sicaklik_sapma", F.abs(F.col("sicaklik") - F.col("ort_sicaklik")))
        .withColumn("nem_sapma", F.abs(F.col("nem") - F.col("ort_nem")))
        .groupBy("bolge", "sensor_id")
        .agg(
            F.count("*").alias("olcum_sayisi"),
            F.round(F.avg("sicaklik_sapma"), 4).alias("ort_sicaklik_sapma"),
            F.round(F.avg("nem_sapma"), 4).alias("ort_nem_sapma"),
            F.round(F.max("sicaklik_sapma"), 4).alias("max_sicaklik_sapma"),
        )
    )


def plan_al(df) -> str:
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        df.explain(mode="formatted")
    return buf.getvalue().strip()


def plan_ozet_cikar(plan_metni: str) -> dict:
    # Yalnızca fiziksel plan ağacını (detay bloklarından önceki kısmı) say
    agac_satirlari = []
    for satir in plan_metni.splitlines():
        if satir.startswith("(1) "):
            break
        agac_satirlari.append(satir)

    exchange_sayisi = sum(
        1 for s in agac_satirlari
        if " Exchange " in s or s.strip().endswith("Exchange") or " Exchange(" in s
    )
    broadcast_join = sum(1 for s in agac_satirlari if "BroadcastHashJoin" in s)
    sortmerge_join = sum(1 for s in agac_satirlari if "SortMergeJoin" in s)
    pushed_filter = sum(1 for s in plan_metni.splitlines() if "PushedFilters:" in s)
    return {
        "exchange": exchange_sayisi,
        "broadcast_join": broadcast_join,
        "sortmerge_join": sortmerge_join,
        "pushed_filter": pushed_filter,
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
                if len(satir) >= 4 and satir[2] == "Z5" and satir[3].startswith("k15_z5_opt_"):
                    continue
                korunan.append(satir)

    tum = [baslik] + korunan + yeni_satirlar
    with csv_yol.open("w", encoding="utf-8", newline="") as f:
        csv.writer(f).writerows(tum)
    return len(tum) - 1


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--ui-bekle", type=int, default=0, help="Bitis sonrasi Spark UI (4040) acik tutma suresi (sn)")
    args = parser.parse_args()

    spark = (
        SparkSession.builder
        .appName("rol-a-z5-spark-opt")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    aktif_master = spark.sparkContext.master
    aktif_heap_mib = int(spark._jvm.java.lang.Runtime.getRuntime().maxMemory() / (1024 * 1024))
    print(f"Spark ortami -> master={aktif_master} | JVM max heap={aktif_heap_mib} MiB")

    senaryolar = [
        (
            "baz_sortmerge_200",
            {
                "spark.sql.shuffle.partitions": "200",
                "spark.sql.adaptive.enabled": "false",
                "spark.sql.autoBroadcastJoinThreshold": "-1",
            },
            False,
            "shuffle=200, AQE=false, SortMergeJoin (broadcast kapali)",
        ),
        (
            "varsayilan_spark",
            {
                "spark.sql.shuffle.partitions": "200",
                "spark.sql.adaptive.enabled": "true",
                "spark.sql.autoBroadcastJoinThreshold": "10485760",
            },
            False,
            "shuffle=200, AQE=true, autoBroadcast=10MB (Spark 3.5 varsayilani)",
        ),
        (
            "optimize_rol_a",
            {
                "spark.sql.shuffle.partitions": "16",
                "spark.sql.adaptive.enabled": "true",
                "spark.sql.autoBroadcastJoinThreshold": "10485760",
            },
            True,
            "shuffle=16, AQE=true, acik broadcast(iot_t1) (Rol A optimize)",
        ),
    ]

    try:
        sonuclar: dict[str, list[float]] = {}
        planlar: dict[str, str] = {}
        plan_ozetleri: dict[str, dict] = {}
        ref_imza = None

        for ad, ayarlar, acik_bc, aciklama in senaryolar:
            print(f"\n=== SENARYO: {ad} ({aciklama}) ===")
            for k, v in ayarlar.items():
                spark.conf.set(k, v)

            spark.sparkContext.setJobGroup(ad, f"Z5 Optimizasyon - {ad}")
            df_plan = sorgu_olustur(spark, acik_bc)
            plan_str = plan_al(df_plan)
            planlar[ad] = plan_str
            ozet = plan_ozet_cikar(plan_str)
            plan_ozetleri[ad] = ozet
            print(
                f"Plan ozeti -> BroadcastHashJoin={ozet['broadcast_join']}, "
                f"SortMergeJoin={ozet['sortmerge_join']}, Exchange={ozet['exchange']}, "
                f"PushedFilters={ozet['pushed_filter']}"
            )

            ts: list[float] = []
            for r in range(1, 4):
                spark.catalog.clearCache()
                spark._jvm.java.lang.System.gc()
                spark.sparkContext.setJobDescription(f"{ad} | Tekrar {r}")

                t0 = time.perf_counter()
                satirlar = sorgu_olustur(spark, acik_bc).collect()
                sure = time.perf_counter() - t0

                toplam_olcum = sum(int(x["olcum_sayisi"]) for x in satirlar)
                imza = (len(satirlar), toplam_olcum)
                if ref_imza is None:
                    ref_imza = imza
                elif imza != ref_imza:
                    raise RuntimeError(f"Cikti uyusmazligi ({ad}): {imza} != {ref_imza}")

                ts.append(sure)
                print(f" - {ad:<18} Tekrar {r}: {sure:.3f} sn (grup={imza[0]}, eslesen={imza[1]:,})")

            sonuclar[ad] = ts
            print(f" => {ad:<18} Ortalama: {sum(ts)/3.0:.3f} sn | Medyan: {sorted(ts)[1]:.3f} sn")

        baz_ort = sum(sonuclar["baz_sortmerge_200"]) / 3.0
        var_ort = sum(sonuclar["varsayilan_spark"]) / 3.0
        opt_ort = sum(sonuclar["optimize_rol_a"]) / 3.0

        txt = [
            "BSM 461 | Grup B231210065 | Rol A | Z5 Spark Optimizasyonu ve Yürütme Planı Kanıtı",
            f"Tarih: {TARIH_ETIKET}",
            f"Ortam: master={aktif_master} | JVM max heap={aktif_heap_mib} MiB",
            f"Veri: {KOMPAKT_YOL} (3M) JOIN {T1_YOL} (2.352) | Doğrulanan çıktı: {ref_imza[0]} grup, {ref_imza[1]:,} eşleşen ölçüm",
            "",
            "1. 3 Tekrarlı Yürütme Süreleri (sn):",
            "Senaryo            | Tekrar 1 | Tekrar 2 | Tekrar 3 | Ortalama | Medyan | Baz'a Hız | Varsayılana Hız",
            "-------------------|----------|----------|----------|----------|--------|-----------|----------------",
        ]
        for ad, _, _, _ in senaryolar:
            ts = sonuclar[ad]
            ort = sum(ts) / 3.0
            med = sorted(ts)[1]
            txt.append(
                f"{ad:<18} | {ts[0]:>8.3f} | {ts[1]:>8.3f} | {ts[2]:>8.3f} | "
                f"{ort:>8.3f} | {med:>6.3f} | {baz_ort/ort:>8.2f}x | {var_ort/ort:>14.2f}x"
            )

        txt.extend([
            "",
            "2. Fiziksel Plan Karşılaştırması (explain mode='formatted' ağaç özeti):",
            "Senaryo            | BroadcastHashJoin | SortMergeJoin | Exchange | PushedFilters",
            "-------------------|-------------------|---------------|----------|--------------",
        ])
        for ad, _, _, _ in senaryolar:
            o = plan_ozetleri[ad]
            txt.append(
                f"{ad:<18} | {o['broadcast_join']:>17d} | {o['sortmerge_join']:>13d} | {o['exchange']:>8d} | {o['pushed_filter']:>13d}"
            )
        txt.extend([
            "",
            f"- Rol A optimize vs Baz (SortMergeJoin, 200 partition): {baz_ort/opt_ort:.2f}x hızlanma",
            f"- Rol A optimize vs Spark 3.5 Varsayılan (200 partition): {var_ort/opt_ort:.2f}x hızlanma",
            "- Tam explain çıktıları: kanit/z5-explain-planlari.txt",
        ])

        olcum_yol = pathlib.Path("kanit/z5-spark-opt-olcum.txt")
        olcum_yol.write_text("\n".join(txt) + "\n", encoding="utf-8")
        print(f"\n[OK] Olcum kaniti yazildi: {olcum_yol}")

        explain_blok = [
            "BSM 461 | Grup B231210065 | Rol A | Z5 Fiziksel Yürütme Planları (explain formatted)",
            f"Tarih: {TARIH_ETIKET}",
            "",
        ]
        for ad, _, _, aciklama in senaryolar:
            explain_blok.append("=" * 80)
            explain_blok.append(f"SENARYO: {ad} ({aciklama})")
            explain_blok.append("=" * 80)
            explain_blok.append(planlar[ad])
            explain_blok.append("")
        explain_yol = pathlib.Path("kanit/z5-explain-planlari.txt")
        explain_yol.write_text("\n".join(explain_blok), encoding="utf-8")
        print(f"[OK] Explain planlari yazildi: {explain_yol}")

        csv_ek = []
        for ad, _, _, aciklama in senaryolar:
            for idx, val in enumerate(sonuclar[ad], 1):
                csv_ek.append([
                    TARIH_ETIKET, "A", "Z5", f"k15_z5_opt_{ad}_sure", f"{val:.3f}", "sn", str(idx),
                    VERI_BOYUTU, MAKINE, f"{aciklama} ({aktif_master}, heap={aktif_heap_mib} MiB)",
                ])
        toplam = a_csv_guncelle(csv_ek)
        print(f"[OK] kanit/olcum/A.csv guncellendi (toplam veri satiri: {toplam})")

        if args.ui_bekle > 0:
            print(
                f"\n[SPARK UI] http://localhost:4040 acik. Ekran goruntusu icin {args.ui_bekle} sn bekleniyor...",
                flush=True,
            )
            time.sleep(args.ui_bekle)

        return 0
    except Exception as exc:
        print(f"[HATA] Z5 Spark optimizasyon olcum hatasi: {exc}", file=sys.stderr)
        return 1
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())