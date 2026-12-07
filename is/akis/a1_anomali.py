# -*- coding: utf-8 -*-
"""A1 — Son 10 dakikada normal dışına çıkan sensör (B3 prototipi + gecikme ölçümü).

İki yol (K-09b'de karşılaştırılıyor):
  anlik   : Her ölçüm geldiği mikro-yığında eşik tablosuyla karşılaştırılır (durumsuz filtre, watermark yok).
            Uyarı süresi ≈ trigger aralığı + yığın süresi. Geç gelen ölçüm de işaretlenir (geç ama kaybolmaz).
  pencere : 10 dk'lık sabit pencerede sensör başına anomali sayısı + en büyük sapma; watermark ile kesinleşir (append).
            Satır ancak pencere bitip watermark geçince çıkar → kesin ama geç.
  oran    : (K-09b/c/e, VARSAYILAN) 1 dk KAYAN pencerede (10 s adım) sensörün sıçrama oranı > %1 VE en az 15 sıçrama → normal dışı.
            update kipi, her yığında güncellenir. (K-09e, 28 Kas: 10 dk sabit pencere pencere sonunda 5 s'yi aşıyordu, başında oynaktı.)
            Aynı sensör için ⚠ 10 dk'lık rapor penceresinde bir kez basılır (kayan pencereler üst üste biner).
Kurallar: K-04 earliest · K-09a eşik (bölge × saat, medyan ± 5 × dss) · bölge mesajdan değil sensorler.csv'den alınır
(mesajlarda bölge eksik olabiliyor, B1/B3) · sensor_id'siz kayıt atılır.
K-12 (Eren, 30 Kas): birebir tekrarlar ham mesajın özetiyle (xxhash64(value) + olay_zamani) ayıklanır, durum watermark (2,5 dk, K-13) kadar.
(sensor_id, olay_zamani) anahtar OLAMAZ: k11a-merge verisinde 128.146 gerçek ölçümü (%11) atardı. Tekrar çiftleri ardışık ofsette, ≤ 1 ms arayla.
K-13 (Eren, 3 Ara): watermark 2,5 dk. Aynı 15 dk kayıt (geç oranı 0,3) farklı W ile yeniden oynatıldı (--oynat-hiz): 2 dk'da uyarı sorgusu
ölçümlerin %0,265'ini attı (sınırda pay yok), 2,5 dk'da iki sorguda kayıp 0. Update kipinde W uyarıyı geciktirmez, yalnız durum belleğini büyütür.

B5 / K-11 — Delta çıktısı (oran kipi): s3a://tablolar/akis_iot_a1, satır = 10 dk rapor penceresi × sensör, anahtar
(pencere_bas, anahtar). K-11b (Eren, 30 Kas) — satır İKİ şey taşır, iki ayrı sorgudan gelir:
  alarm sorgusu (1 dk kayan pencere, K-09e) → esik_asildi + en_kotu_dk_* : o 10 dk'nın EN KÖTÜ 1 dk'sı (alarmlı pencere
                  varsa onlar arasından, yoksa en yüksek oranlı). esik_asildi bir kez doğru olunca doğru kalır.
  sayım sorgusu (10 dk sabit pencere)   → deger (10 dk'daki sıçrama oranı, %) + olcum_sayisi + anomali_sayisi (10 dk toplamı).
  Neden ikisi: k11b ölçümünde en kötü dakika tek başına sağlam satırların %24'ünde %1'in üstünü gösterdi (alarm yokken);
  10 dk toplamı sağlamda en çok %0,56, alarmda en az %5,08 → pano doğru okunur, alarmın nedeni de satırda kalır.
  İki sorgunun yazması aynı sürücüde bir kilitle sıraya girer (aynı Delta tablosuna eşzamanlı MERGE çakışmasın).
  K-11a (Eren, 30 Kas) — HIZLI YOL / KAYIT YOLU: uyarı veren `alarm` sorgusu (2 s) tabloya YAZMAZ; tabloya `alarm_tablo` (aynı 1 dk
  kayan pencere) ve `sayim` sorguları --tablo-trigger (30 s) aralıkla yazar. Ölçüm (k11a): her 2 s yığında Delta'ya yazınca yığın
  1,2 s'den 16–17 s'ye çıktı (%100'ü 2 s'yi aştı) → uyarı 5 s'yi tutamaz. Pano en çok ~30 s eski; uyarı etkilenmez.
  --sink merge  : "varsa güncelle, yoksa ekle".
  --sink append : her yığındaki güncel satırlar eklenir (aynı anahtar için çok satır, eksik sütunlar boş; okuyan birleştirmeli).
  --sink yok    : yazma yok (B3/B4 hâli; K-11a karşılaştırması için).
  Checkpoint varsayılan s3a://islenmis/_checkpoint/iot/a1-oran (kalıcı, ORTAK.md §6.2); --checkpoint gecici → /tmp (deneyler).
  Okuyan taraf Delta'yı delta_scan ile okumalı (düz Parquet okuma eski sürüm dosyalarını da getirir, K-11 notu).

Çalıştırma:
  docker compose exec spark spark-submit is/akis/a1_anomali.py --mod ikisi --trigger 2
  Ölçüm kipi: --olcum kanit/b3/gecikme.csv  (her yığın için gecikme istatistiği CSV'ye eklenir)
"""
import argparse
import csv
import os
import threading
import time

from pyspark.sql import SparkSession, functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--mod", default="oran", choices=["oran", "anlik", "pencere", "ikisi"],
                help="oran = K-09b kararı; anlik/pencere/ikisi = B3 karşılaştırma deneyleri")
ap.add_argument("--oran-esik", type=float, default=1.0, help="K-09b: pencerede sıçrama oranı (%%) eşiği")
ap.add_argument("--min-sicrama", type=int, default=15, help="K-09c/e: pencerede en az bu kadar sıçrama (sağlam sensörlerde 60 s'de en çok 10 görüldü)")
ap.add_argument("--ham-kayit", default=None, help="oran kipi: her yığında güncellenen bütün pencere satırları (analiz için) CSV")
ap.add_argument("--uyari-kayit", default=None, help="oran kipi: her YENİ ⚠ uyarısı (t_bitti dahil) CSV — K-09d tespit süresi")
ap.add_argument("--trigger", type=float, default=2.0, help="mikro-yığın aralığı, saniye (K-08)")
ap.add_argument("--esik", default="s3a://tablolar/iot_esik",
                help="K-09a eşik tablosu: A'nın Delta tablosu (30 Kas: stub ile 504/504 birebir). .parquet ile biterse düz Parquet (stub)")
ap.add_argument("--k", type=float, default=5.0)
ap.add_argument("--pencere", default="1 minute", help="oran kipi pencere uzunluğu (K-09e); anlik/pencere deneyleri 10 minutes ile koşmuştu")
ap.add_argument("--kayma", default="10 seconds", help="oran kipi pencere adımı (K-09e); boş verilirse sabit pencere")
ap.add_argument("--watermark", default="150 seconds", help="K-13 (Eren, 3 Ara): 2,5 dk — en büyük gecikme 2 dk + 30 s pay")
ap.add_argument("--olcum", default=None, help="gecikme ölçümlerinin ekleneceği CSV (repo köküne göre)")
ap.add_argument("--etiket", default="")
ap.add_argument("--sure", type=int, default=0, help="hazır olduktan sonra kaç saniye çalışsın (0 = sonsuz)")
ap.add_argument("--dur-dosyasi", default=None, help="bu dosya oluşunca iş temiz kapanır (deney betikleri; --sure ile)")
ap.add_argument("--hazir-dosyasi", default=None, help="iş veri beklemeye başlayınca oluşturulur (deney betiği için)")
ap.add_argument("--sink", default="merge", choices=["merge", "append", "yok"], help="K-11a: Delta'ya yazma biçimi (oran kipi)")
ap.add_argument("--tablo", default="s3a://tablolar/akis_iot_a1", help="K-11: A1 Delta tablosu")
ap.add_argument("--checkpoint", default="s3a://islenmis/_checkpoint/iot/a1-oran",
                help="kalıcı checkpoint; 'gecici' → /tmp altında her koşuya yeni (B3/B4 deneyleri gibi)")
ap.add_argument("--ilerleme-kayit", default=None, help="iş bitince her yığının süreleri (Spark recentProgress) bu CSV'ye (K-11a)")
ap.add_argument("--tekrar", default="parmak", choices=["parmak", "yok"],
                help="K-12: birebir tekrar ayıklama — ham mesajın xxhash64 özeti + olay_zamani (watermark kadar hatırlanır) | yok")
ap.add_argument("--uyari-tekrar", default=None, choices=["ayni", "yok"],
                help="B8 / K-19 (Eren, 4 Ara): uyarı (alarm) sorgusunda tekrar ayıklama · yok = uyarı yolunda ayıklama yok (CANLI VARSAYILAN; "
                     "tablo yolu ve sayım ayıklamaya devam eder) | ayni = --tekrar ile aynı (yeniden oynatma varsayılanı, K-13/K-14 ile karşılaştırılabilir). "
                     "Ölçüm k19b ↔ k19e (3.695/s): 2 s'yi aşan uyarı yığını %41,2 → %8,4, en kötü tespit 5,74 → 4,30 s")
ap.add_argument("--tablo-trigger", type=float, default=30.0, help="K-11a: kayıt yolu (tabloya yazan sorgular) kaç saniyede bir")
ap.add_argument("--oynat-hiz", type=int, default=0,
                help="K-13 deneyi: Kafka'daki kaydı yeniden oynat (0 = canlı). Yığın = bu hız × sorgunun trigger'ı kadar mesaj; veri bitince iş kapanır")
ap.add_argument("--oynat-sorgu", default="sayim", choices=["sayim", "alarm", "tablo", "hepsi"],
                help="oynatmada çalışan sorgu(lar): sayim (tablo, --tablo-trigger boyunda yığın) | alarm (uyarı, --trigger boyunda) | "
                     "tablo = alarm_tablo + sayim | hepsi = alarm + alarm_tablo + sayim (B7; ikisinde de yığın --tablo-trigger boyunda)")
ap.add_argument("--durum-kayit", default=None,
                help="K-13: iş bitince her yığının watermark'ı, durum satırı/belleği ve watermark yüzünden atılan satırları bu CSV'ye")
ap.add_argument("--append-koruma", default="txn", choices=["txn", "yok"],
                help="B7: --sink append'te Delta txnAppId/txnVersion koruması (aynı yığın ikinci kez eklenmez) | yok = karşıt deney")
ap.add_argument("--oldur-yazinca", default=None,
                help="B7 deneyi: 'sorgu:yığın' — o yığının tablo yazması BİTİNCE (checkpoint işlenmeden) süreç kill -9 ile ölür; bir kez")
ap.add_argument("--yeniden-s", type=float, default=5.0, help="B8 / K-17: düşen sorgu kaç s sonra aynı checkpoint'ten yeniden başlatılsın")
ap.add_argument("--yazma-isareti", default="var", choices=["var", "yok"],
                help="B7 '✎ yazma başladı/bitti' satırları (b7_k14_deneyi.sh bunlara bakar); canlı gösterimde 'yok' (B9)")
ap.add_argument("--oldur-isaret", default=None, help="B7: --oldur-yazinca tetiklenince oluşturulan dosya (varsa kanca bir daha çalışmaz)")
a = ap.parse_args()

spark = (SparkSession.builder.appName(f"a1-{a.mod}")
         .config("spark.sql.session.timeZone", "UTC")  # saat = UTC; eşik tablosuyla aynı (K-09a)
         .config("spark.sql.streaming.numRecentProgressUpdates", "2000")   # K-11a: koşu boyunca bütün yığınların süresi
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

SEMA = "olay_zamani STRING, sensor_id STRING, bolge STRING, sicaklik DOUBLE, nem DOUBLE, titresim DOUBLE"
sensor = spark.read.option("header", True).csv("s3a://ham/boyut/iot/sensorler.csv").select("sensor_id", "bolge")
esik = spark.read.parquet(a.esik) if a.esik.endswith(".parquet") else spark.read.format("delta").load(a.esik)

ham = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", "kafka:29092")
       .option("subscribe", "sensorler").option("startingOffsets", "earliest"))          # K-04
if a.oynat_hiz:                      # K-13: canlıdaki yığın boyunu taklit et (watermark her yığından sonra ilerler)
    ham = ham.option("maxOffsetsPerTrigger", int(a.oynat_hiz * (a.trigger if a.oynat_sorgu == "alarm" else a.tablo_trigger)))
ham = ham.load()

olay = (ham.select(F.from_json(F.col("value").cast("string"), SEMA).alias("o"), F.col("timestamp").alias("kafka_zamani"),
                  F.xxhash64("value").alias("parmak_izi"))       # K-12: ham mesajın 8 baytlık özeti (bütün alanlar)
        .select("o.olay_zamani", "o.sensor_id", "o.sicaklik", "o.nem", "o.titresim", "kafka_zamani", "parmak_izi")
        .where(F.col("sensor_id").isNotNull())
        .withColumn("olay_zamani", F.to_timestamp("olay_zamani"))
        .join(F.broadcast(sensor), "sensor_id")                       # bölge boyut tablosundan
        .withColumn("saat", F.hour("olay_zamani")))

uzun = (olay.select("*", F.expr("stack(3, 'sicaklik', sicaklik, 'nem', nem, 'titresim', titresim) AS (olcu, deger)"))
        .where(F.col("deger").isNotNull())
        .join(F.broadcast(esik), ["bolge", "saat", "olcu"])
        .withColumn("sapma", F.abs(F.col("deger") - F.col("medyan")) / F.col("dss"))
        .withColumn("anomali", F.col("sapma") > a.k))


def olcum_yaz(satir):
    if not a.olcum:
        return
    yol = os.path.join("/kit", a.olcum)
    yeni = not os.path.exists(yol)
    with open(yol, "a", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(satir))
        if yeni:
            w.writeheader()
        w.writerow(satir)


def anlik_yigin(df, yigin_id):
    df = df.persist()
    t_islem_bitti = None
    st = df.agg(F.count("*").alias("n"),
                F.min("kafka_zamani").alias("k_min"), F.max("kafka_zamani").alias("k_max"),
                F.max(F.col("kafka_zamani").cast("double") - F.col("olay_zamani").cast("double")).alias("en_gec_olay_s")).first()
    if st["n"]:
        df.select("olay_zamani", "sensor_id", "bolge", "olcu", "deger", F.round("sapma", 1).alias("kat")).show(3, truncate=False)
    t_islem_bitti = time.time()
    if st["n"]:
        k_min, k_max = st["k_min"].timestamp(), st["k_max"].timestamp()
        olcum_yaz(dict(etiket=a.etiket, yol="anlik", trigger_s=a.trigger, yigin=yigin_id, uyari=st["n"],
                       gecikme_en_kucuk_s=round(t_islem_bitti - k_max, 3),   # yığına en son giren olay
                       gecikme_en_buyuk_s=round(t_islem_bitti - k_min, 3),   # yığına en erken giren olay
                       olay_aninda_en_buyuk_s=round(st["en_gec_olay_s"] + (t_islem_bitti - k_max), 3), zaman=round(t_islem_bitti, 3)))
    df.unpersist()


def pencere_yigin(df, yigin_id):
    df = df.persist()
    n = df.count()
    t_islem_bitti = time.time()
    if n:
        df.orderBy(F.desc("anomali_sayisi")).show(3, truncate=False)
        st = df.where("esik_asildi").agg(F.count("*").alias("m"), F.min("ilk_anomali_kafka").alias("ilk"),
                                         F.max("ilk_anomali_kafka").alias("son")).first()
        olcum_yaz(dict(etiket=a.etiket, yol="pencere", trigger_s=a.trigger, yigin=yigin_id, uyari=st["m"] or 0,
                       gecikme_en_kucuk_s=round(t_islem_bitti - st["son"].timestamp(), 3) if st["m"] else "",
                       gecikme_en_buyuk_s=round(t_islem_bitti - st["ilk"].timestamp(), 3) if st["m"] else "",
                       olay_aninda_en_buyuk_s="", zaman=round(t_islem_bitti, 3)))
    df.unpersist()


# ── K-09b: 10 dk pencerede sensörün sıçrama ORANI (ölçüm = bir mesaj; herhangi bir ölçü eşiği aşarsa sıçrama) ──
esik_genis = (esik.groupBy("bolge", "saat").pivot("olcu", ["sicaklik", "nem", "titresim"])
              .agg(F.first("medyan").alias("m"), F.first("dss").alias("d")))


def asti(olcu):
    return F.coalesce(F.abs(F.col(olcu) - F.col(f"{olcu}_m")) > a.k * F.col(f"{olcu}_d"), F.lit(False))


isaretli = (olay.join(F.broadcast(esik_genis), ["bolge", "saat"])
            # üç ölçüsü de boş mesaj karşılaştırılamaz → paydaya girmesin (oranı yapay düşürmesin); kirli kayıt (Z10)
            .where(F.col("sicaklik").isNotNull() | F.col("nem").isNotNull() | F.col("titresim").isNotNull())
            .withColumn("anomali", asti("sicaklik") | asti("nem") | asti("titresim"))
            .withWatermark("olay_zamani", a.watermark))
isaretli_ham = isaretli               # K-19: ayıklanmamış hâl (yalnız --uyari-tekrar yok ise uyarı sorgusu kullanır)
if a.tekrar == "parmak":             # K-12 (Eren, 30 Kas): birebir tekrar = aynı ham mesaj. Durum watermark kadar tutulur, sonra silinir.
    isaretli = isaretli.dropDuplicates(["parmak_izi", "olay_zamani"])


def oran_tanimi(kaynak):
    return (kaynak
        .groupBy(F.window("olay_zamani", a.pencere, a.kayma) if a.kayma else F.window("olay_zamani", a.pencere), "sensor_id", "bolge")
        .agg(F.count("*").alias("olcum_sayisi"), F.sum(F.col("anomali").cast("int")).alias("anomali_sayisi"),
             F.max("kafka_zamani").alias("son_kafka"))
        .select(F.col("window.start").alias("pencere_bas"), F.col("window.end").alias("pencere_bit"),
                F.col("sensor_id").alias("anahtar"), "bolge",
                F.round(100 * F.col("anomali_sayisi") / F.col("olcum_sayisi"), 3).alias("deger"),          # oran, %
                ((100 * F.col("anomali_sayisi") / F.col("olcum_sayisi") > a.oran_esik)
                 & (F.col("anomali_sayisi") >= a.min_sicrama)).alias("esik_asildi"),             # K-09c
                "olcum_sayisi", "anomali_sayisi", "son_kafka"))


if a.uyari_tekrar is None:           # K-19: canlıda "yok", yeniden oynatmada "ayni" (B6/B7 deneyleriyle karşılaştırılabilirlik)
    a.uyari_tekrar = "ayni" if a.oynat_hiz else "yok"
oran = oran_tanimi(isaretli)
oran_uyari = oran_tanimi(isaretli_ham) if a.uyari_tekrar == "yok" else oran    # K-19
if a.uyari_tekrar == "yok":          # güvenlik bedeli (otomatik inceleme, 4 Ara; K-19'da yazılı): birebir tekrar edilen anormal mesaj uyarı
    # yolunda sıçrama sayısını şişirir. Kafka'ya yazabilen biri 15 FARKLI sahte mesajı da basabilir → asıl kontrol Kafka yazma yetkisi.
    print("ℹ K-19: uyarı yolunda tekrar ayıklama yok (tablo yolu ayıklar) · eski davranış: --uyari-tekrar ayni", flush=True)
isaretli_once = set()

# ── K-11: Delta çıktısı ──────────────────────────────────────────────────────────────────────────────────────
A1_SUTUN = [("pencere_bas", "TIMESTAMP"), ("pencere_bit", "TIMESTAMP"), ("anahtar", "STRING"), ("bolge", "STRING"),
            ("deger", "DOUBLE"), ("esik_asildi", "BOOLEAN"), ("olcum_sayisi", "BIGINT"), ("anomali_sayisi", "BIGINT"),
            ("en_kotu_dk_oran", "DOUBLE"), ("en_kotu_dk_bas", "TIMESTAMP"), ("en_kotu_dk_olcum", "BIGINT"),
            ("en_kotu_dk_anomali", "BIGINT"), ("guncellendi", "TIMESTAMP")]
if a.mod == "oran" and a.sink != "yok":
    # mode("ignore"): _delta_log varsa dokunmaz, yoksa boş tablo kurar. (CREATE TABLE IF NOT EXISTS delta.`yol` boş klasörü
    # "var" sayıp tablo kurmuyordu — 30 Kas duman testi.)
    (spark.createDataFrame([], ", ".join(f"{c} {t}" for c, t in A1_SUTUN))
     .write.format("delta").mode("ignore").save(a.tablo))
    # B7 / K-14 (Eren, 4 Ara): "zaten uyarıldı" listesini tablodan GERİ OKU (A2'deki gibi). k14a: liste yalnız bellekteyken her yeniden
    # başlatmada aynı atak için ikinci ⚠ basıldı (20 atak → 40–50 uyarı). Tablo ≤ --tablo-trigger (30 s) eski → son ~30 s'deki uyarılar yine
    # tekrar edebilir. Tablodaki en yeni rapor penceresinden 30 dk geriye kadar okunur (isaretli_once da 30 dk tutuyor); duvar saatinden
    # ileri tarihli satır yok sayılır (kurcalanmış satır gerçek bir uyarıyı susturmasın). Yalnız sensör listesindeki anahtarlar ve en çok
    # 30 dk × 200 sensör kadar satır. Kalan risk: tablolar kovasına yazabilen biri o 10 dk için sahte "uyarıldı" satırı ekleyebilir
    # (aynı yetkiyle tabloyu silebilir de; yetki S3 erişim denetiminin işi).
    import datetime as _dt
    _sinir = _dt.datetime.now(_dt.timezone.utc).replace(tzinfo=None) + _dt.timedelta(seconds=60)
    _gecmis = (spark.read.format("delta").load(a.tablo).where(F.col("esik_asildi") & (F.col("pencere_bas") <= F.lit(_sinir)))
               .join(sensor.select(F.col("sensor_id").alias("anahtar")), "anahtar", "left_semi")
               .select("pencere_bas", "anahtar").distinct().orderBy(F.desc("pencere_bas")).limit(3 * 200).collect())
    if _gecmis:
        _en_yeni = max(r["pencere_bas"] for r in _gecmis)
        for r in _gecmis:
            if r["pencere_bas"] >= _en_yeni - _dt.timedelta(minutes=30):
                isaretli_once.add((int(r["pencere_bas"].replace(tzinfo=_dt.timezone.utc).timestamp()), r["anahtar"]))
        print(f"↺ akis_iot_a1'den geri okundu: {len(isaretli_once)} uyarılmış (rapor penceresi, sensör) — yeniden basılmayacak", flush=True)
yazma_kilidi = threading.Lock()      # iki sorgu aynı tabloya yazıyor → commit'ler sıraya girsin (eşzamanlı MERGE çakışması olmasın)
yazma_suresi = {}                    # (sorgu, yığın) → Delta yazma süresi (s), K-11a; kilit beklemesi dahil
RAPOR_SONU = F.col("rapor_bas") + F.expr("INTERVAL 10 MINUTES")


def a1_alarm_satirlari(df):
    """Güncellenen 1 dk pencereleri → (10 dk rapor penceresi, sensör) başına en kötü dakika + esik_asildi."""
    rapor = F.expr("timestamp_seconds(floor((unix_timestamp(pencere_bit) - 1) / 600) * 600)")
    return (df.withColumn("rapor_bas", rapor)
            .groupBy("rapor_bas", "anahtar", "bolge")
            .agg(F.max(F.struct("esik_asildi", "deger", "anomali_sayisi", "olcum_sayisi", "pencere_bas")).alias("en"))
            .select(F.col("rapor_bas").alias("pencere_bas"), RAPOR_SONU.alias("pencere_bit"), "anahtar", "bolge",
                    F.col("en.esik_asildi").alias("esik_asildi"), F.col("en.deger").alias("en_kotu_dk_oran"),
                    F.col("en.pencere_bas").alias("en_kotu_dk_bas"), F.col("en.olcum_sayisi").alias("en_kotu_dk_olcum"),
                    F.col("en.anomali_sayisi").alias("en_kotu_dk_anomali"), F.current_timestamp().alias("guncellendi")))


def tam_satir(df):                   # append için: eksik sütunlar boş
    return df.select([F.col(c) if c in df.columns else F.lit(None).cast(t).alias(c) for c, t in A1_SUTUN])


def a1_yaz(sorgu, kaynak, yigin_id, merge_sql):
    t0 = time.time()
    with yazma_kilidi:
        if a.yazma_isareti == "var":
            print(f"✎ yazma başladı {sorgu} yığın {yigin_id} t={time.time():.3f}", flush=True)   # B7: öldürme anını seçmek için
        if a.sink == "append":
            w = tam_satir(kaynak).write.format("delta").mode("append")
            if a.append_koruma == "txn":     # aynı yığın yeniden gelirse ikinci kez eklenmez (Delta idempotent yazma, B7)
                w = w.option("txnAppId", f"a1-{sorgu}").option("txnVersion", yigin_id)
            w.save(a.tablo)
        else:
            gorunum = f"a1_{sorgu}_kaynak"
            kaynak.createOrReplaceTempView(gorunum)
            kaynak.sparkSession.sql(merge_sql.format(tablo=a.tablo, gorunum=gorunum))
        if a.yazma_isareti == "var":
            print(f"✎ yazma bitti {sorgu} yığın {yigin_id} t={time.time():.3f}", flush=True)
    yazma_suresi[(sorgu, yigin_id)] = round(time.time() - t0, 3)
    if a.oldur_yazinca == f"{sorgu}:{yigin_id}" and not os.path.exists(os.path.join("/kit", a.oldur_isaret)):
        # B7: en kötü an — tablo yazıldı, checkpoint'e "bu yığın bitti" henüz işlenmedi. Yeniden başlayınca aynı yığın tekrar gelir.
        open(os.path.join("/kit", a.oldur_isaret), "w").close()
        print(f"☠ kill -9: {sorgu} yığın {yigin_id} yazıldı, checkpoint işlenmeden t={time.time():.3f}", flush=True)
        os.kill(os.getppid(), 9)         # spark-submit'te Python sürücüsünün ebeveyni JVM'dir
        os.kill(os.getpid(), 9)


ALARM_MERGE = """
MERGE INTO delta.`{tablo}` t USING {gorunum} s
ON t.pencere_bas = s.pencere_bas AND t.anahtar = s.anahtar
WHEN MATCHED AND (t.en_kotu_dk_oran IS NULL OR (s.esik_asildi AND NOT t.esik_asildi)
                  OR (s.esik_asildi = t.esik_asildi AND s.en_kotu_dk_oran >= t.en_kotu_dk_oran)) THEN UPDATE SET
  esik_asildi = s.esik_asildi, en_kotu_dk_oran = s.en_kotu_dk_oran, en_kotu_dk_bas = s.en_kotu_dk_bas,
  en_kotu_dk_olcum = s.en_kotu_dk_olcum, en_kotu_dk_anomali = s.en_kotu_dk_anomali, guncellendi = s.guncellendi
WHEN NOT MATCHED THEN INSERT (pencere_bas, pencere_bit, anahtar, bolge, esik_asildi, en_kotu_dk_oran, en_kotu_dk_bas,
  en_kotu_dk_olcum, en_kotu_dk_anomali, guncellendi)
  VALUES (s.pencere_bas, s.pencere_bit, s.anahtar, s.bolge, s.esik_asildi, s.en_kotu_dk_oran, s.en_kotu_dk_bas,
  s.en_kotu_dk_olcum, s.en_kotu_dk_anomali, s.guncellendi)"""

SAYIM_MERGE = """
MERGE INTO delta.`{tablo}` t USING {gorunum} s
ON t.pencere_bas = s.pencere_bas AND t.anahtar = s.anahtar
WHEN MATCHED THEN UPDATE SET deger = s.deger, olcum_sayisi = s.olcum_sayisi, anomali_sayisi = s.anomali_sayisi,
  guncellendi = s.guncellendi
WHEN NOT MATCHED THEN INSERT (pencere_bas, pencere_bit, anahtar, bolge, deger, esik_asildi, olcum_sayisi, anomali_sayisi, guncellendi)
  VALUES (s.pencere_bas, s.pencere_bit, s.anahtar, s.bolge, s.deger, false, s.olcum_sayisi, s.anomali_sayisi, s.guncellendi)"""

# Sayım sorgusu: 10 dk SABİT pencere (rapor penceresiyle aynı sınırlar) → 10 dk toplamı. update kipi her yığında pencerenin
# o ana kadarki TAM sayısını verir → MERGE "değiştir" (toplama değil) → aynı yığın yeniden işlense de sonuç aynı.
sayim = (isaretli.groupBy(F.window("olay_zamani", "10 minutes"), "sensor_id", "bolge")
         .agg(F.count("*").alias("olcum_sayisi"), F.sum(F.col("anomali").cast("int")).cast("long").alias("anomali_sayisi"))
         .select(F.col("window.start").alias("pencere_bas"), F.col("window.end").alias("pencere_bit"),
                 F.col("sensor_id").alias("anahtar"), "bolge",
                 F.round(100 * F.col("anomali_sayisi") / F.col("olcum_sayisi"), 3).alias("deger"),
                 "olcum_sayisi", "anomali_sayisi", F.current_timestamp().alias("guncellendi")))


def sayim_yigin(df, yigin_id):
    df = df.persist()
    df.count()                       # yığının hesabı kilitten ÖNCE biter → kilit yalnız Delta commit'i kadar tutulur
    a1_yaz("sayim", df, yigin_id, SAYIM_MERGE)
    df.unpersist()


def oran_yigin(df, yigin_id):
    df = df.persist()
    satirlar = df.collect()          # güncellenen pencere satırları (≈ etkin sensör sayısı kadar, küçük)
    t_bitti = time.time()
    if not satirlar:
        df.unpersist()
        return
    if a.ham_kayit:                  # analiz için ham kayıt: her yığında her güncellenen satır
        yol = os.path.join("/kit", a.ham_kayit)
        yeni = not os.path.exists(yol)
        with open(yol, "a", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            if yeni:
                w.writerow(["etiket", "yigin", "t_bitti", "pencere_bas", "anahtar", "olcum_sayisi", "anomali_sayisi", "son_kafka"])
            for r in satirlar:
                w.writerow([a.etiket, yigin_id, round(t_bitti, 3), r["pencere_bas"], r["anahtar"], r["olcum_sayisi"],
                            r["anomali_sayisi"], round(r["son_kafka"].timestamp(), 3)])
    def rapor_penceresi(r):          # K-09e: kayan pencereler üst üste biner → ⚠ 10 dk'lık rapor penceresinde sensör başına bir kez
        t = r["pencere_bit"].timestamp() - 1
        return int(t // 600) * 600
    yeni = {}                        # aynı yığında üst üste binen pencereler → (rapor penceresi, sensör) başına TEK satır, en güncel pencere
    for r in sorted(satirlar, key=lambda r: r["pencere_bas"], reverse=True):
        anahtar = (rapor_penceresi(r), r["anahtar"])
        if r["esik_asildi"] and anahtar not in isaretli_once and anahtar not in yeni:
            yeni[anahtar] = r
    yeni_isaret = list(yeni.values())
    if a.uyari_kayit and yeni_isaret:
        yol = os.path.join("/kit", a.uyari_kayit)
        yeni = not os.path.exists(yol)
        with open(yol, "a", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            if yeni:
                w.writerow(["etiket", "yigin", "t_bitti", "pencere_bas", "anahtar", "olcum_sayisi", "anomali_sayisi", "son_kafka"])
            for r in yeni_isaret:
                w.writerow([a.etiket, yigin_id, round(t_bitti, 3), r["pencere_bas"], r["anahtar"], r["olcum_sayisi"],
                            r["anomali_sayisi"], round(r["son_kafka"].timestamp(), 3)])
    for r in yeni_isaret:
        isaretli_once.add((rapor_penceresi(r), r["anahtar"]))
        print(f"⚠ yığın {yigin_id}: {r['anahtar']} normal dışı · pencere {r['pencere_bas']:%H:%M} · oran %{r['deger']} "
              f"({r['anomali_sayisi']}/{r['olcum_sayisi']}) · Kafka'dan {t_bitti - r['son_kafka'].timestamp():.2f} s sonra")
    if yeni_isaret:                  # bellek sınırlı kalsın: watermark (2,5 dk) geçince eski rapor penceresine olay gelmez → 30 dk'dan eskiyi at
        en_yeni = max(k[0] for k in isaretli_once)
        for k in [k for k in isaretli_once if k[0] < en_yeni - 1800]:
            isaretli_once.discard(k)
    df.unpersist()                   # K-11a: hızlı yol tabloya YAZMAZ (her yığında yazma yığını 2 s'den 16 s'ye çıkarıyordu)


def alarm_tablo_yigin(df, yigin_id):  # kayıt yolu: aynı 1 dk kayan pencere, seyrek trigger, yalnız tabloya
    df = df.persist()
    df.count()                       # hesap kilitten önce
    a1_yaz("alarm_tablo", a1_alarm_satirlari(df), yigin_id, ALARM_MERGE)
    df.unpersist()


from surekli import Sorgular  # noqa: E402  (B8 / K-17: düşen sorguyu aynı checkpoint'ten yeniden başlat)

etiket = a.etiket or f"t{a.trigger}"
sorgular = [] if a.oynat_hiz else Sorgular(a.yeniden_s)   # oynatma kendiliğinden biter → yeniden başlatma yok
if a.oynat_hiz:                      # K-13 / B7 oynatma: Kafka'daki veri bitince kendiliğinden kapanır; yığın sınırları her koşuda aynı
    assert a.mod == "oran", "oynatma yalnız oran kipinde"
    assert a.oynat_sorgu == "alarm" or a.sink != "yok", "tabloya yazan oynatma: --sink merge|append"
    secilen = {"sayim": ["sayim"], "alarm": ["alarm"], "tablo": ["alarm_tablo", "sayim"],
               "hepsi": ["alarm", "alarm_tablo", "sayim"]}[a.oynat_sorgu]
    tanim = {"alarm": (oran_uyari, oran_yigin), "alarm_tablo": (oran, alarm_tablo_yigin), "sayim": (sayim, sayim_yigin)}
    for ad in secilen:               # B7: kalıcı checkpoint verilirse (gecici değilse) öldürülüp aynı yerden yeniden başlatılabilir
        chk_o = (f"/tmp/chk-a1-oynat-{ad}-{etiket}-{int(time.time())}" if a.checkpoint == "gecici"
                 else a.checkpoint + "-" + ad.replace("_", "-") + ("-hamuyari" if ad == "alarm" and a.uyari_tekrar == "yok" else ""))
        df_, f = tanim[ad]
        sorgular.append(df_.writeStream.queryName(ad).outputMode("update").foreachBatch(f)
                        .option("checkpointLocation", chk_o).trigger(availableNow=True).start())
elif a.mod == "oran":
    # K-19: ayıklamasız uyarı sorgusunun planı (durum şeması) farklı → eski (ayıklamalı) checkpoint'le karışmasın, ayrı klasör
    chk = (f"/tmp/chk-a1-oran-{etiket}-{int(time.time())}" if a.checkpoint == "gecici"
           else a.checkpoint + ("-hamuyari" if a.uyari_tekrar == "yok" else ""))
    sorgular.baslat(lambda: oran_uyari.writeStream.queryName("alarm").outputMode("update").foreachBatch(oran_yigin)
                    .option("checkpointLocation", chk)
                    .trigger(processingTime=f"{a.trigger} seconds").start())
    if a.sink != "yok":              # K-11a kayıt yolu: iki sorgu yalnız tabloya yazar, --tablo-trigger (30 s); ayrı checkpoint'ler
        for ad, df_, f in (("alarm_tablo", oran, alarm_tablo_yigin), ("sayim", sayim, sayim_yigin)):
            chk_s = (f"/tmp/chk-a1-{ad}-{etiket}-{int(time.time())}" if a.checkpoint == "gecici"
                     else a.checkpoint + "-" + ad.replace("_", "-"))
            sorgular.baslat(lambda ad=ad, df_=df_, f=f, chk_s=chk_s:
                            df_.writeStream.queryName(ad).outputMode("update").foreachBatch(f)
                            .option("checkpointLocation", chk_s)
                            .trigger(processingTime=f"{a.tablo_trigger} seconds").start())
if a.mod in ("anlik", "ikisi"):
    chk_a = f"/tmp/chk-a1-anlik-{etiket}-{int(time.time())}"
    sorgular.baslat(lambda: uzun.where("anomali").writeStream.foreachBatch(anlik_yigin)
                    .option("checkpointLocation", chk_a)
                    .trigger(processingTime=f"{a.trigger} seconds").start())
if a.mod in ("pencere", "ikisi"):
    pencere = (uzun.withWatermark("olay_zamani", a.watermark)
               .groupBy(F.window("olay_zamani", a.pencere), "sensor_id")
               .agg(F.sum(F.col("anomali").cast("int")).alias("anomali_sayisi"),
                    F.max("sapma").alias("en_buyuk_sapma"),
                    F.min(F.when(F.col("anomali"), F.col("kafka_zamani"))).alias("ilk_anomali_kafka"))
               .select(F.col("window.start").alias("pencere_bas"), F.col("window.end").alias("pencere_bit"),
                       F.col("sensor_id").alias("anahtar"), F.col("en_buyuk_sapma").alias("deger"),
                       (F.col("anomali_sayisi") > 0).alias("esik_asildi"), "anomali_sayisi", "ilk_anomali_kafka"))
    chk_p = f"/tmp/chk-a1-pencere-{etiket}-{int(time.time())}"
    sorgular.baslat(lambda: pencere.writeStream.outputMode("append").foreachBatch(pencere_yigin)
                    .option("checkpointLocation", chk_p)
                    .trigger(processingTime=f"{a.trigger} seconds").start())

# Bütün sorgular veri beklemeye geçince "HAZIR" (elle başlatınca da; B9) + deney betiği için "hazır" dosyası
def hazir_bekle():
    while not all(q.status["message"].startswith("Waiting for") for q in sorgular):
        time.sleep(0.5)
    if a.hazir_dosyasi:
        open(os.path.join("/kit", a.hazir_dosyasi), "w").close()
    print("HAZIR — veri bekleniyor", flush=True)
threading.Thread(target=hazir_bekle, daemon=True).start()

if a.oynat_hiz:
    for q in sorgular:
        q.awaitTermination()
elif a.sure:
    while not (a.hazir_dosyasi and os.path.exists(os.path.join("/kit", a.hazir_dosyasi))):
        time.sleep(0.5)
    bitis = time.time() + a.sure     # --sure dolunca YA DA --dur-dosyasi oluşunca temiz kapanış (ölçümler ve son tablo yazılır)
    sorgular.bekle(bitis, dur=lambda: bool(a.dur_dosyasi) and os.path.exists(os.path.join("/kit", a.dur_dosyasi)))
    for q in sorgular:
        q.stop()
else:
    try:                             # B8 / K-17: awaitAnyTermination yerine — düşen sorgu yeniden başlatılır
        sorgular.bekle()
    except KeyboardInterrupt:
        pass
tum_sorgular = sorgular if a.oynat_hiz else sorgular.hepsi()

if a.ilerleme_kayit:                 # K-11a: her yığının süreleri (ms) — yazma biçimlerinin yığın süresine etkisi
    yol = os.path.join("/kit", a.ilerleme_kayit)
    yeni = not os.path.exists(yol)
    with open(yol, "a", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        if yeni:
            w.writerow(["etiket", "sink", "sorgu", "yigin", "girdi_satir", "toplam_ms", "addBatch_ms", "yazma_s"])
        for q in tum_sorgular:
            for p in q.recentProgress:
                if p["numInputRows"]:
                    d = p["durationMs"]
                    w.writerow([a.etiket, a.sink, q.name, p["batchId"], p["numInputRows"], d.get("triggerExecution"),
                                d.get("addBatch"), yazma_suresi.get((q.name, p["batchId"]), "")])

if a.durum_kayit:                    # K-13: watermark, durum belleği, watermark yüzünden atılan satırlar (Spark'ın kendi sayacı)
    yol = os.path.join("/kit", a.durum_kayit)
    yeni = not os.path.exists(yol)
    with open(yol, "a", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        if yeni:
            w.writerow(["etiket", "watermark_ayar", "sorgu", "yigin", "girdi_satir", "toplam_ms", "watermark", "en_buyuk_olay",
                        "durum_satir", "durum_bellek_bayt", "atilan_tekrar_ayiklama", "atilan_pencere"])
        for q in tum_sorgular:
            for p in q.recentProgress:
                if not p["numInputRows"]:
                    continue
                ops = p.get("stateOperators") or []
                ad = [o.get("operatorName", "") for o in ops]
                atilan = {n: sum(o.get("numRowsDroppedByWatermark", 0) for o in ops if o.get("operatorName", "") == n) for n in set(ad)}
                w.writerow([a.etiket, a.watermark, q.name, p["batchId"], p["numInputRows"], p["durationMs"].get("triggerExecution"),
                            p.get("eventTime", {}).get("watermark", ""), p.get("eventTime", {}).get("max", ""),
                            sum(o.get("numRowsTotal", 0) for o in ops), sum(o.get("memoryUsedBytes", 0) for o in ops),
                            sum(v for n, v in atilan.items() if "Dedup" in n or "dedup" in n),
                            sum(v for n, v in atilan.items() if not ("Dedup" in n or "dedup" in n))])
