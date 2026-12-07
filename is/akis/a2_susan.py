# -*- coding: utf-8 -*-
"""A2 — Susan (veri göndermeyen) sensör. B4 prototipi: iki yöntem aynı işte yan yana (K-10 karşılaştırması).

K-10 KARARI (Eren, 28 Kas): --mod tablo. Canlı yarış (kanit/b4/a2-sonuc-yaris1.txt): tablo 7/7 susma, 4,6–5,1 s, 0 yanlış alarm;
durum 5/7 (hiç göndermeyen ve baştan susan sensörü kaçırdı), 7,3–8,2 s. durum kipi yalnız karşılaştırma kanıtı olarak duruyor.
B5 / K-11 (tablo kipi): s3a://tablolar/akis_iot_a2 — sensör başına TEK satır (200 satır, K-11c (a)), anahtar = sensör:
  anahtar, bolge, son_gorulme (hiç görülmediyse boş), esik_asildi = şu an susuyor mu, deger = şimdi − son_gorulme (s),
  pencere_bas = son_gorulme (hiç görülmediyse işin ilk 'şimdi'si), pencere_bit = şimdi, guncellendi.
  --sink merge (varsayılan) | overwrite (her yığında 200 satırı baştan yazar) | yok.
  İş başlarken tablo varsa son_gorulme / susan / şimdi buradan GERİ OKUNUR → yeniden başlatmada hafıza kaybolmaz (B7).
  K-11a (Eren, 30 Kas) — HIZLI YOL / KAYIT YOLU: alarm her yığında (K-10b: 1 s) basılır; tablo AKIŞI BEKLETMEDEN arka plandaki bir iş
  parçacığıyla --tablo-aralik (30 s) aralıkla yazılır (her yığında yazmak A2'nin 4,6–5,1 s'lik gecikmesine ≥ 1 s eklerdi).
  Bedeli: çökmede tablo en çok ~30 s eski kalır → geri okunan son_gorulme en çok ~30 s geride; veri gönderen sensör ilk yığında düzelir.
  Checkpoint varsayılan s3a://islenmis/_checkpoint/iot/a2-tablo; --checkpoint gecici → /tmp (deneyler).

Ortak kural (K-10, Eren 28 Kas):
  son_gorulme(s) = sensörün şimdiye kadar görülen EN BÜYÜK olay_zamani   (varış saati DEĞİL: sensör susunca eski ölçümleri
                   ~2 dk geç gelmeye devam ediyor → varışa bakan kural susmayı ~2 dk geç görür; kanit/b4/akis-bosluk-b4.txt)
  şimdi          = bütün sensörlerdeki en büyük olay_zamani            (duvar saati DEĞİL: Kafka/üretici takılırsa şimdi de durur
                   → 200 sensöre birden yanlış alarm çıkmaz; boru hattı arızası ↔ sensör arızası ayrılır)
  susuyor        = şimdi − son_gorulme > --esik-s (K-10b: 3 s; sağlam sensörde en uzun sessizlik 2,15 s, kanit/b6/k10b-benzetim.txt)
K-10b (Eren, 2 Ara): eşik 4 → 3 s, yığın 2 → 1 s. Gecikme ≈ eşik + (0…yığın) + işleme (~1 s). Canlı (kanit/b6/a2-sonuc-k10b1.txt):
  koşu ortasındaki susmalar 4,2–4,4 s (eski ayar dog1'de 4,5–6,3 s), 6/6, yanlış alarm 0. 0,5 s yığın 3,1–3,5 s veriyordu ama A1'in
  2 s'yi aşan yığınlarını %9 → %19 yaptı (k10b2). Olay saatleri ~1 s adımlarla geldiği için 2,5 s eşik 3 s ile aynı sonucu verir.
Yöntemler:
  tablo : (B) foreachBatch — her yığında sensör başına en büyük olay_zamani sürücüdeki son_gorulme tablosuna işlenir,
          sensorler.csv'deki 200 sensörün HEPSİ yoklanır → hiç veri göndermemiş sensör de yakalanır.
  durum : (A) applyInPandasWithState + olay saati zaman aşımı (watermark 0 s → watermark = şimdi). Zaman aşımı = son + eşik.
          Spark durumu checkpoint'te tutar. Yalnız veri gönderen sensör için durum açılır. pandas + pyarrow gerekir.
Çıktı: her geçiş bir satır — tur 'sustu' (alarm) / 'dondu' (yeniden veri geldi, susma süresiyle). --alarm-kayit CSV'ye t_bitti ile.

Çalıştırma:
  docker compose exec spark spark-submit is/akis/a2_susan.py --mod ikisi --trigger 1 --esik-s 3
  Deney: --yok-say sensor-000  → bu sensörün verisi girişte atılır ("hiç göndermeyen sensör" benzetimi)
"""
import argparse
import csv
import os
import threading
import time

from pyspark.sql import SparkSession, functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--mod", default="tablo", choices=["tablo", "durum", "ikisi"])
ap.add_argument("--esik-s", type=float, default=3.0, help="K-10b: susma eşiği (s)")
ap.add_argument("--trigger", type=float, default=1.0, help="K-10b: yoklama aralığı (s); A1 K-08 ile 2 s")
ap.add_argument("--yok-say", default="", help="virgüllü sensör listesi: girişte atılır (hiç göndermeyen sensör deneyi)")
ap.add_argument("--alarm-kayit", default=None, help="her geçişin (sustu/dondu) ekleneceği CSV (repo köküne göre)")
ap.add_argument("--etiket", default="")
ap.add_argument("--sure", type=int, default=0, help="hazır olduktan sonra kaç s çalışsın (0 = sonsuz)")
ap.add_argument("--dur-dosyasi", default=None, help="bu dosya oluşunca iş temiz kapanır (deney betikleri; --sure ile)")
ap.add_argument("--hazir-dosyasi", default=None)
ap.add_argument("--sink", default="merge", choices=["merge", "overwrite", "yok"], help="K-11: Delta'ya yazma biçimi (tablo kipi)")
ap.add_argument("--tablo", default="s3a://tablolar/akis_iot_a2")
ap.add_argument("--checkpoint", default="s3a://islenmis/_checkpoint/iot/a2-tablo",
                help="kalıcı checkpoint; 'gecici' → /tmp altında her koşuya yeni (B4 deneyleri gibi)")
ap.add_argument("--ilerleme-kayit", default=None, help="iş bitince her yığının süreleri bu CSV'ye (K-11a)")
ap.add_argument("--tablo-aralik", type=float, default=30.0, help="K-11a: A2 durum tablosu kaç saniyede bir yazılsın (arka planda)")
ap.add_argument("--yeniden-s", type=float, default=5.0, help="B8 / K-17: düşen sorgu kaç s sonra aynı checkpoint'ten yeniden başlatılsın")
ap.add_argument("--hat-esik-s", type=float, default=10.0,
                help="B8 / K-17: duvar saatine göre bu kadar s hiç veri gelmezse TEK '⛔ veri hattı sessiz' alarmı (sensör alarmı değil)")
ap.add_argument("--hat-kayit", default=None, help="B8: hat sessiz / döndü geçişlerinin ekleneceği CSV (repo köküne göre)")
ap.add_argument("--ileri-pay-s", type=float, default=0.5,
                help="B7 güvenlik: olay_zamani duvar saatinden bu kadar ileriyse yok sayılır (tek ileri tarihli mesaj 'şimdi'yi kaydırıp "
                     "200 sensöre birden yanlış alarm çıkarmasın). Eşikten KÜÇÜK olmalı: pay + sağlam sensörün en uzun sessizliği "
                     "(2,15 s, K-10b) < eşik (3 s). Üretici ile Spark aynı makinenin saatini kullanır → gerçek mesaj hiç ileride değildir.")
a = ap.parse_args()
ESIK_MS = int(a.esik_s * 1000)
ILERI_PAY_MS = int(a.ileri_pay_s * 1000)
assert ILERI_PAY_MS < ESIK_MS, "--ileri-pay-s eşikten küçük olmalı (yoksa ileri tarihli tek mesaj toplu yanlış alarm çıkarır)"


def duvar_ms():
    return int(time.time() * 1000)

spark = (SparkSession.builder.appName(f"a2-{a.mod}").config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.streaming.numRecentProgressUpdates", "5000").getOrCreate())
spark.sparkContext.setLogLevel("WARN")

SEMA = "olay_zamani STRING, sensor_id STRING"
boyut = {r["sensor_id"]: r["bolge"] for r in spark.read.option("header", True).csv("s3a://ham/boyut/iot/sensorler.csv")
         .select("sensor_id", "bolge").collect()}
liste = list(boyut)
yok = [s for s in a.yok_say.split(",") if s]

olay = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", "kafka:29092")
        .option("subscribe", "sensorler").option("startingOffsets", "earliest").load()          # K-04
        .select(F.from_json(F.col("value").cast("string"), SEMA).alias("o"))
        .select("o.sensor_id", F.to_timestamp("o.olay_zamani").alias("olay_zamani"))
        .where(F.col("sensor_id").isNotNull() & (F.col("sensor_id") != "") & F.col("olay_zamani").isNotNull()))
# B7 güvenlik (iki yöntem için ortak girdi): bilinmeyen sensör ve duvar saatinden ileri olay saati 'şimdi'yi belirlemesin.
# current_timestamp() = yığının başladığı an; yığına giren mesajlar ondan önce üretilmiştir.
olay = olay.where(F.col("sensor_id").isin(liste)
                  & (F.col("olay_zamani") <= F.current_timestamp() + F.expr(f"INTERVAL {ILERI_PAY_MS} MILLISECONDS")))
if yok:
    olay = olay.where(~F.col("sensor_id").isin(yok))

kilit = threading.Lock()


def kaydet(yontem, satirlar, t_bitti, yigin_id):
    """satirlar: (tur, sensor_id, son_ms, simdi_ms) — konsola ve CSV'ye."""
    if not satirlar:
        return
    with kilit:
        for tur, s, son, simdi in satirlar:
            if tur == "sustu":
                ne = f"son ölçüm {time.strftime('%H:%M:%S', time.gmtime(son / 1000))}" if son else "HİÇ veri yok"
                print(f"🔇 [{yontem}] yığın {yigin_id}: {s} SUSTU · {ne} · şimdi−son {(simdi - son) / 1000 if son else float('nan'):.1f} s"
                      f" · son ölçümden {t_bitti - son / 1000 if son else float('nan'):.1f} s sonra")
            else:
                print(f"🔈 [{yontem}] yığın {yigin_id}: {s} döndü · {(simdi - son) / 1000:.1f} s sessizdi")
        if a.alarm_kayit:
            yol = os.path.join("/kit", a.alarm_kayit)
            yeni = not os.path.exists(yol)
            with open(yol, "a", newline="", encoding="utf-8") as f:
                w = csv.writer(f)
                if yeni:
                    w.writerow(["etiket", "yontem", "yigin", "t_bitti", "tur", "sensor_id", "son_ms", "simdi_ms", "esik_s"])
                for tur, s, son, simdi in satirlar:
                    w.writerow([a.etiket, yontem, yigin_id, round(t_bitti, 3), tur, s, son or "", simdi, a.esik_s])


# ── (B) tablo: sürücüde son_gorulme tablosu + sensör listesi yoklaması ─────────────────────────────────────
son_gorulme, susan, ilk_simdi = {}, {}, [None]     # susan: sensör → susmadan önceki son ölçüm (ms; hiç görülmediyse ilk 'şimdi')
simdi_t = [0]

# ── K-11: Delta çıktısı + başlangıçta geri okuma ─────────────────────────────────────────────────────────────
from pyspark.sql.types import (BooleanType, DoubleType, StringType, StructField, StructType, TimestampType)  # noqa: E402
import datetime as dt  # noqa: E402

A2_SEMA = StructType([StructField("anahtar", StringType()), StructField("bolge", StringType()),
                      StructField("son_gorulme", TimestampType()), StructField("esik_asildi", BooleanType()),
                      StructField("deger", DoubleType()), StructField("pencere_bas", TimestampType()),
                      StructField("pencere_bit", TimestampType()), StructField("guncellendi", TimestampType())])
yazma_suresi = {}                    # yazma sırası → süre (s)
TABLO_YAZ = a.mod in ("tablo", "ikisi") and a.sink != "yok"
durum_kilidi = threading.Lock()      # akış (tablo_yigin) ↔ arka plandaki yazıcı aynı sözlükleri kullanıyor


def ms_zaman(ms):
    return None if ms is None else dt.datetime.fromtimestamp(ms / 1000, dt.timezone.utc).replace(tzinfo=None)


def zaman_ms(z):                     # oturum saat dilimi UTC → Spark naive UTC datetime döndürür
    return None if z is None else int(z.replace(tzinfo=dt.timezone.utc).timestamp() * 1000)


if TABLO_YAZ:
    spark.createDataFrame([], A2_SEMA).write.format("delta").mode("ignore").save(a.tablo)   # _delta_log yoksa boş tablo kur
    eski = spark.read.format("delta").load(a.tablo).collect()
    sinir, atlanan = duvar_ms() + ILERI_PAY_MS, {"bilinmeyen": 0, "ileri": 0}
    for r in eski:                   # hafızayı geri yükle: iş yeniden başlasa da kimin ne zamandır sustuğu bilinir
        # B7 güvenlik: sensör listesinde olmayan anahtar ve duvar saatinden ileri zaman geri okunmaz (tablo bozulmuş/kurcalanmışsa
        # "şimdi" ileri kayar → toplu yanlış alarm). Atlanan satır, iş ilk yazışında doğru değerle üzerine yazılır.
        if r["anahtar"] not in boyut:
            atlanan["bilinmeyen"] += 1
            continue
        if any((zaman_ms(r[c]) or 0) > sinir for c in ("son_gorulme", "pencere_bas", "pencere_bit")):
            atlanan["ileri"] += 1
            continue
        son = zaman_ms(r["son_gorulme"])
        if son is not None:
            son_gorulme[r["anahtar"]] = son
        elif ilk_simdi[0] is None or zaman_ms(r["pencere_bas"]) < ilk_simdi[0]:
            ilk_simdi[0] = zaman_ms(r["pencere_bas"])
        if r["esik_asildi"]:
            susan[r["anahtar"]] = son if son is not None else zaman_ms(r["pencere_bas"])
        simdi_t[0] = max(simdi_t[0], zaman_ms(r["pencere_bit"]) or 0)
    if eski:
        print(f"↺ akis_iot_a2'den geri okundu: {len(son_gorulme)} sensörün son görülmesi, {len(susan)} susan, "
              f"şimdi {ms_zaman(simdi_t[0]):%H:%M:%S}"
              + (f" · yok sayılan satır: {atlanan['bilinmeyen']} bilinmeyen sensör, {atlanan['ileri']} ileri tarihli"
                 if any(atlanan.values()) else ""))
        if ilk_simdi[0] is None:
            ilk_simdi[0] = simdi_t[0]


def a2_yaz():
    """Durumun anlık kopyasını (kilit altında) alıp tabloya yazar. Yazma sırasında akış beklemez."""
    with durum_kilidi:
        simdi, ilk = simdi_t[0], ilk_simdi[0]
        if not simdi:
            return False
        son_k, susan_k = dict(son_gorulme), set(susan)
    t0 = time.time()
    guncel = dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
    satirlar = []
    for s in liste:
        son = son_k.get(s)
        bas = son if son is not None else ilk
        satirlar.append((s, boyut[s], ms_zaman(son), s in susan_k, round((simdi - bas) / 1000, 3),
                         ms_zaman(bas), ms_zaman(simdi), guncel))
    kaynak = spark.createDataFrame(satirlar, A2_SEMA)
    if a.sink == "overwrite":
        kaynak.write.format("delta").mode("overwrite").save(a.tablo)
    else:
        kaynak.createOrReplaceTempView("a2_kaynak")
        spark.sql(f"""MERGE INTO delta.`{a.tablo}` t USING a2_kaynak s ON t.anahtar = s.anahtar
                      WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *""")
    yazma_suresi[len(yazma_suresi)] = round(time.time() - t0, 3)
    return True


def yazici():                        # kayıt yolu: --tablo-aralik saniyede bir, yalnız durum değiştiyse
    son_yazilan = None
    while True:
        time.sleep(a.tablo_aralik)
        if simdi_t[0] != son_yazilan:
            son_yazilan = simdi_t[0]
            try:
                a2_yaz()
            except Exception as h:   # yazma hatası akışı durdurmasın; sonraki turda yeniden denenir
                print(f"✗ akis_iot_a2 yazılamadı: {h}")
                son_yazilan = None


# ── B8 / K-17: veri HATTI izleme ─────────────────────────────────────────────────────────────────────────────
# A2'nin "şimdi"si olay saati: Kafka ya da üretici giderse saat durur → hiçbir sensör "susmuş" görünmez (k17b: 20 s kesintide 200 yanlış
# alarm yok — doğru), ama hat tümüyle durunca da A2 sessiz kalır (k17c). Bu yüzden ayrıca DUVAR saatiyle bakılır: --hat-esik-s boyunca
# hiç veri gelmezse bir kez "hat sessiz" yazılır; sensör alarmı üretilmez (ağ/hat kopması ≠ sensör susması).
hat = {"son_veri": None, "sessiz_bas": None}


def hat_kaydet(olay, t, sure_s):
    if not a.hat_kayit:
        return
    yol = os.path.join("/kit", a.hat_kayit)
    yeni = not os.path.exists(yol)
    with open(yol, "a", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        if yeni:
            w.writerow(["etiket", "olay", "t", "sure_s"])
        w.writerow([a.etiket, olay, round(t, 3), round(sure_s, 1)])


def hat_veri_geldi(t):
    with kilit:
        if hat["sessiz_bas"] is not None:
            sure = t - hat["sessiz_bas"]
            print(f"{time.strftime('%H:%M:%S')} ✅ veri hattı döndü · {sure:.1f} s hiç veri gelmedi "
                  f"(biriken ölçümler bu yığında; sensör susması değil)", flush=True)
            hat_kaydet("dondu", t, sure)
            hat["sessiz_bas"] = None
        hat["son_veri"] = t


def hat_denetle():                   # sürücünün bekleme döngüsünden, yarım saniyede bir (yığın Kafka'yı beklerken de çalışır)
    with kilit:
        son = hat["son_veri"]
        if son is None or hat["sessiz_bas"] is not None:   # ilk veriden önce (hat henüz başlamadı) alarm yok
            return
        if time.time() - son > a.hat_esik_s:
            hat["sessiz_bas"] = son
            print(f"{time.strftime('%H:%M:%S')} ⛔ veri hattı sessiz: {time.time() - son:.1f} s'dir hiç veri yok "
                  f"(Kafka ya da üretici) — sensör alarmı değil; olay saati ilerlemediği için sensör alarmları da duraklar", flush=True)
            hat_kaydet("sessiz", time.time(), time.time() - son)


def tablo_yigin(df, yigin_id):
    yeni = df.groupBy("sensor_id").agg(F.max("olay_zamani").alias("m")).collect()   # ≤ 200 satır (+ bilinmeyen anahtarlar)
    t_bitti = time.time()
    if yeni:
        hat_veri_geldi(t_bitti)
    # B7 güvenlik: bilinmeyen sensör ve duvar saatinden ileri olay saati 'şimdi'yi belirlemesin (tek mesaj 200 yanlış alarm çıkarırdı)
    sinir = duvar_ms() + ILERI_PAY_MS
    atilan = [r for r in yeni if r["sensor_id"] not in boyut or int(r["m"].timestamp() * 1000) > sinir]
    if atilan:
        print(f"⚠ yığın {yigin_id}: {len(atilan)} anahtar yok sayıldı (bilinmeyen sensör ya da ileri tarihli olay), "
              f"ör. {atilan[0]['sensor_id']} {atilan[0]['m']}", flush=True)
        yeni = [r for r in yeni if r not in atilan]
    if not yeni:
        return
    with durum_kilidi:
        for r in yeni:
            ms = int(r["m"].timestamp() * 1000)
            if ms > son_gorulme.get(r["sensor_id"], -1):
                son_gorulme[r["sensor_id"]] = ms
        simdi = max(simdi_t[0], max(son_gorulme.values()))
        simdi_t[0] = simdi
        if ilk_simdi[0] is None:
            ilk_simdi[0] = simdi
        gecis = []
        for s in liste:
            son = son_gorulme.get(s)
            sus = (simdi - son > ESIK_MS) if son is not None else (simdi - ilk_simdi[0] > ESIK_MS)
            if sus and s not in susan:
                susan[s] = son if son is not None else ilk_simdi[0]
                gecis.append(("sustu", s, son, simdi))
            elif not sus and s in susan:
                gecis.append(("dondu", s, susan.pop(s), son))          # durum yöntemiyle aynı biçim: (eski son, yeni son)
    kaydet("tablo", gecis, t_bitti, yigin_id)


# ── (A) durum: applyInPandasWithState, olay saati zaman aşımı ────────────────────────────────────────────
def durum_f(anahtar, pdfs, durum):
    import pandas as pd
    s = anahtar[0]
    cik = []
    if durum.hasTimedOut:
        son, _ = durum.get
        wm = durum.getCurrentWatermarkMs()
        durum.update((son, True))                       # zaman aşımı yeniden kurulmaz; veri gelince kurulur
        cik.append(("sustu", s, son, wm))
    else:
        m = None
        for p in pdfs:
            if len(p):
                v = int(p["olay_zamani"].max().value // 1_000_000)
                m = v if m is None else max(m, v)
        if m is not None:
            son, sus = durum.get if durum.exists else (None, False)
            yeni_son = m if son is None else max(son, m)
            if sus and yeni_son > son:
                cik.append(("dondu", s, son, yeni_son))
            durum.update((yeni_son, False))
            wm = durum.getCurrentWatermarkMs()
            durum.setTimeoutTimestamp(max(yeni_son + ESIK_MS, wm + 1))
    yield pd.DataFrame(cik, columns=["tur", "sensor_id", "son_ms", "simdi_ms"])


def durum_yigin(df, yigin_id):
    satirlar = df.collect()
    t_bitti = time.time()
    kaydet("durum", [(r["tur"], r["sensor_id"], r["son_ms"], r["simdi_ms"]) for r in satirlar], t_bitti, yigin_id)


from surekli import Sorgular  # noqa: E402  (B8 / K-17: düşen sorguyu aynı checkpoint'ten yeniden başlat)

sorgular = Sorgular(a.yeniden_s)
etiket = a.etiket or "a2"
if a.mod in ("tablo", "ikisi"):
    chk = f"/tmp/chk-a2-tablo-{etiket}-{int(time.time())}" if a.checkpoint == "gecici" else a.checkpoint
    sorgular.baslat(lambda: olay.writeStream.foreachBatch(tablo_yigin)
                    .option("checkpointLocation", chk)
                    .trigger(processingTime=f"{int(a.trigger * 1000)} milliseconds").start())
if a.mod in ("durum", "ikisi"):
    from pyspark.sql.streaming.state import GroupStateTimeout
    durumlu = (olay.withWatermark("olay_zamani", "0 seconds")      # watermark = şimdi (en büyük olay_zamani)
               .groupBy("sensor_id")
               .applyInPandasWithState(durum_f, "tur STRING, sensor_id STRING, son_ms LONG, simdi_ms LONG",
                                       "son_ms LONG, susuyor BOOLEAN", "Update", GroupStateTimeout.EventTimeTimeout))
    chk_d = f"/tmp/chk-a2-durum-{etiket}-{int(time.time())}"
    sorgular.baslat(lambda: durumlu.writeStream.outputMode("update").foreachBatch(durum_yigin)
                    .option("checkpointLocation", chk_d)
                    .trigger(processingTime=f"{int(a.trigger * 1000)} milliseconds").start())

if TABLO_YAZ:
    threading.Thread(target=yazici, daemon=True).start()

def hazir_bekle():                   # elle başlatınca da "HAZIR" basılır (B9); deney betiği için ayrıca "hazır" dosyası
    while not all(q.status["message"].startswith("Waiting for") for q in sorgular):
        time.sleep(0.5)
    if a.hazir_dosyasi:
        open(os.path.join("/kit", a.hazir_dosyasi), "w").close()
    print("HAZIR — veri bekleniyor", flush=True)
threading.Thread(target=hazir_bekle, daemon=True).start()

if a.sure:
    while not (a.hazir_dosyasi and os.path.exists(os.path.join("/kit", a.hazir_dosyasi))):
        time.sleep(0.5)
    bitis = time.time() + a.sure     # --sure dolunca YA DA --dur-dosyasi oluşunca temiz kapanış (ölçümler ve son tablo yazılır)
    sorgular.bekle(bitis, dur=lambda: bool(a.dur_dosyasi) and os.path.exists(os.path.join("/kit", a.dur_dosyasi)),
                   her_tur=hat_denetle)
    for q in sorgular:
        q.stop()
else:
    try:                             # B8 / K-17: awaitAnyTermination yerine — düşen sorgu yeniden başlatılır, hat izlenir
        sorgular.bekle(her_tur=hat_denetle)
    except KeyboardInterrupt:
        pass

if TABLO_YAZ:                        # kapanışta son durum da yazılsın
    a2_yaz()

if a.ilerleme_kayit:                 # K-11a: her yığının süreleri (ms)
    yol = os.path.join("/kit", a.ilerleme_kayit)
    yeni = not os.path.exists(yol)
    with open(yol, "a", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        if yeni:
            w.writerow(["etiket", "sink", "sorgu", "yigin", "girdi_satir", "toplam_ms", "addBatch_ms", "yazma_s"])
        for q in sorgular.tum(0):
            for p in q.recentProgress:
                if p["numInputRows"]:
                    d = p["durationMs"]
                    w.writerow([a.etiket, a.sink, "a2", p["batchId"], p["numInputRows"], d.get("triggerExecution"),
                                d.get("addBatch"), ""])
        for i, sure in yazma_suresi.items():   # arka plandaki tablo yazmaları
            w.writerow([a.etiket, a.sink, "a2_tablo", i, "", "", "", sure])
