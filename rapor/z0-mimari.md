# Mimari: doldurulmuş omurga şeması ve garanti tablosu (Z0)

> **Durum (7 Ara, taslak):** B yazdı. Akış okları (2–4) B'nin ölçümleriyle dolu. Toplu ve servis okları (5–8) depodaki kanıtlardan ve
> koddan dolduruldu; **A (5–6) ve C (7–8) onayladı (8 Ara)** (yönerge: "üç üye de üzerinde anlaşmış" olmalı). Yönergedeki
> rapor sırasında bu bölüm **3. başlık** ("Mimari: doldurulmuş omurga şeması + garanti tablosu"). Sunumun ilk slaytı da bu şema.
>
> Etiketler: **ölçüldü** (kanıt dosyası yanında) · **belgeden** (ürünün belgesi) · **koddan** (depodaki kod okundu, çalıştırılmadı) ·
> **ölçülmedi** (beklenen davranış, kanıt yok).

## 3.1 Omurga şeması (Şekil 3.1)

```
 [Olay kaynağı]──▶[Toplama]──────────▶[Günlük/Kuyruk]──────▶[Akış işleme]──────────▶[Servis deposu]──────▶[Sunum]
  uretici.py       üreticinin yerel     Kafka 4.0.0 (KRaft)    Spark 3.5.3 Structured   Delta 3.2.1 tabloları   pano_api.py
  (200 sensör,     kuyruğu              konu `sensorler`       Streaming: A1 normal     akis_iot_a1 / _a2       (:8000)
  2.000 olay/s)    librdkafka 2.6.1     3 bölüm, anahtar       dışı · A2 susan          + konsol uyarısı        DuckDB 1.1.3
       │           (500.000 mesaj)      sensor_id              checkpoint: S3                  ▲               delta_scan
       │              ①                    ②                         ③                 ④     │                    ⑧
       │                                                                                       │
       └──⑤──▶[Ham depolama]──────⑥──────▶[Toplu işleme]─────────────⑦──────────▶ MongoDB 7.0 ─┘
               SeaweedFS 4.48 (S3)          Spark 3.5.3 batch + Delta 3.2.1       (bsm461: sensor_ozet,
               s3://ham/iot (JSONL)         temiz Parquet (Z10), iot_esik,          bolge_saat_ozet)
                                            iot_t1 / iot_t2 (Delta)
```

**Tablo 3.1 — Her kutuda ne var**

| Kutu | Bileşen (ürün, sürüm) | Bizde ne yapıyor | Sahibi |
|---|---|---|---|
| Olay kaynağı | `araclar/uretici.py` (kit; `--son-gun` eklendi, K-15) | 200 sensör, akışta 2.000 olay/s; toplu 14 gün, 3.000.000 kayıt | ortak |
| Toplama | confluent-kafka / librdkafka 2.6.1, yerel kuyruk 500.000 mesaj | `acks=all`, idempotent; Kafka yokken ölçümleri bekletir | B |
| Günlük/Kuyruk | Apache Kafka 4.0.0 (KRaft, tek düğüm) | konu `sensorler`: 3 bölüm, anahtar `sensor_id` (K-05, K-06) | B |
| Akış işleme | Apache Spark 3.5.3 Structured Streaming | A1 (normal dışı, 2 s yığın, W 2,5 dk), A2 (susan, 1 s yığın) | B |
| Ham depolama | SeaweedFS 4.48 (S3 API) | `ham` (JSONL), `islenmis` (Parquet, karantina), `tablolar` (Delta) kovaları | A |
| Toplu işleme | Spark 3.5.3 + Delta Lake 3.2.1 | temizleme (Z10), eşik tablosu `iot_esik`, T1/T2 analizleri | A, C |
| Servis deposu | Delta tabloları (akış) + MongoDB 7.0 (toplu özetler) | `akis_iot_a1/_a2`; `sensor_ozet` (200), `bolge_saat_ozet` (168) | B, C |
| Sunum | `servis/pano_api.py` (Python http.server) + DuckDB 1.1.3 `delta_scan` | `http://localhost:8000` canlı pano | C |

## 3.2 Garanti tablosu (Tablo 3.2)

Yönergenin üç sorusu her ok için: **kaç kopya, sıra garantisi var mı, ağ bölünürse ne olur.** Son sütun teslim garantisidir (Z8).

| Ok | Kaç kopya? (kit → üretimde) | Sıra garantisi var mı? | Ağ bölünürse ne olur? | Teslim | Dayanak |
|---|---|---|---|---|---|
| ① Kaynak → Toplama | 1: üreticinin belleği; süreç ölürse kuyruktakiler gider → üretimde kalıcı tampon (disk) ya da kaynakta yeniden gönderim | Var: tek süreç, gönderim sırası | Bölünme bu okta değil, bir sonrakinde (Kafka'ya ulaşılamaz): ölçümler kuyrukta bekler, kuyruk dolunca üretim yavaşlar (geri basınç) | — | koddan (`uretici.py`, K-17 düzeltmesi) |
| ② Toplama → Kuyruk | **1** (tek düğüm, RF 1) → **3**, `min.insync.replicas=2` | **Var, ama yalnız bir bölümün içinde** ve yazılma sırası. Anahtar `sensor_id` → sensör başına sıra. Konunun tamamında yok; olay zamanı sırası da değil (B1'de 144 mesaj geri gitti) | Kafka 90 s yokken: kayıp **0** (ölçüldü, `kanit/b8/kesinti-k17f.txt`). Kitin eski üreticisi kuyruğu dolunca 53,5 s'de çöktü, 100.000 mesaj kayboldu (`k17c`). Üretimde: bir düğüm koparsa ISR ≥ 2 sürdükçe yazma sürer, < 2 olursa `acks=all` yazma reddedilir → tutarlılık seçilir (CP) | en az bir kez; idempotent üretici ağ kaynaklı tekrarı önler, uygulama tekrarını (%0,2) değil | ölçüldü (K-07, K-17) · belgeden (ISR davranışı) |
| ③ Kuyruk → Akış işleme | Spark tek süreç (`local[*]`); okuma konumu checkpoint'te, S3'te 1 kopya → çok düğümlü Spark, checkpoint çoğaltılmış depoda | Bölüm içinde offset sırasıyla okunur. Olay zamanı sırası yok → **watermark 2,5 dk**: geç oranı %30'da bile kayıp %0 (ölçüldü, K-13) | Kafka ~68 s yoksa sorgu düşer; `surekli.py` aynı checkpoint'ten **5,1 s**'de yeniden başlatır; 90 s kesintide kayıp **0** (ölçüldü, K-17). A2 tek "veri hattı sessiz" uyarısı basar | en az bir kez (yığın yeniden okunabilir) | ölçüldü (`kanit/b6/`, `kanit/b8/`) |
| ④ Akış işleme → Servis (Delta + konsol) | S3'te **1** (SeaweedFS çoğaltma ayarı yok, varsayılan `000`) → `defaultReplication` ≥ 3 ya da bulut S3 | Delta sürümleri atomik ve sırayla işlenir; okuyan yarım yazma görmez | S3 yavaşlarsa A1 yığını 12 s (ölçüldü, K-18; çözüm `marker.retention=keep` → 0,95 s). S3 tümden kesilirse akış tarafında **ölçülmedi**; beklenen: yazma hata verir, sorgu yeniden başlar, checkpoint ilerlemediği için yığın yeniden işlenir (MERGE idempotent) | **Tablo: etkide tam bir kez** (3 × kill -9: kayıp 0, çift 0) · **konsol: en az bir kez** | ölçüldü (K-14, K-18) · belgeden (SeaweedFS varsayılanı) |
| ⑤ Kaynak → Ham depolama | **1** (SeaweedFS) → ≥ 3 | Dosya içinde üretim sırası; dosyalar arasında yok. Analizler olay saatine göre çalışır | S3 yokken yazma hata verir (A'nın deneyi okuma 22,46 s / yazma 14,87 s sonra DNS hatası, `kanit/z11-kirilma-deney.txt`); üretici yeniden çalıştırılır (aynı `--grup` + `--son-gun` → aynı veri, K-15) | — | ölçüldü (A, Z11) |
| ⑥ Ham → Toplu işleme | **1** → ≥ 3 | Sıra gerekmez (toplu) | Yazma ortasında süreç ölürse: **Parquet** yarım kalır (2.850.003 satır kayıp, hata vermeden eksik okunur), **Delta** atomik kalır (v0 sağlam, 3.000.000 satır) (ölçüldü, Z7) · S3 dönünce 11,06 s'de `healthy`, yeni sürüm yazıldı (Z11) | Delta `overwrite` atomik → yeniden çalıştırmada tam bir kez | ölçüldü (`kanit/z7-delta-deney.txt`, `z11-kirilma-deney.txt`) |
| ⑦ Toplu işleme → MongoDB *(C onayladı)* | **1** (tek `mongod`, replica set yok) → 3 üyeli replica set, `writeConcern: majority` | Sıra gerekmez; her yükleme koleksiyonu baştan yazar | **ölçülmedi.** Kod koleksiyonu silip yeniden yazıyor (`delete_many` + `insert_many`) → yükleme sırasında okuyan boş/eksik görebilir (koddan). Öneri: geçici koleksiyona yaz + `renameCollection` | yeniden çalıştırınca aynı sonuç (üzerine yazma) | koddan (`servis/pano_api.py`, `z6_mongo_yukle_olcum.py`) |
| ⑧ Servis → Sunum *(C onayladı)* | — (okuma) | Pano en yeni pencereyi gösterir (`ORDER BY pencere_bit DESC`) | Delta 30 s'de bir yazıldığı için pano 30–50 s geride (C, bölüm 9). Mongo yoksa: sayfa (`GET /`) 0,018 s'de HTTP 200 döner, ama `/api/ozet` ve `/api/anomaliler` istemcinin 25 s beklemesinde yanıt vermez (PyMongo sunucu seçim zaman aşımı varsayılanı 30 s, belgeden); Mongo yeniden başlayınca 4,2 s içinde 200 sensör okunur (ölçüldü, `kanit/c_z11_mongo_deney.txt`) | okuma | bölüm 9 (pano), bölüm 11 satır 10 |

## 3.3 Kitin tek bilgisayar sadeleştirmeleri ve üretimde olması gereken (Tablo 3.3)

| Sadeleştirme (kitte) | Neden sorun | Üretimde | Dayanak |
|---|---|---|---|
| Tek Kafka düğümü, `replication.factor=1` (`KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1`) | düğüm ölünce konu ve okuma konumları gider; `acks=all` = `acks=1` olur (B2'de hız farkı %1,6'nın altında) | 3 düğüm, RF 3, `min.insync.replicas=2`, rack/bölge dağılımı | ölçüldü (K-07) · belgeden |
| SeaweedFS tek düğüm, çoğaltma yok | disk ya da süreç kaybında ham veri, Delta tabloları ve checkpoint gider | `defaultReplication` ≥ 3 ya da bulut nesne deposu | belgeden |
| Spark `local[*]`, tek sürücü; A1 sürücü belleği 1 GB | kartın ~2,79 katında A1 `OutOfMemoryError` ile kapandı (K-19) | küme yöneticisi (YARN/Kubernetes), 2 GB+ ya da RocksDB durum deposu | ölçüldü (K-19) · çözüm ölçülmedi |
| MongoDB tek `mongod` | düğüm ölünce servis durur; `majority` yazma yok | 3 üyeli replica set | belgeden |
| Güvenlik kapalı (Kafka PLAINTEXT, S3 sabit anahtar, Mongo şifresiz) | ağdaki herkes okur/yazar; sensör verisi kişisel değil ama işletme verisi (KVKK notu, C) | TLS + SASL (Kafka), IAM/anahtar döndürme (S3), kimlik doğrulama (Mongo) | koddan (`docker-compose.yml`) |
| Tek üretici süreci, 1.896 olay/s'de doyuyor | kartın tepe hızına (4.000/s) tek süreç yetmez; K-19'da iki üretici kullanıldı | üretici başına bölüm, çok süreç | ölçüldü (K-19) |

## 3.4 Sunumda (ilk slayt, C anlatır) bu şemayla ilgili sorulabilecekler
- *"Kaç kopya?"* → Kitte her yerde 1. Üretimde Kafka 3 (`min.insync=2`), nesne deposu 3, Mongo replica set 3. Tablo 3.3.
- *"Sıra nerede garanti?"* → Yalnız Kafka bölümünün içinde ve yazılma sırası; sensör başına (anahtar `sensor_id`). Olay zamanı sırası
  hiçbir yerde yok, onu watermark (2,5 dk) karşılıyor.
- *"Kafka koparsa?"* → Ölçtük: 90 s kesintide kayıp 0; sorgular 5,1 s'de kendini yeniden başlattı (K-17). Üretimde ISR < 2 olursa yazma reddedilir.
- *"Uçtan uca tam bir kez mi?"* → Tabloya etkide tam bir kez (MERGE + checkpoint; 3 × kill -9 ile ölçüldü), konsol uyarısı en az bir kez.

