<div class="kapak">
<h1>BSM 461 — BÜYÜK VERİ SİSTEMLERİ<br>DÖNEM PROJESİ FİNAL RAPORU</h1>
<p class="alt-baslik">Uçtan Uca IoT Sensör Ağı Telemetri, Anomali Tespiti ve Servis Mimarisi</p>

<table class="kapak-tablo">
  <tr><th>Grup Kodu / Şube</th><td><strong>B231210065</strong> · Şube 1A (2026–2027 Güz)</td></tr>
  <tr><th>Proje Şablonu</th><td>Şablon 3 — IoT Sensör Ağı (<code>iot</code>)</td></tr>
  <tr><th>Ekip Üyeleri ve Roller</th><td>
    • <strong>Eren Kartal</strong> (<code>B231210065</code>) — Rol B: Akış Hattı (Kafka, Spark Streaming A1/A2, Z8)<br>
    • <strong>Ali Selman Erkan</strong> (<code>B231210103</code>) — Rol A: Toplu İşleme ve Depolama (Parquet, Delta, Z2/Z4/Z5/Z7)<br>
    • <strong>Ali Halit Örnek</strong> (<code>B231210385</code>) — Rol C: Veri Kalitesi, Servis Deposu, Pano ve Rapor (Z1/Z3/Z6/Z9/Z10)
  </td></tr>
  <tr><th>GitHub Deposu</th><td><code>https://github.com/MaviMakumba/BSM461_Proje_1A_B231210065</code></td></tr>
  <tr><th>Teslim Commit Kimliği</th><td>`e1347e3` (güncel `main` — 11 Ara'da `git tag teslim` ile güncellenecek)</td></tr>
</table>

<h3>Senaryo Kartı (<code>kanit/senaryo.txt</code>)</h3>
<pre class="senaryo-kutu">SENARYO KARTI · grup B231210065 · şablon iot
────────────────────────────────────────────────────────────────
Sistem             bir sensör ağı
Ortalama hız       saniyede 2.000 ölçüm
Tepe yük           en yoğun saatte ortalamanın 2 katı
Uyarı süresi       akış sorusunun cevabı en geç 5 saniyede çıkmalı
Geç veri           olayların %15'i en fazla 2 dakika geç gelir
Kayıp sınırı       sayıma girmeyen (geç kalıp atılan): olayların en fazla %0.1'i
Saklama            ham veri 30 gün saklanır
Servis sorgusu     p99 en fazla 2000 ms
────────────────────────────────────────────────────────────────
Bu kart sizin sisteminizin GERÇEK koşullarıdır. Ölçek (Z1), Kafka bölüm sayısı ve watermark (Z8),
servis deposu (Z6) kararlarınızı bu sayılara dayandırın. Kitteki veri bu sistemin bilgisayarınıza
sığacak kadar küçültülmüş bir örneğidir: hızı --hiz ile siz seçersiniz; geç veri oranı ve gecikmesi
bu karttaki gibidir. Koşullar birbiriyle çelişebilir — hangisinden ödün verdiğinizi gerekçelendirin.</pre>
</div>
<div class="sayfa-sonu"></div>


# 2. Özet

**Sistem.** 200 IoT sensöründen saniyede 2.000 ölçüm (tepe 4.000) gelen bir sensör ağı için uçtan uca bir veri hattı kurduk:
Kafka 4.0 (3 bölüm, anahtar `sensor_id`) → Spark 3.5.3 Structured Streaming → Delta Lake 3.2.1 tabloları; ham veri SeaweedFS (S3)
üzerinde JSONL → temiz Parquet → Delta; toplu özetler MongoDB 7.0'da; canlı pano DuckDB `delta_scan` ile (bölüm 3, Şekil 3.1).

**Dört soru.**
- Akış A1: son 10 dakikada normal dışı davranan sensör hangisi? (bölgesinin o saatteki tabanından sapan ölçümlerin oranıyla; cevap ≤ 5 s)
- Akış A2: hangi sensör sustu (veri göndermeyi bıraktı)? (cevap ≤ 5 s)
- Toplu T1: sıcaklık, nem ve titreşim gün içinde bölgelere göre nasıl değişiyor?
- Toplu T2: anomali ve veri kaybı oranı sensör modeli ve kurulum yılına göre nasıl farklılaşıyor?

**En önemli üç bulgu** *(A onayladı, 8 Ara; parantezdeki bölüm numaraları yönergenin 13 başlığına göredir, `RAPOR-DUZENI.md`)*:
1. **Akış kartın sınırlarını tutuyor, nerede kırıldığı da ölçüldü.** A1 40/40 arıza atağında en çok 3,67 s'de uyardı (sınır 5 s);
   watermark 2,5 dk ile geç oranı %30'da bile kayıp %0; 3 × `kill -9` sonrası tabloda kayıp 0, çift 0 (etkide tam bir kez). Kafka 90 s
   kesildiğinde kitin üreticisi 53,5. s'de çöküp 100.000 mesaj kaybediyordu; geri basınç ve sorgu yeniden başlatmayla kayıp 0'a indi.
   Kartın ~2,79 katında A1'in 1 GB belleği doluyor (bölüm 8, 11).
2. **Parquet yarım yazmayı sessizce yutuyor, Delta yutmuyor.** 3.000.000 satırlık yazma ortasında süreç öldürülünce Parquet tablosu
   hata vermeden 2.850.003 satır eksik okundu; Delta tablosu atomik olarak eski sürümde kaldı (bölüm 5, Z7).
3. **Kirli verinin payı küçük ama ölçülü.** 3.000.000 kayıttan 6.050 birebir tekrar ve 6.038 karantina ayrıldı; temiz veri 2.987.912
   kayıt (%99,597). Ham JSONL'i Parquet + Zstd diskte %91,9 küçülttü (410,66 → 33,13 MiB; temiz Parquet katmanında %81,2);
   servis sorguları p99 0,47 ms (hedef 2.000 ms) (bölüm 5, 9, 10).


# 3. Mimari: Doldurulmuş Omurga Şeması ve Garanti Tablosu (Z0)

﻿# Bölüm 2 — Uçtan Uca Mimari ve Teknoloji Seçimleri (Üye C)

## 2.1 Lambda / Delta Birleşik Veri Akışı
Sistem; yüksek hacimli ham olayların kayıpsız karşılanması, hem akış (streaming) hem toplu (batch) işlerin aynı ACID tablo katmanına yazması ve düşük gecikmeli sorgulanması için 5 katmanlı kurgulanmıştır:

1. **Olay Günlüğü (`Apache Kafka 4.0`, KRaft):** Sensör telemetrisini `sensorler` konusunda (`3` bölüm, `sensor_id` anahtarıyla) toplar.
2. **Nesne Deposu (`SeaweedFS S3`):** `ham` (JSONL), `islenmis` (temiz Parquet + karantina) ve `tablolar` (Delta Lake) kovalarını barındırır.
3. **Toplu ve Akış İşleme (`Apache Spark 3.5.3`):** Toplu temizleme/analiz (`Z2–Z5`, `Z10`) ile yapısal akış işlerini (`A1`, `A2`) yürütür.
4. **ACID Tablo Katmanı (`Delta Lake`):** Eşzamanlı `MERGE` güncellemeleri, şema koruması ve zaman yolculuğu (`Time Travel`) sağlar.
5. **Servis Deposu ve Pano (`MongoDB 7.0` + Python REST API):** Ön-hesaplanmış özetleri ve canlı Delta tablolarını (`delta_scan`) milisaniye altında sunar.

﻿# Mimari: doldurulmuş omurga şeması ve garanti tablosu (Z0)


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
| ⑧ Servis → Sunum *(C onayladı)* | — (okuma) | Pano en yeni pencereyi gösterir (`ORDER BY pencere_bit DESC`) | Delta 30 s'de bir yazıldığı için pano 30–50 s geride (C, bölüm 9). Mongo yoksa: HTML kabuğu HTTP 200 döner, API uçları PyMongo 30 sn seçim zaman aşımına düşer; Mongo yeniden başlayınca 4,2 sn içinde toparlanır (`kanit/c_z11_mongo_deney.txt`) | okuma | C'nin bölüm 4 ve 9'u |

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


# 4. Ölçek ve Eşik Kararı (Z1)

﻿# Bölüm 1 — Problem Tanımı, Senaryo Kartı ve Kapasite Planlaması (Üye C)

## 1.1 Senaryo ve İş Gereksinimleri
Bu projede Türkiye genelinde **7 coğrafi bölgeye** dağılmış **200 IoT sensöründen** (`KM-5`, `TX-100`, `TX-200`) gelen sıcaklık, nem ve titreşim telemetrisini hem gerçek zamanlı uyarı hem de geriye dönük toplu analiz için işleyen uçtan uca bir büyük veri mimarisi tasarlanmıştır.

| Parametre | Hedef / Değer | Mimari Etkisi |
| :--- | :---: | :--- |
| Ortalama olay hızı | `2.000 olay/sn` | Günlük `172.800.000` olay |
| Tepe (peak) yük | `4.000 olay/sn` (`×2`) | `~4,59 Mbps` tepe ağ bant genişliği |
| Uyarı gecikme sınırı | `≤ 5 sn` | Hızlı yol (2 sn tetikleyici) zorunluluğu |
| Geç veri profili | `%15` olay, `≤ 2 dk` | Watermark ayarı ve geç veri kayıp dengesi |
| Kayıp sınırı | `≤ %0,1` | `2,5 dk` watermark ile `%0,00` kayıp |
| Saklama süresi | `30 gün` | Sıkıştırılmış sütunlu depolama (Parquet + Zstd) |
| Servis deposu gecikmesi | `p99 ≤ 2.000 ms` | İndekslenmiş MongoDB özet koleksiyonları (`p99 = 0,47 ms`) |

## 1.2 Ölçek ve Kapasite Hesabı (Z1)
K-15 kanonik veri kümesi (`3.000.000` olay, `410,66 MB`) üzerinden yapılan ölçümlerde olay başı ortalama ham JSON boyutu **`143,53 bayt`** olarak hesaplanmıştır (`kanit/c_tani_olcek_kirli.txt`):

- **Günlük olay sayısı:** $2.000 \times 86.400 = \mathbf{172.800.000\text{ olay/gün}}$
- **Günlük ham veri hacmi:** $\mathbf{23,10\text{ GB/gün}}$
- **30 günlük ham veri hacmi:** $\mathbf{692,98\text{ GB}}$ (3 kopya S3/HDFS replikasyonu ile **`2.078,95 GB`** / `~2,08 TB`)
- **Parquet + Zstd sonrası 30 günlük hacim:** `%81,2` (temiz katman) – `%91,93` (ham sıkıştırma) tasarrufla tek kopyada **`~56–130 GB`** aralığına iner.


# 5. Depolama: Biçim, Nesne Deposu ve Tablo Biçimi (Z2, Z4, Z7)

## 5.1 Biçim ve Sıkıştırma Karşılaştırması (Z2)
K-15 kanonik verisi (`s3a://ham/iot/tarih=*/*.jsonl`, `3.000.000` satır, `14` dosya) üzerinde ham `jsonl` ile eşit `14` dosyaya yazılan `parquet_snappy`, `parquet_zstd` ve `parquet_gzip` karşılaştırıldı (`kanit/z2-k15-olcum.txt`):

| Biçim | Dosya | Boyut (Bayt) | Boyut (MiB) | Tasarruf | Yazma (sn) | Okuma Ort. (sn) | Okuma Med. (sn) | Hızlanma (Ort. / Med.) |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `jsonl` | 14 | 430.604.846 | 410,66 | %0,00 | — | 1,608 | 1,631 | 1,00x / 1,00x |
| `parquet_snappy` | 14 | 46.346.012 | 44,20 | %89,24 | 8,40* | 0,637 | 0,543 | 2,52x / 3,00x |
| `parquet_zstd` | 14 | 34.743.336 | 33,13 | %91,93 | 4,55 | 0,457 | 0,447 | 3,52x / 3,65x |
| `parquet_gzip` | 14 | 33.884.530 | 32,31 | %92,13 | 5,40 | 0,436 | 0,428 | 3,69x / 3,81x |

*\*İlk yazım (`parquet_snappy`) JVM JIT ve S3 bağlantı havuzu ısınmasını içerir.*

Sütunlu Parquet yapısı sayesinde en yavaş Parquet seçeneği (`parquet_snappy`) bile `jsonl`'ye göre ortalamada `2,52x` (medyanda `3,00x`) hızlandı. Yerel SeaweedFS S3A katmanında HTTP nesne aktarım maliyeti CPU sıkıştırma/açma maliyetine baskın çıktığı için daha küçük boyuta inen `parquet_zstd` (`33,13 MiB`) ve `parquet_gzip` (`32,31 MiB`), `parquet_snappy` (`44,20 MiB`) karşısında okumada da öne geçti. `gzip` depolamada `0,82 MiB` daha küçük ve okumada `0,021 sn` daha hızlı olmakla birlikte, `zstd` yazmada `%15,7` daha hızlı (`4,55 sn` vs `5,40 sn`) olduğu için sonraki aşamalarda varsayılan codec olarak seçildi.

## 5.2 Bölümleme ve Küçük Dosya Compaction (Z4)
`tarih` sütununa göre bölümlenmiş `Parquet + Zstd` verisinde `280` küçük dosya (`ort. 131,7 KiB`, toplam `36,00 MiB`) ile compaction sonrası `14` dosya (`ort. 2,35 MiB`, gün başına 1 dosya, toplam `32,85 MiB`) karşılaştırıldı (`kanit/z4-compaction-olcum.txt`):
- Dosya sayısı `280 → 14` (`20,0x` azalma) ile metadata/footer yükünün azalmasına bağlı olarak toplam boyutta ek `%8,75` küçülme elde edildi.
- 14 günlük tam taramada küçük dosyalı ilk tekrar soğuk başladığı için (`2,037 sn`; sonraki tekrarlar `1,007 sn` ve `0,996 sn`) compaction hızlanması **ortalamadan `3,21x`** (`1,346 → 0,419 sn`), soğuk ilk tekrar etkisinden arındırılmış **medyandan `2,47x`** (`1,007 → 0,408 sn`) olarak ölçüldü.
- `2026-11-15` tek gün sorgusu ortalamada `0,323 → 0,230 sn` (`1,41x`), medyanda `0,317 → 0,214 sn` (`1,48x`) hızlandı; kompakt katmanda `14 gün → 1 gün` partition pruning `1,83x` (ort.) / `1,91x` (med.) ek hızlanma verdi.
- 280 küçük dosyanın paralel yazımında (`26,08 sn`) 16 yazıcı `1 GiB` varsayılan heap sınırında row-group küçültme uyarısı üretirken, `14` dosyalık compaction `3,74 sn`'de uyarı üretmeden tamamlandı.

## 7.1 Delta Lake Time Travel ve Kesilen Yazma (`SIGKILL`) Deneyi (Z7)
`s3a://islenmis/z7_deney/delta_tt` üzerinde `2026-11-15` verisi (`v0`, `214.285` satır, `Akdeniz: 31.220`) yazıldıktan sonra hatalı `DELETE FROM ... WHERE bolge = 'Akdeniz'` (`v1`, `183.065` satır, `Akdeniz: 0`) çalıştırıldı. `versionAsOf=0` (`1,56 sn`) ile önceki sürüm doğrulandı ve `RESTORE TABLE ... TO VERSION AS OF 0` (`v2`, `6,22 sn`) ile `214.285` satır (`Akdeniz: 31.220`) eksiksiz geri yüklendi (`kanit/z7-delta-deney.txt`).

`3.000.000` satırlık `overwrite` işlemi sırasında sürece `SIGKILL` gönderildiğinde:
- **Parquet (`v2` committer):** `_SUCCESS=False` oluştu ve mevcut `v0` silinip yarım yazılan `149.997` satır kaldı (`2.850.003` satır kayıp; okuma hata vermeden eksik veri döndürdü).
- **Delta Lake:** S3'te 3 adet yetim `.parquet` dosyası kalmasına rağmen `_delta_log` içinde yeni sürüm onaylanmadığından tablo atomik olarak `v0_saglam` (`3.000.000` satır) durumunda kaldı.


# 6. Bölümleme, Çoğaltma ve Tutarlılık (Z3)

## 3.2 Sıcak Nokta (Data Skew) ve Tuzlama Analizi (Z3)
`200` sensör anahtarı üzerindeki olay dağılımı ölçüldüğünde (`kanit/c_z3_sicak_nokta.txt`):
- En az olay: **`10.673`**, ortanca: **`15.382`**, en çok: **`15.777`** (`sensor-163`).
- Çarpıklık oranı (`en çok / ortanca`) yalnızca **`1,03×`** çıkmıştır.
- Spark 3.5 (`AQE kapalı`, `16` shuffle bölümü) üzerinde tuzlamasız toplama **`1,97 sn`**, `N=10` iki aşamalı tuzlamalı toplama ise **`2,24 sn`** (`+0,26 sn` ek shuffle maliyeti) sürmüştür. Belirgin bir anahtar çarpıklığı olmadığı için üretim hattında tuzlama uygulanmamıştır.

## 6.2 Konu tasarımı: bölüm sayısı, anahtar, sıralama (K-05, K-06)

**Bölüm sayısı = 3.** 20.000 olaylık yığın (tepe × 5 s) farklı bölüm sayılarıyla işlendi:

| Bölüm | 1 | **3** | 6 | 12 |
|---|---|---|---|---|
| Ortalama işleme (ms) | 617 | **507** | 516 | 508 |
| Denge, `sensor_id` (en dolu ÷ ortalama) | – | **1,064** | 1,399 | 1,450 |

- Hepsi 5.000 ms sınırının çok altında; 3'ten sonra hız kazancı yok.
- Bölüm arttıkça denge bozuluyor, çünkü 200 anahtar az.
- 3 bölüm, ileride üç okuyucuya (makineye) bölmeye izin veriyor. Bölüm sayısı sonradan azaltılamaz; artırılırsa anahtar→bölüm eşlemesi değişir.
- 3 bölümde 20.000 olay 507 ms'de işlendi (hesap: ≈ 39.000 olay/s, tepenin ~10 katı). Yük bunun ötesine çıkarsa bölüm artırımı ve çok makine gerekir.

**Anahtar = `sensor_id`.** Aynı anahtar aynı bölüme düşer ve o bölümde yazılma sırasıyla durur. 3 bölümde denge:

| Anahtar | Denge (en dolu ÷ ortalama) |
|---|---|
| **`sensor_id`** | **1,064** |
| anahtarsız | 1,007 |
| `bolge` | 1,700 (bir bölüm diğerinin ~4 katı) |

Anahtarsız yazım en dengelisidir, ama sensör başına sıra kalmaz. `sensor_id` neredeyse aynı dengeyi sıra garantisiyle veriyor.

**Sıralama nerede geçerli?**
- Yalnızca bir bölümün içinde ve **yazılma** sırası olarak. Konunun tamamında sıra yoktur.
- Olay zamanı sırası da değildir: B1'de 144 mesaj olay saatinde geri gitti.
- Dürüst sınır: A1 ve A2 sensöre göre gruplarken veriyi yeniden dağıtıp olay saatine göre işler; bu yüzden sonuçları anahtar seçimine bağlı değildir.

Anahtarın getirisi şunlardır:
- Kafka'yı doğrudan okuyan başka tüketiciler için sensör başına sıra.
- Aynı sensörün tekrar kopyalarının aynı bölüme düşmesi (§6.6).
- İleride "her sensörün son durumu" için log compaction imkânı.

**Bulgu (doğrulandı, `kanit/b8/bolumleyici-dogrulama.txt`):** Aynı anahtar Python üreticisinde ve Java istemcisinde farklı bölüme düşebiliyor
(denge 1,105 ↔ 1,064). Python üreticisinin yazdığı 201 anahtarın:
- 201'i librdkafka'nın `crc32 % 3` formülüyle uyuşuyor;
- yalnız 59'u Java'nın `murmur2 % 3` formülüyle uyuşuyor.

Sonuç: aynı konuya iki farklı istemciyle yazılırsa anahtar başına sıra garantisi bozulur. Tek üretici kullandığımız için bizde bu risk yok.

**Çoğaltma:** Kitte tek Kafka düğümü olduğu için replika 1. Üretimde replika 3 ve `min.insync.replicas=2` olmalıdır (öneri; kitte ölçülemez).

## 6.3 Üretici ayarları: `acks=all` + idempotent (K-07)

| Ayar | Ne sağlar | Bedel |
|---|---|---|
| `acks=all` | Mesaj, eşzamanlı bütün kopyalar yazınca onaylanır → düğüm çökmesinde kayıp yok | Her mesajda en yavaş kopya beklenir |
| idempotent | Ağ hatasında yeniden gönderilen mesaj ikinci kez yazılmaz (üretici kimliği + sıra numarası) | Küçük üst bilgi |

**Ölçüm (B2):** Dört ayar kombinasyonunun hızı 47.839–48.623 olay/s; fark %1,6'nın altında. Kitte fark çıkmamasının üç nedeni var:
1. Replika 1 olduğu için `all` = `1`.
2. Darboğaz Kafka değil, Python üreticisi.
3. Ağ hatası olmadığı için yeniden deneme yok.

**Faydası B8'de ölçüldü (`kanit/b8/kesinti-k17*.txt`):** Kafka 20 s durdurulup başlatıldı.
- `acks=0` ile 1 ölçüm sessizce kayboldu (583.945 üretildi → 583.944 Kafka'da; tek koşu).
- `acks=all` ile üç koşuda kayıp 0.

**Sınır:** `acks` yalnız Kafka'ya gönderilmiş mesajı korur, üreticinin yerel kuyruğundakini korumaz. Kafka 90 s kapalı kalınca kitin üreticisi
kuyruk dolduğu için çöktü ve 100.000 mesaj kayboldu (§8.3, K-17).

**Idempotent üretici tekrarı neden önlemiyor?** Verideki tekrarlar (~%0,2) ağ kaynaklı değil, uygulama düzeyinde: aynı olay iki ayrı `send` ile
gönderiliyor. Kafka bunları iki ayrı mesaj görür; ayıklama Spark'ta yapılır (§6.6).


# 7. Toplu Hat (Z5)

## 5.3 Spark Yürütme Planı ve Optimizasyonu (Z5)
`s3a://islenmis/z4_deney/kompakt` (`3.000.000` satır) ile `s3a://tablolar/iot_t1` (`2.352` satır) birleştirilip `bolge` ve `sensor_id` bazında sapma hesabı yapılan sorguda (`207 grup / 2.990.321 eşleşen ölçüm`) `local[8]` ve `4g` heap ile üç yapılandırma ölçüldü (`kanit/z5-spark-opt-olcum.txt`, `kanit/z5-explain-planlari.txt`; Spark UI görüntüleri aynı koşudan alınmıştır):

| Yapılandırma | Join / Plan Özeti | Tekrar 1 (sn) | Tekrar 2 (sn) | Tekrar 3 (sn) | Ortalama (sn) | Medyan (sn) | Baz'a Hız (Ort. / Med.) |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| `baz_sortmerge_200` | `SortMergeJoin=1`, `Exchange=4` | 11,333 | 7,134 | 8,834 | 9,101 | 8,834 | 1,00x / 1,00x |
| `varsayilan_spark` | `BroadcastHashJoin=1`, `Exchange=2` | 4,428 | 4,275 | 3,560 | 4,088 | 4,275 | 2,23x / 2,07x |
| `optimize_rol_a` | `BroadcastHashJoin=1`, `Exchange=2`, `shuffle=16` | 3,514 | 3,408 | 3,176 | 3,366 | 3,408 | 2,70x / 2,59x |

Varsayılan `1 GiB` heap + 16 iş parçacığı ortamında `dropDuplicates` shuffle aşaması `OutOfMemoryError` ile kesildiği için bellek/paralellik `4g` ve `local[8]` olarak yapılandırıldı. Hızlanmanın ana bölümü (`SortMergeJoin → BroadcastHashJoin`, `Exchange: 4 → 2`) AQE açıkken Spark 3.5 tarafından otomatik seçilmekte olup, `optimize_rol_a` tarafındaki açık `broadcast` ve `shuffle.partitions=16` ayarı plan kararlılığını garanti ederken Spark varsayılanının üzerine ek `1,21x` ortalama (`1,25x` medyan) kazanç sağlamıştır. Spark UI görüntülerinde (`kanit/z5-spark-ui-baz-karsilastirma.png`, `kanit/z5-spark-ui-optimize.png`) `baz_sortmerge_200` aşamasındaki 608 görevlik yük ile düşük bölümlü görev dağılımı doğrudan görülmektedir.

### 7.2 Toplu Temizleme ve Boyut Zenginleştirme Akışı (Bronz → Gümüş → Altın)
Toplu işleme hattı üç aşamada yürütülür: (1) `s3a://ham/iot/*/*.jsonl` ham günlüklerinden tam tekrarların (`dropDuplicates`) ve fiziksel sınır dışı kayıtların ayrıştırılması (`is/z10_temizle.py`, `36,97 sn`), (2) temiz `2.987.912` kaydın `sensorler.csv` boyut tablosuyla `BroadcastHashJoin` üzerinden zenginleştirilerek `tarih` bölümlemeli Parquet biçiminde `s3a://islenmis/iot/temiz` katmanına yazılması ve (3) `iot_esik` (`504` satır), `iot_t1` (`168` bölge×saat özeti) ve `iot_t2` (`39` model×yıl özeti) analitik tablolarının Delta Lake biçiminde üretilerek servis katmanına aktarılması.


# 8. Akış Hattı (Z8)

## 6.1 Senaryo kartı ve ana gerilim

| Hız | Tepe | Uyarı | Geç veri | Kayıp sınırı |
|---|---|---|---|---|
| 2.000 ölçüm/s | ×2 = 4.000/s | **5 s** | olayların %15'i en çok **2 dk** geç | ≤ %0,1 |

Az ölçüm kaybetmek için geç gelen ölçümü 2 dakika beklemek gerekir; uyarı ise 5 saniyede çıkmalıdır. Çözümümüz bu iki işi **iki ayrı ana**
ayırmaktır: uyarı, pencerenin kapanmasını beklemeden her 2 saniyelik yığında güncellenen sayımdan çıkar (`update` kipi). Kesin sayı ise
watermark geçince oluşur. Böylece uzun watermark yalnız belleği büyütür, uyarıyı geciktirmez (§8.1).

**Hat:** `uretici.py` → Kafka konusu `sensorler` (3 bölüm, anahtar `sensor_id`) → iki Spark Structured Streaming işi:
- **A1** "son 10 dk'da normal dışı sensör" (`is/akis/a1_anomali.py`),
- **A2** "susan sensör" (`is/akis/a2_susan.py`).

Her iş iki yola ayrılır:
- **hızlı yol:** her 2 s'de (A2'de 1 s) konsola uyarı;
- **kayıt yolu:** her 30 s'de Delta tablosuna MERGE (`s3a://tablolar/akis_iot_a1`, `akis_iot_a2`).

Checkpoint'ler `s3a://islenmis/_checkpoint/iot/` altındadır.

## 6.4 A1 — "son 10 dakikada normal dışı sensör" (K-08, K-09a–e)

**Normal dışı ölçüm (K-09a, A ile ortak; T2 aynı tabloyu kullanır):** Ölçüm, kendi bölgesinin o saatteki medyanından **5 × dirençli ss**'den
fazla saparsa anomalidir (dirençli ss = 1,4826 × MAD).
- Eşik tablosu 7 bölge × 24 saat × 3 ölçü = 504 satırdır.
- A'nın Spark tablosu B'nin bağımsız DuckDB hesabıyla 504/504 satırda aynı çıktı (fark 0,0).
- 3σ kuralı nemde sıçrama yokken ölçümlerin %0,25'ini işaretliyordu (k = 4'te %0,005). Bölge×saat tabanında k = 4/5/6 için oran %0,40'ta sabit kaldı (plato).

**Normal dışı sensör (K-09b–e):** Tek sıçrama sensörü normal dışı yapmaz.
- Toplu veride 190 sağlam sensörün sıçrama oranı %0,2–0,4; bu bağımsız ölçüm hatası.
- Arızalı 10 sensörde oran %2,0–2,7 ve sıçramalar kümeli.

Kural, ölçümle üç adımda bulundu:

| Adım | Kural | Sonuç (kanıt) |
|---|---|---|
| K-09c | 10 dk sabit pencere, oran > %1 ve ≥ 12 sıçrama | 600 sensör-pencerede yanlış alarm 0; sağlam sensörün oran > %1 iken en çok 8 sıçraması (`kanit/b3/oran-analiz.txt`) |
| K-09d `enj1` | aynı kural, 40 arıza atağı enjekte (pencerenin 5./300./570./595. s'sinde) | 40/40 yakalandı, medyan 4,44 s, **en çok 6,34 s**, 5 s içinde 27/40, yanlış alarm 1 |
| K-09e | 7 kural aynı 5.713.756 mesajla çevrimdışı karşılaştırıldı → **1 dk kayan pencere (10 s adım), oran > %1 ve ≥ 15 sıçrama** | canlı `enj2`: **40/40, medyan 2,81 s, en çok 3,67 s, 40/40 ≤ 5 s, yanlış alarm 0** |

**Neden kayan pencere?** 10 dakikalık sabit pencerede oranın paydası pencere boyunca 0'dan ~5.700'e büyüyor (tam pencerede sensör başına ortalama 5.698 ölçüm). Bu iki sorun çıkarıyordu:
- Pencere sonunda başlayan atak oranı geç yükseltiyordu: 6,34 s, kart aşıldı.
- Pencere başında birkaç sıçrama oranı şişiriyordu: 1 yanlış alarm.

1 dk'lık kayan pencere ikisini de çözdü.

**Neden 15 sıçrama?** Sağlam 190 sensörün herhangi bir 60 saniyedeki en çok sıçraması 10; atakta dakikada ~600 sıçrama var
(`kanit/b3/k09e-marj.txt`). 15, sağlamın 5 üstündedir ve 12'ye göre tespite yalnız 0,3 s ekler.

"Son 10 dakika" sorusu raporlamada korunur: `akis_iot_a1` satırı 10 dk rapor penceresi başınadır ve o 10 dakikada kural en az bir kez tetiklendiyse
`esik_asildi` = 1 olur.

**Arıza enjeksiyonu neden?** Toplu veride gerçek arıza günde bir kez geliyor. Enjeksiyonun dayanağı şöyle:
- Atağın şekli veriden ölçüldü: sıçrama payı medyan %50,5, gerçek sapma büyüklükleri.
- Kafka'dan geri okunan enjeksiyon payı %51,5–53,9.
- Sınırı: atak sırasında o 10 sensörün mesaj hızı ikiye çıkıyor; oran ve sapma gerçek, hız değil.

**Trigger = 2 s (K-08):** En kötü uyarı gecikmesi şöyle ölçüldü:

| Trigger | En kötü gecikme |
|---|---|
| 1 s | 1,77 s |
| **2 s** | **2,43 s** |
| 5 s | 5,65 s (26 yığının 18'i 5 s'yi aştı) |

Kitin varsayılanı olan 10 s kartı ihlal eder.

## 6.5 A2 — susan sensör (K-10, K-10b)

A2 **gelmeyen** veriyi arar. Spark gelmeyen anahtar için satır üretmez. Bu yüzden her yığında sensör listesi (`sensorler.csv`) ile bir
"son görülme" tablosu karşılaştırılır (`foreachBatch`).

İki tasarım kararı ölçümle zorunlu oldu:
1. **Son görülme = sensörün en büyük olay saati** (varış saati değil). Sensör sustuktan sonra eski ölçümleri ~2 dk boyunca geç gelmeye devam
   ediyor; varış saatine bakan kural susmayı 98–118 s geç gördü (B4).
2. **"Şimdi" = bütün sensörlerdeki en yeni olay saati** (duvar saati değil). Hat takılırsa "şimdi" de durur ve 200 sensöre birden yanlış alarm çıkmaz.
   Bu tasarım Kafka kesintisinde sınandı: altı koşuda kesinti kaynaklı sensör alarmı 0 (K-17).

**Yöntem yarışı (`kanit/b4/a2-sonuc-yaris1.txt`; 30 dk, 3,5 M mesaj, iki yöntem aynı işte aynı veride):**

| | **Tablo + sensör listesi (seçilen)** | Spark durumlu zaman aşımı (`applyInPandasWithState`) |
|---|---|---|
| Yakalanan | **7/7** | 5/7 |
| Yanlış alarm | 0 | 0 |
| Gecikme (son ölçüm → alarm) | **4,6 / 5,0 / 5,1 s** | 7,3 / 7,9 / 8,2 s |
| Kaçırdığı | — | baştan susan sensor-057 ve hiç göndermeyen sensor-001 |

Pencerede sayım yöntemi ölçülmeden elendi: gelmeyen sensör için satır hiç oluşmaz.

**Eşik ve yoklama aralığı (K-10b):**
- Doğrulama koşusunda (`dog1`) bir susma 6,3 s'de yakalandı.
- Gecikme üç parçaya ayrıldı: eşik + bir sonraki yoklamaya kadar bekleme (0…T) + işleme (B4–B7 koşularında 25 susmada 0,34–1,22 s). Eski ayarın (eşik 4 s, yoklama 2 s) tavanı ~7 s'ydi.
- Sağlam sensörde görülen en uzun sessizlik **2,15 s** (220 senaryoluk benzetim, `kanit/b6/k10b-benzetim.txt`).

| Eşik / yoklama | Koşu ortası susma (en az / medyan / en çok) | Yanlış alarm | A1'in 2 s'yi aşan yığını |
|---|---|---|---|
| 4 s / 2 s (`dog1`) | 4,5 / 5,0 / 6,3 s | 0 | %0,3 |
| **3 s / 1 s (`k10b1`, seçilen)** | **4,2 / 4,3 / 4,4 s** | 0 | %9 |
| 3 s / 0,5 s (`k10b2`) | 3,1 / 3,4 / 3,5 s | 0 | %19 |

Yarım saniyelik yoklama bir saniye daha kazandırıyor, ama aynı makinedeki A1'in yavaşlayan yığınlarını iki katına çıkarıyor. 3 s / 1 s kartı tutuyor.

**Sınırlar:**
- Koşu başında zaten susan sensörler, işin açılışından 5,4 s sonra bulunur (tek seferlik).
- Eşik üretim hızına bağlıdır: daha yavaş hızda sağlam sessizlik uzar.

## 6.6 Yazma biçimi ve tekrar ayıklama (K-11a, K-12)

**Hızlı yol / kayıt yolu (K-11a, `kanit/b5/k11a-sonuc.txt`).** İlk tasarım her 2 saniyelik yığında Delta tablosuna da yazıyordu:

| | Yazmasız | Append her yığında | MERGE her yığında |
|---|---|---|---|
| Yığın süresi medyan / en çok | **1,2 / 3,5 s** | 16,0 / 19,7 s | 17,3 / 18,3 s |
| 2 s'yi aşan yığın | %2 | %100 | %100 |

Akış dışında tek başına 200 satırlık bir MERGE bile 1,0–1,3 s sürüyor. Bu yüzden uyarı her 2 s'de konsola, tablo 30 s'de bir MERGE ile yazılıyor.

Doğrulama koşusunda (`dog1`, 25 dk, A1 + A2 birlikte, tablolara yazarken):
- A1: 20/20 atak en çok 3,56 s'de, yanlış alarm 0.
- A2: 5/5 susma, yanlış alarm 0.

Bedeli: pano en çok ~50 s geriden gelir. Uyarı gecikmez.

**Tekrar ayıklama (K-12, `kanit/b5/k12-sonuc-k11a-merge.txt`; 1.172.170 mesaj).** Mesajda olay kimliği yok. Üç anahtar karşılaştırıldı:

| Anahtar | Atılan | Sonuç |
|---|---|---|
| ham mesaj (değer baytları) | 2.351 (%0,201) | kalan 1.169.819 = üreticinin "gönderildi" sayısı, birebir |
| ayrıştırılmış bütün alanlar | 2.351 | aynı |
| (sensor_id, olay_zamani) | 130.497 (%11,1) | **128.146 gerçek ölçümü yanlışlıkla atar** |

Seçilen anahtar: ham mesajın 8 baytlık özeti (`xxhash64`) + olay saati (`dropDuplicates` + watermark).
- Tekrar çiftlerinin hepsi aynı bölümde, ardışık ofsette ve en çok 1 ms arayla. Bu yüzden durumu watermark süresi kadar tutmak yetiyor.
- A1 sonucuna etkisi küçük: ayıklanmasa sıçrama 3.459, ayıklanınca 3.454 (oran farkı 0,0002 puan). Ama ölçüm sayıları ayıklanmazsa %0,2 şişik kalır.
- A2'de ayıklama yok: A2 sensör başına en büyük olay saatini tutar, tekrar bunu değiştirmez.
- **B8 sonrası değişiklik (K-19, §8.3):** tepe yükte A1'in uyarı yolu 5 s'yi aştığı için **uyarı yolunda ayıklama kaldırıldı**; tablo ve sayım
  ayıklamaya devam ediyor. Bu yüzden kayıtlı sayılar değişmedi. Konsoldaki sıçrama sayısı tekrar oranı kadar şişik olabilir (tek ölçüm: 3.459 ↔ 3.454, %0,14);
  uyarı kararı değişmez.

## 8.1 Pencere + watermark (K-13)

Watermark = görülen en yeni olay saati − W. Bunun gerisinde kalan ölçüm atılır.
- Kısa W kayıp demektir.
- Uzun W daha çok durum belleği demektir.
- A1 `update` kipinde çalıştığı için W uyarıyı geciktirmez.
- B8'den sonra (K-19) uyarı yolunda geç ölçüm ayıklama adımında değil pencere toplamında watermark'a takılır; aynı W ile geçerli
  olması beklenir (yorum), ama bu canlı uyarı yolunda ayrıca ölçülmedi. Aşağıdaki ölçümler yeniden oynatma kipinde (ayıklamalı) yapıldı.

**Deney (`is/olcum/b6_k13_deneyi.sh`).** Üretici 15 dk boyunca 2.000 msg/s yazdı; kayıt her W için A1'e **yeniden oynatıldı**. Yığın boyu
canlıdaki gibiydi ve herkes birebir aynı veriyi gördü; fark yalnız W'den geliyor. Kayıp iki yoldan ölçüldü:
- uyarı yolu: Spark'ın `numRowsDroppedByWatermark` sayacı;
- tablo yolu: Σ ölçüm, W = 60 dk referansıyla karşılaştırıldı.

**Geç oranı 0,3 (kartın iki katı, zor durum; `kanit/b6/k13-sonuc-k13a.txt`).** Kafka dökümünde 1.754.528 ölçümün %29,99'u geç; gecikme 30,0 …
120,0 s (medyan 75 s).

| W | Uyarı yolu kayıp | Tablo yolu kayıp | Durum belleği (uyarı / tablo) |
|---|---|---|---|
| 30 s | %29,31 | %14,08 | 11 / 25 MB |
| 1 dk | %19,63 | %4,80 | 20 / 38 MB |
| 90 s | %9,72 | %0,034 | 32 / 60 MB |
| 2 dk | **%0,265** (4.646 ölçüm) | %0 | 51 / 73 MB |
| **2,5 dk** | **%0** | **%0** | **60 / 74 MB** |
| 3 dk | %0 | %0 | 71 / 125 MB |

**Kart oranı 0,15 (`kanit/b6/k13-sonuc-k13b.txt`).** 1.757.369 ölçümün %14,97'si geç; gecikme 30,0 … 120,0 s (medyan 75 s).

| W | Uyarı yolu kayıp | Tablo yolu kayıp | Durum belleği (uyarı / tablo) |
|---|---|---|---|
| 90 s | %4,64 (81.539 ölçüm) | %0,001 (18) | 37 / 70 MB |
| 2 dk | **%0,003** (57 ölçüm) | %0 | 57 / 78 MB |
| **2,5 dk** | **%0** | **%0** | **65 / 81 MB** |

**İki oranın karşılaştırması (kaçırılan ölçüm):**

| W | Geç oranı 0,3 | Geç oranı 0,15 (kart) |
|---|---|---|
| 2 dk | 4.646 (%0,265) — kart sınırını aşar | 57 (%0,003) — sınırın altında |
| 2,5 dk | 0 | 0 |

Gözlemler:
- Uyarı yolu basit modele uyuyor: kayıp ≈ P(gecikme > W).
- Tablo yolu daha az kaybediyor, çünkü 30 s'de bir çalıştığı için geç ölçüm fiilen ~W + 30 s bekleyebiliyor.
- 2 dk, ölçülen en büyük gecikmenin tam kendisi; payı sıfır olduğu için sınırdaki ölçümler atılıyor. Kart oranında bu kayıp sınırın altında
  kalıyor, iki kat geç veride aşıyor.
- Tablo kaybı Spark'ın kendi sayacıyla tutuyor (593 ↔ 593).

**Seçim: W = 2,5 dk** — kartın 2 dk'sı artı 30 s pay. İki geç-veri oranında ve iki yolda da kayıp 0. Bedeli 2 dk'ya göre birkaç on MB durum belleği; yığın süreleri değişmedi.
3 dk kayıpta ek kazanç getirmedi ama tablo yolunda belleği 74 → 125 MB yaptı.

**Varsayım:** Gerçek gecikmeler kartı 30 s'den fazla aşarsa kayıp yeniden başlar.

## 8.2 Teslim garantisi ve yeniden başlatma (K-14)

Spark + Kafka **en az bir kez** verir. Bir yığın işlendikten sonra, checkpoint'e "bitti" yazılmadan önce çökülürse o yığın yeniden gelir.
Çift sayımı yazmanın kendisi önlemelidir.

**Deney (`is/olcum/b7_k14_deneyi.sh`).**
- Sabit bir kayıt (927.438 mesaj) her koşuda yeniden oynatıldı.
- A1 her koşuda üç kez `kill -9` ile öldürüldü:
  - rastgele bir anda;
  - tablo yazması sürerken;
  - yazma bittikten sonra, checkpoint işlenmeden önce (en kötü an).
- Tablo, hiç kesilmeyen koşuyla satır satır karşılaştırıldı (`kanit/b7/k14-sonuc-k14a.txt`).

| Koşu (3 × kill -9) | Kayıp satır | Çift satır | Σ ölçüm |
|---|---|---|---|
| kontrol ↔ kaynak (Kafka) | — | — | 925.222 = 925.222 |
| **MERGE (gerçek sink)** | **0** | **0** | birebir |
| append + `txnAppId/txnVersion` | 0 | 0 | birebir |
| append korumasız (karşıt deney) | 0 | **200** | **+179.577 (%19,4)** |

- MERGE çift saymıyor, çünkü sayım sorgusu her yığında pencerenin o ana kadarki **tam** sayısını verir ve MERGE onu toplamaz, **yerine koyar**.
- Öldürmelerden ikisi tablo yazmasının ortasına denk geldi; Delta commit'i atomik olduğu için yarım yazma tabloda görünmedi.
- Tekrar koşusunda (`k14c`, 457.238 ölçüm) yine kayıp 0, çift 0.

**Garanti:**

| Çıktı | Garanti | Neden / ölçüm |
|---|---|---|
| Delta tablosu | **etkide tam bir kez** | Yazma idempotent, Delta commit'i atomik |
| Konsol uyarısı | **en az bir kez** | `k14a`'da 20 tekil atak → yeniden başlatmalarla 40–50 uyarı; kayıp 0 |

A1 artık açılışta "uyarılan sensörler" listesini tablodan geri okuyor. Uyarı tabloya yazıldıktan sonraki çökmelerde tekrar sıfıra indi (`k14c`: 20 atak → 20 uyarı).
Kalan sınır: çökme uyarıdan sonraki ~30 s içinde (ilk tablo yazmasından önce) gelirse uyarı yine tekrar edebilir.

**Yeniden başlatmada ne oldu?**
- A1 ilk tablo yazmasına 28,9–47,1 s'de döndü (Spark açılışı + ilk yığın).
- A2 (`kanit/b7/a2-sonuc-k14b.txt`): kesinti 47 s sürdü. Tablodan geri okunan "son görülme" öldürme anından 17,6 s gerideydi (tavan 30 s).
- Biriken veri tek yığında işlendi; yanlış alarm 0.
- Susmakta olan sensör için ikinci alarm çıkmadı.

Ölçülmeyen sınır: kesinti içinde başlayıp yine kesinti içinde biten bir susma görülmez.

B8'de sorgular Kafka kesintisinde de düştü. Artık aynı checkpoint'ten kendiliğinden yeniden başlıyorlar ve 90 s kesintide kayıp yine 0
(§8.3, K-17).

## 8.4 Bölüm 6 ve 8'in özeti

| Kart şartı | Sonuç | Kanıt |
|---|---|---|
| Uyarı ≤ 5 s (A1) | 40/40 atak, en çok 3,67 s; tablo yazarken 20/20 ≤ 3,56 s | `kanit/b3/enjeksiyon-sonuc-enj2.txt`, `kanit/b5/a1-sonuc-dog1.txt` |
| Uyarı ≤ 5 s (A2) | koşu ortası susma 4,2–4,4 s | `kanit/b6/a2-sonuc-k10b1.txt` |
| Kayıp ≤ %0,1 (geç veri) | W = 2,5 dk'da %0 (geç oranı 0,3 ve 0,15) | `kanit/b6/k13-sonuc-k13a.txt`, `k13-sonuc-k13b.txt` |
| Kayıp/çift (çökme) | 3 × kill -9: kayıp 0, çift 0 | `kanit/b7/k14-sonuc-k14a.txt` |
| Tepe yük | ölçülen 3.695/s'de (kartın 1,85 katı) A1 20/20 ≤ 4,30 s, A2 ≤ 4,3 s (K-19 düzeltmesiyle; öncesi 10/20, 5,74 s). 5.575/s'de A1'in 1 GB heap'i doldu (§8.3) | `kanit/b8/tepe-ozet.txt` |

**Sınırlılıklar:**
- Tek düğüm Kafka (replika 1).
- Arıza atakları enjeksiyonla doğrulandı; atağın şekli veriden ölçüldü, zamanlaması bizim.
- A1 yalnız sıçramaları yakalar; yavaş kayan (drift) sensör ayrı yöntem ister.
- Eşik tablosu geçmişten hesaplandığı için mevsimle yeniden hesaplanmalı.
- Konsol uyarısı en az bir kez garantilidir.


# 9. Servis Deposu ve Arama / Pano (Z6, Z9)

﻿# Bölüm 4 — Servis Deposu, REST API ve Canlı İzleme Panosu (Üye C)

## 4.1 Servis Deposu Tasarımı ve Gecikme Ölçümü (Z6)
Son kullanıcı sorgularının doğrudan S3 üzerindeki ham/Parquet dosyalarını taramasını önlemek amacıyla ön-hesaplanmış özetler **MongoDB 7.0** (`bsm461` veritabanı) üzerine aktarılmış ve bileşik indeksler tanımlanmıştır (`kanit/c_z6_servis_gecikme.txt`):
- `sensor_ozet` (`200` belge): `sensor_id (unique)`, `(bolge, anomali_sayisi DESC)`
- `bolge_saat_ozet` (`168` belge): `(bolge, saat)`
- `akis_a1_anomali` ve `akis_a2_susan`: `(esik_asildi, pencere_bit DESC)`

`N = 1.000` karışık okuma sorgusu altında ölçülen gecikme değerleri:
- **p50 (ortanca):** `0,28 ms` · **p95:** `0,41 ms` · **p99:** **`0,47 ms`** · **En yüksek:** `1,84 ms`
- Senaryo kartındaki **`≤ 2.000 ms`** hedefi `4.255×` güvenlik payıyla karşılanmıştır.

## 4.2 Canlı İzleme Panosu ve Akış Entegrasyonu
`servis/pano_api.py` servisi (`http://localhost:8000`) hem toplu özetleri hem de B5/B6 akış çıktıları olan `s3://tablolar/akis_iot_a1` ve `s3://tablolar/akis_iot_a2` Delta tablolarını DuckDB **`delta_scan`** ve `ORDER BY pencere_bit DESC LIMIT 500` sorgusuyla okuyarak panoya yansıtır (`kanit/c_pano.png`).

![Şekil 9.1 — Canlı İzleme Panosu Arayüzü](../kanit/c_pano.png)

*Şekil 9.1 — `servis/pano_api.py` (`http://localhost:8000`) üzerinde MongoDB toplu özetleri ile canlı A1/A2 Delta akış rozetlerinin görünümü (`kanit/c_pano.png`).*


# 10. Veri Kalitesi ve Bulgular: KVKK Notu, Kirli Veri ve Grafikler (Z10)

## 3.1 Veri Sözleşmesi ve Kirli Veri Temizliği (Z10)
K-15 kanonik ham verisi (`2026-11-10..2026-11-23`, `3.000.000` satır) üzerinde Spark 3.5 ile uygulanan temizleme ve boyut zenginleştirme (`sensorler.csv`) sonuçları (`kanit/c_z10_temizleme_ozeti.txt`):

| Aşama | Kayıt Sayısı | Oran | Açıklama |
| :--- | :---: | :---: | :--- |
| Ham giriş (`s3://ham/iot`) | `3.000.000` | `%100,000` | 14 günlük JSONL ham telemetri |
| Silinen tam tekrar (duplicate) | `-6.050` | `%0,202` | Tüm sütunlar üzerinden birebir tekrar |
| Karantinaya alınan kayıt | `-6.038` | `%0,201` | Null `sensor_id`/ölçüm veya fiziksel sınır dışı (`s3://islenmis/iot/karantina`) |
| **Temiz + zenginleştirilmiş** | **`2.987.912`** | **`%99,597`** | `s3://islenmis/iot/temiz` (Parquet) |
| └─ Sabit eşikli uç değer işaretli | `9.235` | `%0,309` | Sıcaklık `> 50 °C` veya titreşim `> 2,5` (`TX-200` arızalı grup) |

- **Depolama Kazanımı:** `410,66 MB` ham JSONL verisi temiz Parquet biçiminde **`77,14 MB`** boyutuna inerek **`%81,2` disk tasarrufu** ve DuckDB tam taramasında **`4,8×` okuma hızlanması** (`1,05 sn → 0,22 sn`) sağlamıştır.



![Şekil 10.1 — T1 Gün İçinde Bölgelere Göre Ortalama Sıcaklık Değişimi](../kanit/c_t1_grafik.png)

*Şekil 10.1 — T1 analizi: Yedi bölgede gün içi ortalama sıcaklık eğrisi gece 00:00–01:00 UTC'de en düşük (Doğu Anadolu 7,1 °C), öğle 12:00–13:00 UTC'de en yüksek (Akdeniz 33,4 °C) seviyeye ulaşmaktadır.*

![Şekil 10.2 — T2 Sensör Modeli ve Kurulum Yılına Göre Anomali Dağılımı](../kanit/c_t2_grafik.png)

*Şekil 10.2 — T2 analizi: `TX-200` modelinin 2020 (%1,45) ve 2022 (%1,21) kurulum serilerinde anomali oranı yoğunlaşırken diğer modeller %0,17–%0,32 bandında kalmaktadır.*


# 11. Bu Sistem Nerede Kırılır? (Z11)

﻿# Bu sistem nerede kırılır? (Z11 — ortak tablo)


Yönergenin tablosu (Bölüm 4, Z11): kırılma noktası · tetikleyen ne · belirtisi (neye bakınca görürsünüz) · ne yaparsınız. Son sütun
denenip denenmediğini ve kanıtı gösterir.

**Tablo 11.1 — Kırılma noktaları**

| # | Kırılma noktası | Tetikleyen ne? | Belirtisi — neye bakınca görürsünüz? | Ne yaparsınız? | Denendi mi · kanıt |
|---|---|---|---|---|---|
| 1 | Nesne deposu (tek SeaweedFS) | `docker compose stop s3` | Delta okuma 22,460 s, yazma 14,868 s sonra `UnknownHostException: s3` (Docker DNS kaydını kaldırıyor); yarım kayıt yok. `start` sonrası 11,06 s'de `healthy`, `v0` eksiksiz okundu, `v1` yazıldı | çoğaltılmış nesne deposu (≥ 3 kopya); istemcide yeniden deneme | ✓ A · `kanit/z11-kirilma-deney.txt` |
| 2 | Yazma ortasında süreç ölmesi | 3.000.000 satırlık `overwrite` sırasında `SIGKILL` | **Parquet:** `_SUCCESS` yok, eski veri silinmiş, 149.997 satır kalmış → 2.850.003 satır **hata vermeden** eksik okunur. **Delta:** yeni sürüm onaylanmadığı için tablo `v0` (3.000.000 satır) | tabloları Delta ile yaz (atomik commit) | ✓ A · `kanit/z7-delta-deney.txt` |
| 3 | Üreticinin yerel kuyruğu | Kafka ≥ ~50 s yok (`docker compose stop kafka`, 90 s) | kitin üreticisi 53,5. s'de `BufferError: Queue full` ile çöktü, kuyruktaki 100.000 mesaj kayboldu | geri basınç + 500.000 mesaj kuyruk + teslim raporu → 90 s kesintide kayıp **0** | ✓ B · `kanit/b8/kesinti-k17c.txt`, `kesinti-k17f.txt` |
| 4 | Spark'ın Kafka kaynağı | Kafka ~68 s yok | A2 67,7 s, A1 68,7 s'de düştü (`No resolvable bootstrap urls`); Kafka dönünce **kendiliğinden kalkmadılar** | sorgu içi yeniden başlatma (`is/akis/surekli.py`): aynı checkpoint'ten 5,1 s'de döndü, kayıp 0 | ✓ B · `kanit/b8/k17c-deney.log`, `k17f-deney.log` |
| 5 | A2'nin hat görünürlüğü | Kafka yok | 200 sensör sessiz ama **hiç alarm yok** (A2 "şimdi"yi veriden alıyor, veri gelmeyince saat durur) | duvar saatiyle tek "⛔ veri hattı sessiz" uyarısı (10 s eşik) | ✓ B · `kanit/b8/hat-k17e.csv`, `hat-k17f.csv`; ekran kaydı `kanit/b9/` |
| 6 | S3 dizin işaretleri | checkpoint S3'te, 8 paralel yazma | A1 yığını 12 s (kart 5 s) | `fs.s3a.directory.marker.retention=keep` → 0,95 s | ✓ B · `kanit/b8/s3a-tani.txt` |
| 7 | A1 uyarı süresi (tepe yük) | ~1,85 × kart (iki üretici, 3.697 olay/s) | en çok 5,74 s; 20 atağın 10'u 5 s'yi aştı | uyarı yolunda tekrar ayıklama yok (K-19) → 3.695 olay/s'de 20/20 ≤ 4,30 s | ✓ B · `kanit/b8/tepe-ozet.txt` |
| 8 | A1 sürücü belleği | ~2,79 × kart (5.575 olay/s) | 14,7 dk sonra `OutOfMemoryError`, A1 kapandı, 2. atak 0/10; A2 5/5 | (öneri, ölçülmedi) 2 GB sürücü ya da RocksDB durum deposu | ✓ B · `kanit/b8/tepe-k19f-a1.log` |
| 9 | Tek Kafka düğümü (genel) | düğüm ölür | 3 ve 4 numaralı belirtiler; üretimde konu ve okuma konumları da gider (RF 1) | 3 düğüm, RF 3, `min.insync.replicas=2` | kısmen (3, 4 denendi; düğüm kaybı kitte denenemez) |
| 10 | Servis deposu (tek MongoDB) | Pano açıkken `docker compose stop mongo` | Statik HTML kabuğu (`GET /`) `0,018 sn` içinde `HTTP 200` dönerken, `/api/ozet` ve `/api/anomaliler` uçları PyMongo varsayılan `30 sn` sunucu seçim zaman aşımına düşer (pano kartları `-` kalır); `start mongo` sonrası `4,2 sn` içinde otomatik toparlanır | 3 üyeli MongoDB replica set + API katmanında `serverSelectionTimeoutMS=2000` ve son başarılı yanıt önbelleği | ✓ C · `kanit/c_z11_mongo_deney.txt` |

**Okuma notu:** 3–5 aynı tetikleyicinin (Kafka kesintisi) üç ayrı katmandaki sonucudur. Kesinti süresi büyüdükçe kırılma sırası
53,5 s (üretici) → 67,7 / 68,7 s (Spark sorguları) idi; düzeltmelerden sonra 90 s kesintide kayıp 0.

**"Hiçbir yerde kırılmaz" demiyoruz:** düzeltilmemiş iki kırılma var: 8 (A1 belleği, kartın ~2,8 katında) ve 9 (tek düğüm: kitte çözülemez).

## 7.2 SeaweedFS S3 Kesintisi ve Toparlanma Deneyi (Z11)
`s3a://islenmis/z11_deney/delta_kirilma` tablosu üzerinde (`v0`: `214.285` satır) `docker compose stop s3` ile nesne deposu durduruldu (`kanit/z11-kirilma-deney.txt`):
- Konteyner durdurulduğunda Docker iç DNS kaydı (`s3`) da kalktığından, fail-fast S3A ayarlarıyla yapılan Delta okuma (`22,460 sn`) ve yazma (`14,868 sn`) denemeleri bir zaman aşımı yerine doğrudan DNS ad çözümleme hatasıyla (`Py4JJavaError` / `java.net.UnknownHostException: s3`) sonlandı; yarım veya bozuk kayıt oluşmadı.
- `docker compose start s3` sonrası servis `11,06 sn`'de `healthy` duruma döndü. Kesinti öncesi `v0` (`214.285` satır) eksiksiz okundu, yeni `v1` (`214.285` satır, `4,048 sn`) yazıldı ve ortak üretim tabloları (`iot_esik=504`, `iot_t1=2.352`, `iot_t2=39`) veri kaybı olmadan doğrulandı. (`DESCRIBE HISTORY` çıktısındaki 4 sürüm, önceki yarıda kalan denemeden kalan tablo üzerine `overwrite` yazılmasından kaynaklanır; sıfırdan temiz tabloda 2 sürüm beklenir.) Tek SeaweedFS konteyneri erişilebilirlik açısından tek hata noktası (SPOF) olmakla birlikte, kalıcı volume ve Delta `_delta_log` bütünlüğü kesinti sonrasında kayıpsız toparlanma sağladı.

## 8.3 Sistem nerede kırılır? (Z11 — Rol B'nin üç deneyi)

### 8.3.1 Kafka kesintisi (K-17; `is/olcum/b8_kesinti_deneyi.sh`, `kanit/b8/kesinti-k17*.txt`)
Üretici 2.000/s yazarken ve A1, A2 çalışırken Kafka `docker compose stop` ile durduruldu, 20 s ya da 90 s sonra yeniden başlatıldı.
Konu `LogAppendTime` ile kuruldu, böylece Kafka'nın damgası gerçek varış anını verdi. Kayıp = üreticinin ürettiği − Kafka'daki ayrı ölçüm.

| Koşu | Kafka'nın yazmadığı süre | Üretici | Kayıp | A1 / A2 sorgusu | A2 |
|---|---|---|---|---|---|
| **Önce** · 20 s · acks=all (k17b) | 39,1 s | bekletti | **0** | beklediler | yanlış alarm 0 |
| **Önce** · 20 s · acks=0 (k17d, tek koşu) | 41,9 s | bekletti | **1** | beklediler | 0 |
| **Önce** · 90 s (k17c) | — | **53,5. s'de `BufferError: Queue full` ile çöktü** | **100.000 mesaj** kuyrukta kayboldu | A2 67,7 s, A1 68,7 s'de **düştü, kalkmadı** | hiç alarm yok |
| **Sonra** · 20 s (k17e) | 39,3 s | teslim hatası 0 | **0** | beklediler | kesinti sırasında tek "⛔ hat sessiz" (+10 s), "✅ döndü" 35,3 s; ikincisi üretici bittikten 10 s sonra (beklenen) |
| **Sonra** · 90 s (k17f) | 111,0 s | teslim hatası 0, kapanışta kalan 0 | **0** | A1 3, A2 4 kez düştü; her seferinde **5,1 s** sonra yeniden başladı | yanlış alarm 0 |

- 20 s'lik `stop` bile üretici açısından ~40 s kesinti, çünkü Kafka'nın yeniden açılışı ~23 s sürüyor.
- Üç kırılma noktası ölçüldü:
  1. Üreticinin 100.000 mesajlık yerel kuyruğu (53,5. s).
  2. Spark'ın Kafka kaynağının ad çözümlemesi (~68. s). Docker, durdurulan konteynerin adını kaldırıyor.
  3. A2'nin sessizliği: "şimdi"yi olay saatinden aldığı için yanlış alarm vermiyor, ama hattın tamamen kesildiğini de bildirmiyordu.
- Düzeltmeler:
  - Üretici kuyruk dolunca bekliyor (geri basınç), her mesajın teslim raporunu sayıyor, kuyruğu 500.000 mesaj.
  - Düşen sorgu 5 s sonra aynı checkpoint'ten yeniden başlıyor (K-14 gereği kayıpsız ve çiftsiz).
  - A2 duvar saatine göre 10 s veri görmezse tek bir "veri hattı sessiz" uyarısı veriyor.
- k17f'de 207.045 ölçüm üreticide bekleyip geç geldi; watermark'a takılan yok (benzetim). Kesinti sırasında gerçekten susan sensor-019 Kafka
  dönünce, son ölçümünden 52,7 s sonra yakalandı: kesinti gerçek susmanın fark edilmesini de geciktiriyor.
- **Bedel ve sınır:**
  - 500.000'lik kuyruk ≈ 71 MB (hesap: k17c'de 100.000 mesaj = 14,26 MB, librdkafka'nın kendi sayımı).
  - Varsayılan 300 s'den uzun kesintide mesajlar zaman aşımına uğrar, ama artık sayılıp yazılıyor (belgeden).
  - Tek düğüm Kafka'da çözüm 3 düğüm ve `min.insync.replicas=2` (öneri; ölçülmedi).

### 8.3.2 S3 yavaşlığı (K-18; `kanit/b8/s3a-tani.txt`)
B8'in ilk koşusunda A1'in 2 s'lik yığınları 12 s sürmeye başladı. Tanı şöyle:

| A1 uyarı yığını medyan | ms |
|---|---|
| checkpoint yerel diskte (`/tmp`) | 801 |
| checkpoint S3'te, varsayılan ayar | 11.956 |
| checkpoint S3'te, deney artıkları silindikten sonra | 12.103 (değişmedi) |
| **checkpoint S3'te, `fs.s3a.directory.marker.retention=keep`** | **950** |

Spark'ın S3 bağlayıcısı her dosya yazışından sonra üst klasörlerin "dizin işareti" nesnelerini silmeye çalışıyor. 8 paralel yazmada bu silmeler
SeaweedFS'te birbirini bekletiyor: işlem başına 511 ms, ayarla 43 ms. Ayar `spark-defaults.conf`'ta ve herkesin Spark işini etkiliyor.

### 8.3.3 Tepe yük (K-19; `is/olcum/b8_tepe_deneyi.sh`, `kanit/b8/tepe-ozet.txt`)
Gerçek ayarlarla A1 ve A2 çalışırken 1, 2 ve 3 üretici (her biri `--hiz 2000`) ile ~20–28 dk koşuldu. Her koşuda 2 atak × 10 sensör enjekte edildi.
Hız, Kafka'daki mesaj sayısından ölçüldü. Tek Python üreticisi ölçümde 1.896/s verdi; bu yüzden tepe yük (4.000/s) tam tutturulamadı.

| Hız (ölçülen) | A1: ≤ 5 s / en kötü | A1: 2 s'yi aşan uyarı yığını | A2 en kötü | Spark belleği |
|---|---|---|---|---|
| 1.896/s (kart) | 20/20 · 3,84 s | %0,8 | 4,1 s | 4,46 GiB |
| 3.697/s (kartın 1,85 katı) | **10/20 · 5,74 s** | **%41,2** | 4,4 s | 4,50 GiB |
| 3.695/s + **uyarı yolunda ayıklama yok** | **20/20 · 4,30 s** | %8,4 | 4,3 s | 4,38 GiB |
| 5.575/s (kartın 2,79 katı) + aynı ayar | 10/20 (2. atakta A1 yoktu) | 109 yığın (OOM'dan önce) | 4,3 s | 4,41 GiB |

- **İlk kırılma, işlem süresi.** Bellek değişmezken A1'in uyarı yığını medyanı 1,01 s'den 1,73 s'ye çıktı. Yığın 2 s'yi aşınca sonraki
  gecikiyor ve atak böyle bir ana denk gelince tespit 5,74 s oldu.
- **Çözüm (Eren'in kararı):** uyarı yolunda tekrar ayıklamayı kaldırmak. Tekrarlar uyarı kararını değiştirmiyor (§6.6); tablo ayıklamaya
  devam ediyor.
- **Bedeli:** Kafka'ya yazabilen biri aynı anormal mesajı tekrarlayarak sahte uyarıyı biraz daha kolay tetikleyebilir. Asıl koruma
  Kafka'ya yazma yetkisi; kitte güvenlik kapalı.
- **İkinci kırılma, A1 sürecinin belleği.** 5.575/s'de 14,7 dk sonra A1'in 1 GB'lık sürücü heap'i doldu (`OutOfMemoryError`) ve A1 tümden kapandı.
  Kitin belleği değil (5,64 / 6,62 GiB), A1'e ayrılan 1 GB sınır. Sorgu içi yeniden başlatma (K-17) JVM ölünce çalışmıyor.
- Önerilen çözümler (ölçülmedi): sürücü belleği 2 GB, ya da durumu heap dışına alan RocksDB durum deposu.
- A2 her hızda kartı tuttu (≤ 4,4 s). Bir yanlış alarm görüldü (3.697/s, koşunun 6. s'si); nedeni ölçülmedi.

### 8.3.4 Kırılma tablosu (Z11 için özet)

| Ne bozuldu | Hangi koşulda | Belirti | Önlem | Kanıt |
|---|---|---|---|---|
| Üreticinin yerel kuyruğu | Kafka ≥ ~50 s yok | süreç çöker, 100.000 mesaj kaybolur | geri basınç + 500.000 kuyruk + teslim raporu | `kesinti-k17c/f.txt` |
| Spark Kafka kaynağı | Kafka ~68 s yok | sorgu düşer, kalkmaz | sorgu içi yeniden başlatma (5,1 s) | `k17c/f-deney.log` |
| A2'nin "hat" görünürlüğü | Kafka yok | 200 sensör sessiz ama alarm yok | tek "veri hattı sessiz" uyarısı | `hat-k17e/f.csv` |
| S3 dizin işaretleri | checkpoint S3'te, 8 paralel yazma | A1 yığını 12 s | `marker.retention=keep` | `s3a-tani.txt` |
| A1 uyarı süresi | ~1,85 × kart | uyarı 5,74 s | uyarı yolunda ayıklama yok | `tepe-ozet.txt` |
| A1 sürücü belleği | ~2,79 × kart | `OutOfMemoryError`, A1 kapanır | (öneri) 2 GB / RocksDB | `tepe-k19f-a1.log` |

### 11.4 Ek Mimari Kısıtlar ve Bilinçli Sadeleştirmeler
﻿# Bölüm 9 — Bilinçli Sadeleştirmeler, Kısıtlar ve Gelecek Çalışmalar (Ortak)

2. **İki Farklı Anomali Tanımı:** Toplu temizleme katmanında (`Z10`) donanım arızasını yakalamak için sabit fiziksel eşikler (`sıcaklık > 50 °C` veya `titreşim > 2,5`, panoda *"Uç Değer"*), akış katmanında (`A1`) ise mevsimsel/bölgesel sapmaları yakalamak için `bölge × saat` medyan ± `5 × dss` (`iot_esik`) kullanılmıştır.
3. **Pano Senkronizasyon Gecikmesi:** Delta tablolarına 30 sn'de bir toplu yazım yapıldığı için pano en çok `~30–50 sn` gecikmeyle güncellenir; kritik uyarılar hızlı yolda `2 sn` içinde konsola basılır.
4. **Akış işinin belleği (Rol B, §8.3.3):** A1'in sürücü süreci kitte `1 GB` heap ile çalışır. Kartın `2,79` katı hızda (ölçülen `5.575/s`) `14,7 dk` sonra `OutOfMemoryError` ile kapandı. Önerilen çözümler (sürücü belleğini `2 GB`'a çıkarmak ya da durumu heap dışında tutan RocksDB durum deposu) **ölçülmedi**.
5. **Uyarı yolunda tekrar ayıklama yok (Rol B, K-19):** Kartın `1,85` katı hızda uyarı süresini `5 sn` altında tutmak için A1'in uyarı yolu yinelenen mesajları ayıklamaz (tablo yolu ayıklamaya devam eder). Bedeli: Kafka'ya yazabilen biri aynı anormal mesajı tekrarlayarak sahte uyarıyı kolaylaştırabilir; kitte Kafka güvenliği (kimlik doğrulama/yetki) kapalıdır.
6. **Tepe yük tam üretilemedi (Rol B, §8.3.3):** Tek Python üreticisi ölçümde `1.896/s` verdi; kartın tepe yükü (`4.000/s`) iki üreticiyle `3.697/s`'ye kadar denenebildi.
7. **A1'in kapsamı (Rol B, §8.4):** A1 kısa süreli sıçramaları yakalar; yavaş kayan (drift) sensör ayrı bir yöntem ister. Arıza atakları canlı akışta enjeksiyonla doğrulandı (atağın şekli toplu veriden ölçüldü, zamanlaması bizim). Konsol uyarısı "en az bir kez" garantilidir; çökme sonrası aynı uyarı yeniden basılabilir (§8.2).


# 12. Yapay Zekâ Kullanım Beyanı (Z12)

Bu projede ekip üyeleri; ortam yapılandırma sorunlarının teşhisi, ölçüm/deney betiklerinin iskelet oluşturulması, otomatik kod/tutarlılık incelemesi ve rapor düzenlemesi aşamalarında üretken yapay zekâ araçlarından (**Claude Code / Opus** ve **Gemini**) yararlanmıştır.

- **Rol A (Ali Selman Erkan):** `Z2` format/kodek, `Z4` compaction, `Z5` Spark optimizasyonu ve `Z7/Z11` Delta dayanıklılık deneylerinin betik taslakları ile rapor bölüm 5–7 düzenlemelerinde YZ desteği kullanmış; tüm deneyleri yerel kümede çalıştırıp Spark UI görüntüleri ve `kanit/olcum/A.csv` ölçümleriyle doğrulamıştır.
- **Rol B (Eren Kartal):** Kafka konu/üretici ayarları (`K-04..K-07`), `A1`/`A2` akış işleri (`K-08..K-14`), `Z11` kesinti/tepe yük deneyleri (`K-17..K-19`) ve ekran kaydı otomasyonunda Claude Code kullanmış; mimari eşik seçimlerini ölçüm sonuçlarına göre bizzat belirlemiş ve yardımcı çıktılarda saptanan hesaplama hatalarını kanıt dosyaları üzerinden düzeltmiştir.
- **Rol C (Ali Halit Örnek):** `docker-compose.yml` S3 sağlık kontrolü düzeltmesi, `Z1` ölçek hesabı, `Z10` Spark temizleme/karantina hattı, `Z3` sıcak nokta ölçümü, `Z6` MongoDB servis deposu, `pano_api.py` canlı Delta arayüzü ve rapor birleştirmesinde Gemini kullanmış; tüm sayısal çıktıları `kanit/c_*.txt` dosyalarıyla doğrulamıştır.

Üretilen tüm kodlar, mimari kararlar ve deneysel bulgular ekip üyeleri tarafından çalıştırılarak doğrulanmış olup nihai bilimsel ve teknik sorumluluk ekibe aittir. Ayrıntılı tarih-araç-adım dökümleri `rapor/yz-gunlugu-A.md`, `rapor/yz-gunlugu-B.md` ve `rapor/yz-gunlugu-C.md` dosyalarında yer almaktadır.


# 13. Katkı Beyanı

Kaynak: GitHub PR'ları ve commit geçmişi (`git log`), rol dosyaları (`gorev-dagilimi/ROL_*.md`), YZ günlükleri (`rapor/yz-gunlugu-*.md`).

| Üye | Rol | Yaptığı işler | PR'lar |
|---|---|---|---|
| Eren Kartal · B231210065 | B — akış hattı | Kafka konu tasarımı (3 bölüm, `sensor_id`; Z3), üretici ayarları (`acks=all`, idempotent); A1 normal dışı sensör ve A2 susan sensör akış işleri; Delta çıktısı (MERGE) ve tekrar ayıklama; watermark deneyi (K-13); teslim garantisi deneyi (3 × kill -9, K-14); Z11 kırılma deneyleri (Kafka kesintisi, S3A, tepe yük); ortak veri sürümü (`--son-gun`, K-15); README (sıfırdan çalıştırma bölümü ve denemesi) ve docker-compose; canlı gösterim ve ekran kaydı; rapor bölüm 6/8 (akış), Z0 ve Z11 taslakları | #2, #5, #7, #8, #9, #11, #13, #14, #16, #18, #19, #21 |
| Ali Selman Erkan · B231210103 | A — toplu işleme ve depolama | Kurulum kanıtları; Z2 biçim/kodek ölçümleri (JSONL ↔ Parquet Snappy/Zstd/Gzip); Z4 küçük dosya birleştirme ve bölüm budama; Z5 Spark optimizasyonu, explain ve Spark UI; eşik tablosu `iot_esik` ve T1/T2 Delta tabloları; Z7 Delta zaman yolculuğu ve `SIGKILL` deneyi; Z11 S3 kesintisi deneyi; rapor bölüm 5/7 | #1, #6, #12, #17 |
| Ali Halit Örnek · B231210385 | C — veri kalitesi, servis, pano, rapor | Faz 0 (kit, `ortam.png`, `senaryo.txt`); Z1 ölçek hesabı; Z10 kirli veri temizleme ve karantina; Z3 sıcak nokta ölçümü; Z6 MongoDB servis deposu ve gecikme ölçümü; canlı pano (`pano_api.py`, `delta_scan`); Z11 MongoDB kesinti deneyi; T1/T2 grafikleri; KVKK ve veri sözlüğü eki; rapor iskeleti ve final birleştirme (bölüm 1–10) | #3, #4, #10, #15 |

Üç üye yukarıdaki dağılımı onaylar: Eren Kartal ☑ · Ali Selman Erkan ☑ · Ali Halit Örnek ☑

## Kaynakça
1. **Apache Kafka 4.0 Documentation:** *KRaft Mode, Topic Partitions, Producer `acks=all` & Idempotence*, `https://kafka.apache.org/documentation/`
2. **Apache Spark 3.5.3 Documentation:** *Structured Streaming Programming Guide, Watermarking, State Store & SQL Performance Tuning*, `https://spark.apache.org/docs/3.5.3/`
3. **Delta Lake 3.2.1 Documentation:** *ACID Transactions, `MERGE INTO`, Time Travel & `RESTORE`*, `https://docs.delta.io/3.2.1/`
4. **MongoDB 7.0 Manual:** *Compound Indexes, Read/Write Concerns & Replica Set Architecture*, `https://www.mongodb.com/docs/v7.0/`
5. **SeaweedFS Documentation:** *S3 Compatible Object Storage & Replication Configuration*, `https://github.com/seaweedfs/seaweedfs/wiki`
6. **DuckDB 1.1.3 Documentation:** *`httpfs` and `delta` (`delta_scan`) Extensions*, `https://duckdb.org/docs/`
7. **6698 Sayılı Kişisel Verilerin Korunması Kanunu (KVKK):** *Resmî Gazete, Sayı: 29677, 7 Nisan 2016.*
8. **BSM 461 Proje Kiti ve Senaryo Kartı:** *Sakarya Üniversitesi Bilgisayar Mühendisliği Bölümü, Şablon 3 (`iot`), Grup `B231210065`.*
<div class="sayfa-sonu"></div>


# Ekler (Sayfa Sınırı Dışı)

## 10.1 Ek: Ortam ve Ölçüm Kanıtları
- **Üye C Kanıtları:** `kanit/c_tani_olcek_kirli.txt`, `kanit/c_z10_temizleme_ozeti.txt`, `kanit/c_z3_sicak_nokta.txt`, `kanit/c_z6_servis_gecikme.txt`, `kanit/c_pano.png`
- **Rol A Kanıtları:** `kanit/z2-k15-olcum.txt`, `kanit/z4-compaction-olcum.txt`, `kanit/z5-spark-opt-olcum.txt`, `kanit/z7-delta-deney.txt`, `kanit/z11-kirilma-deney.txt`, `kanit/olcum/A.csv`
- **Rol B Kanıtları:** `kanit/b1/` (Kafka keşfi), `kanit/b2/` (bölüm sayısı, acks), `kanit/b3/`, `kanit/b4/`, `kanit/b5/`, `kanit/b6/`, `kanit/b7/`, `kanit/b8/` (Z11 kırılma: Kafka kesintisi, S3A, tepe yük), `kanit/olcum/B.csv`; karar defteri `notlar/B/B-karar-defteri.md`

![Şekil Ek.1 — Çalışma Ortamı Doğrulama Çıktısı](../kanit/ortam.png)

*Şekil Ek.1 — Yerel Docker ve bileşen doğrulama çıktısı (`kanit/ortam.png`).*

## 10.3 Veri Sözlüğü Eki (`s3://ham/iot` ve `sensorler.csv`)
| Tablo / Kaynak | Alan Adı | Veri Türü | Birim | Örnek Değer | Bilinen Kusur / Temizleme Kuralı (`Z10`) |
| :--- | :--- | :--- | :--- | :--- | :--- |
| Ham Telemetri (`jsonl`) | `olay_zamani` | `VARCHAR` (ISO-8601) | UTC Zaman | `2026-11-11T00:32:36.447Z` | Geçersiz/boş zaman damgaları karantinaya alınır |
| Ham Telemetri (`jsonl`) | `sensor_id` | `VARCHAR` | Kimlik | `sensor-097` | `1.215` boş (`null`) kayıt karantinaya alındı |
| Ham Telemetri (`jsonl`) | `bolge` | `VARCHAR` | Coğrafi Bölge | `Güneydoğu` | `1.225` boş (`null`) kayıt karantinaya alındı |
| Ham Telemetri (`jsonl`) | `sicaklik` | `DOUBLE` | `°C` | `25.28` | `1.184` boş veya `[-50, 100]` dışı değer karantinaya alınır |
| Ham Telemetri (`jsonl`) | `nem` | `DOUBLE` | `%` | `44.6` | `1.231` boş veya `[0, 100]` dışı değer karantinaya alınır |
| Ham Telemetri (`jsonl`) | `titresim` | `DOUBLE` | `mm/s` (g) | `0.139` | `1.199` boş veya `< 0` değer karantinaya alınır |
| Ham Telemetri (`jsonl`) | `tarih` | `DATE` | Gün | `2026-11-11` | Bölümleme anahtarı (`partitionBy("tarih")`) |
| Boyut (`sensorler.csv`) | `model` | `VARCHAR` | Donanım Kodu | `TX-200` | `sensor_id` üzerinden Broadcast Join ile eklenir |
| Boyut (`sensorler.csv`) | `kurulum_yili` | `BIGINT` | Yıl | `2022` | `sensor_id` üzerinden Broadcast Join ile eklenir |
