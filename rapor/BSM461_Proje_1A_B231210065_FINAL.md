# 2. Özet

**Sistem.** 200 IoT sensöründen saniyede 2.000 ölçüm (tepe 4.000) gelen bir sensör ağı için uçtan uca bir veri hattı kurduk:
Kafka 4.0 (3 bölüm, anahtar `sensor_id`) → Spark 3.5.3 Structured Streaming → Delta Lake 3.2.1 tabloları; ham veri SeaweedFS (S3)
üzerinde JSONL → temiz Parquet → Delta; toplu özetler MongoDB 7.0'da; canlı pano DuckDB `delta_scan` ile (bölüm 3, Şekil 3.1).

**Dört soru.**

- Akış A1: son 10 dakikada normal dışı davranan sensör hangisi? (bölgesinin o saatteki tabanından sapan ölçümlerin oranıyla; cevap ≤ 5 s)
- Akış A2: hangi sensör sustu (veri göndermeyi bıraktı)? (cevap ≤ 5 s)
- Toplu T1: sıcaklık, nem ve titreşim gün içinde bölgelere göre nasıl değişiyor?
- Toplu T2: anomali ve veri kaybı oranı sensör modeli ve kurulum yılına göre nasıl farklılaşıyor?

**En önemli üç bulgu** (parantez içi: raporun ilgili bölümü):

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

## 3.1 Omurga şeması

![Şekil 3.1 — Doldurulmuş omurga şeması](sekil-omurga.svg)

*Şekil 3.1 — Doldurulmuş omurga şeması: her kutuda ürün ve sürümü, oklar 1–8 garanti tablosundaki oklar.*


## 3.2 Garanti tablosu

Yönergenin üç sorusu her ok için: **kaç kopya, sıra garantisi var mı, ağ bölünürse ne olur.** Son sütun teslim garantisidir (Z8).


*Tablo 3.1 — Garanti tablosu*

| Ok | Kaç kopya? (kit → üretimde) | Sıra garantisi var mı? | Ağ bölünürse ne olur? | Teslim | Dayanak |
|---|---|---|---|---|---|
| ① Kaynak → Toplama | 1: üreticinin belleği; süreç ölürse kuyruktakiler gider → üretimde kalıcı tampon (disk) ya da kaynakta yeniden gönderim | Var: tek süreç, gönderim sırası | Bölünme bu okta değil, bir sonrakinde (Kafka'ya ulaşılamaz): ölçümler kuyrukta bekler, kuyruk dolunca üretim yavaşlar (geri basınç) | — | koddan (`uretici.py`, K-17 düzeltmesi) |
| ② Toplama → Kuyruk | **1** (tek düğüm, RF 1) → **3**, `min.insync.replicas=2` | **Var, ama yalnız bir bölümün içinde** ve yazılma sırası. Anahtar `sensor_id` → sensör başına sıra. Konunun tamamında yok; olay zamanı sırası da değil (B1'de 144 mesaj geri gitti) | Kafka 90 s yokken: kayıp **0** (ölçüldü, `kanit/b8/kesinti-k17f.txt`). Kitin eski üreticisi kuyruğu dolunca 53,5 s'de çöktü, 100.000 mesaj kayboldu (`k17c`). Üretimde: bir düğüm koparsa ISR ≥ 2 sürdükçe yazma sürer, < 2 olursa `acks=all` yazma reddedilir → tutarlılık seçilir (CP) | en az bir kez; idempotent üretici ağ kaynaklı tekrarı önler, uygulama tekrarını (%0,2) değil | ölçüldü (K-07, K-17) · belgeden (ISR davranışı) |
| ③ Kuyruk → Akış işleme | Spark tek süreç (`local[*]`); okuma konumu checkpoint'te, S3'te 1 kopya → çok düğümlü Spark, checkpoint çoğaltılmış depoda | Bölüm içinde offset sırasıyla okunur. Olay zamanı sırası yok → **watermark 2,5 dk**: geç oranı %30'da bile kayıp %0 (ölçüldü, K-13) | Kafka ~68 s yoksa sorgu düşer; `surekli.py` aynı checkpoint'ten **5,1 s**'de yeniden başlatır; 90 s kesintide kayıp **0** (ölçüldü, K-17). A2 tek "veri hattı sessiz" uyarısı basar | en az bir kez (yığın yeniden okunabilir) | ölçüldü (`kanit/b6/`, `kanit/b8/`) |
| ④ Akış işleme → Servis (Delta + konsol) | S3'te **1** (SeaweedFS çoğaltma ayarı yok, varsayılan 000) → `defaultReplication` ≥ 3 ya da bulut S3 | Delta sürümleri atomik ve sırayla işlenir; okuyan yarım yazma görmez | S3 yavaşlarsa A1 yığını 12 s (ölçüldü, K-18; çözüm `marker.retention=keep` → 0,95 s). S3 tümden kesilirse akış tarafında **ölçülmedi**; beklenen: yazma hata verir, sorgu yeniden başlar, checkpoint ilerlemediği için yığın yeniden işlenir (MERGE idempotent) | **Tablo: etkide tam bir kez** (3 × kill -9: kayıp 0, çift 0) · **konsol: en az bir kez** | ölçüldü (K-14, K-18) · belgeden (SeaweedFS varsayılanı) |
| ⑤ Kaynak → Ham depolama | **1** (SeaweedFS) → ≥ 3 | Dosya içinde üretim sırası; dosyalar arasında yok. Analizler olay saatine göre çalışır | S3 yokken yazma hata verir (A'nın deneyi okuma 22,46 s / yazma 14,87 s sonra DNS hatası, `kanit/z11-kirilma-deney.txt`); üretici yeniden çalıştırılır (aynı `--grup` + `--son-gun` → aynı veri, K-15) | — | ölçüldü (A, Z11) |
| ⑥ Ham → Toplu işleme | **1** → ≥ 3 | Sıra gerekmez (toplu) | Yazma ortasında süreç ölürse: **Parquet** yarım kalır (2.850.003 satır kayıp, hata vermeden eksik okunur), **Delta** atomik kalır (v0 sağlam, 3.000.000 satır) (ölçüldü, Z7) · S3 dönünce 11,06 s'de `healthy`, yeni sürüm yazıldı (Z11) | Delta `overwrite` atomik → yeniden çalıştırmada tam bir kez | ölçüldü (`kanit/z7-delta-deney.txt`, `z11-kirilma-deney.txt`) |
| ⑦ Toplu işleme → MongoDB *(C onayladı)* | **1** (tek `mongod`, replica set yok) → 3 üyeli replica set, `writeConcern: majority` | Sıra gerekmez; her yükleme koleksiyonu baştan yazar | **ölçülmedi.** Kod koleksiyonu silip yeniden yazıyor (`delete_many` + `insert_many`) → yükleme sırasında okuyan boş/eksik görebilir (koddan). Öneri: geçici koleksiyona yaz + `renameCollection` | yeniden çalıştırınca aynı sonuç (üzerine yazma) | koddan (`servis/pano_api.py`, `z6_mongo_yukle_olcum.py`) |
| ⑧ Servis → Sunum *(C onayladı)* | — (okuma) | Pano en yeni pencereyi gösterir (`ORDER BY pencere_bit DESC`) | Delta 30 s'de bir yazıldığı için pano 30–50 s geride (C, bölüm 9). Mongo yoksa: sayfa (`GET /`) 0,018 s'de HTTP 200 döner, ama `/api/ozet` ve `/api/anomaliler` istemcinin 25 s beklemesinde yanıt vermez (PyMongo sunucu seçim zaman aşımı varsayılanı 30 s, belgeden); Mongo yeniden başlayınca 4,2 s içinde 200 sensör okunur (ölçüldü, `kanit/c_z11_mongo_deney.txt`) | okuma | bölüm 9 (pano), bölüm 11 satır 10 |

## 3.3 Kitin tek bilgisayar sadeleştirmeleri ve üretimde olması gereken


*Tablo 3.2 — Kitin tek bilgisayar sadeleştirmeleri ve üretimde olması gereken*

| Sadeleştirme (kitte) | Neden sorun | Üretimde | Dayanak |
|---|---|---|---|
| Tek Kafka düğümü, `replication.factor=1` (`KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1`) | düğüm ölünce konu ve okuma konumları gider; `acks=all` = `acks=1` olur (B2'de hız farkı %1,6'nın altında) | 3 düğüm, RF 3, `min.insync.replicas=2`, rack/bölge dağılımı | ölçüldü (K-07) · belgeden |
| SeaweedFS tek düğüm, çoğaltma yok | disk ya da süreç kaybında ham veri, Delta tabloları ve checkpoint gider | `defaultReplication` ≥ 3 ya da bulut nesne deposu | belgeden |
| Spark `local[*]`, tek sürücü; A1 sürücü belleği 1 GB | kartın ~2,79 katında A1 `OutOfMemoryError` ile kapandı (K-19) | küme yöneticisi (YARN/Kubernetes), 2 GB+ ya da RocksDB durum deposu | ölçüldü (K-19) · çözüm ölçülmedi |
| MongoDB tek `mongod` | düğüm ölünce servis durur; `majority` yazma yok | 3 üyeli replica set | belgeden |
| Güvenlik kapalı (Kafka PLAINTEXT, S3 sabit anahtar, Mongo şifresiz) | ağdaki herkes okur/yazar; sensör verisi kişisel değil ama işletme verisi (KVKK notu, C) | TLS + SASL (Kafka), IAM/anahtar döndürme (S3), kimlik doğrulama (Mongo) | koddan (`docker-compose.yml`) |
| Tek üretici süreci, 1.896 olay/s'de doyuyor | kartın tepe hızına (4.000/s) tek süreç yetmez; K-19'da iki üretici kullanıldı | üretici başına bölüm, çok süreç | ölçüldü (K-19) |

# 4. Ölçek ve Eşik Kararı (Z1)

## 4.1 Ölçek ve Kapasite Hesabı (Z1)
K-15 kanonik veri kümesi (3.000.000 olay, 430.604.846 bayt = 410,66 MiB) üzerinde olay başına ortalama ham JSON boyutu **`143,53 bayt`** ölçüldü (`kanit/c_tani_olcek_kirli.txt`). Aşağıdaki satırlar bu ölçümden yapılan **hesaptır** (1 GiB = 2³⁰ bayt):

- **Günlük olay sayısı:** 2.000 olay/s × 86.400 s = **172.800.000 olay/gün**
- **Günlük ham hacim:** 172.800.000 × 143,53 bayt = **23,10 GiB/gün** (24,80 GB)
- **30 günlük ham hacim:** **692,98 GiB** tek kopya; 3 kopya ile **2.078,95 GiB** (~2,03 TiB)
- **Parquet + Zstd ile 30 gün:** ham sıkıştırmada ölçülen oranla (%91,93; Z2) **~55,9 GiB**, temiz ve zenginleştirilmiş katmanda ölçülen oranla (%81,2; Z10) **~130,2 GiB** (tek kopya)
- **Tepe ağ yükü:** 4.000 olay/s × 143,53 bayt × 8 = **4,59 Mbit/s**

## 4.2 Ortalamaya mı, tepeye mi göre?
İki kaynağı ayrı planladık:

- **İşleme kapasitesi tepeye göre.** Uyarı sınırı (5 s) tepe anda da geçerlidir; ortalamaya göre kurulan hat, tepede sınırı aşar. Bunu ölçtük: kart hızında (1.896 olay/s) A1 20/20 atağı en çok 3,84 s'de yakaladı, kartın 1,85 katında (3.697 olay/s) ilk ayarla 20 atağın 10'u 5 s'yi aştı; uyarı yolundaki ayıklama kaldırılınca 20/20 ≤ 4,30 s oldu (bölüm 11, K-19).
- **Depolama ortalamaya göre.** Disk hacmi günlerin toplamıdır; tepe saatler ortalamanın içinde kalır. 30 günlük hacim yukarıdaki ortalama hesaptır.

## 4.3 Tek makine mi, dağıtık mı? İlk ne tıkanır?

- **Hacim tek makineye sığar.** 30 günlük ham veri tek kopyada ~693 GiB, Parquet + Zstd ile ~56–130 GiB (hesap); tek bir sunucu diskine sığar. Toplu işler tek makinede saniyeler sürdü (14 gün, 3.000.000 kayıt: Z10 temizliği 36,97 s, T1/T2 tabloları 23,83 s; ölçüldü).
- **Akış da kart hızında tek makinede yetiyor** (yukarıdaki ölçüm). 3 Kafka bölümüyle 20.000 olaylık yığın 507 ms'de işlendi (≈ 39.000 olay/s; hesap, bölüm 6).
- **Yine de üretimde dağıtık ve çoğaltmalı kurarız; sebep hacim değil dayanıklılık.** Kitte her bileşen tek kopya ve tek düğüm (Tablo 3.2); bir disk ya da süreç kaybı veriyi ve hizmeti götürür.
- **Ölçtüğümüz tıkanma sırası** (bölüm 11): ① kitte tek Python üreticisi 1.896 olay/s'de doyuyor (kartın tepesi 4.000/s); ② kartın 1,85 katında A1'in uyarı yığını 2 s'yi aşmaya başlıyor; ③ kartın 2,79 katında (5.575 olay/s) A1'in 1 GB sürücü belleği doluyor (`OutOfMemoryError`). Yani gerçek ölçekte ilk tıkanan **akış işinin tek sürücüsü** (bellek ve yığın süresi) olur.

## 4.4 Veri 10 katı, 100 katı olsaydı

*Tablo 4.1 — Veri 10 katı, 100 katı olsaydı*

| | Kart (1×) | 10× | 100× |
| :--- | ---: | ---: | ---: |
| Ortalama / tepe hız (olay/s) | 2.000 / 4.000 | 20.000 / 40.000 | 200.000 / 400.000 |
| Günlük ham hacim | 23,1 GiB | 231 GiB | 2,26 TiB |
| 30 gün ham, tek kopya | 693 GiB | 6,77 TiB | 67,7 TiB |
| 30 gün Parquet + Zstd (%91,93) | 55,9 GiB | 559 GiB | 5,46 TiB |
| Tepe ağ yükü | 4,6 Mbit/s | 46 Mbit/s | 459 Mbit/s |

*(Tablonun tamamı hesap: aynı olay boyutu ve aynı sıkıştırma oranı varsayıldı.)*

- **10×:** Tepe hız (40.000 olay/s), tek makinede ölçtüğümüz akış işleme hızının (≈ 39.000 olay/s, hesap) sınırına gelir ve A1 kartın 2,79 katında zaten belleği doldurdu. Spark kümeye (YARN/Kubernetes) taşınır, durum RocksDB durum deposuna alınır; Kafka 3 düğüm ve daha çok bölüm (bölüm sayısı okuyucu sayısını sınırlar); ham veri birkaç TiB olduğu için nesne deposu çoğaltmalı ve çok düğümlü olur. (öneri; ölçülmedi)
- **100×:** Tek makine hiçbir katmanda yetmez: 30 günde ~68 TiB ham veri, saniyede 400.000 olay. Kafka bölüm sayısı onlarca olur ve sensör anahtarıyla dağılım yeniden ölçülmelidir (200 anahtarda bölüm arttıkça dengenin bozulduğunu ölçtük: 12 bölümde 1,45; bölüm 6). Ham JSONL'i 30 gün tutmak yerine kısa süre tutup Parquet'e çevirmek depolamayı ~12 kat azaltır (ölçülen %91,93). Servis tarafı (sensör başına özet, 200 belge) sensör sayısı artmadıkça büyümez; sensör sayısı artarsa MongoDB parçalama (shard) gerekir (bölüm 9). (öneri; ölçülmedi)

# 5. Depolama: Biçim, Nesne Deposu ve Tablo Biçimi (Z2, Z4, Z7)

## 5.1 Biçim ve Sıkıştırma Karşılaştırması (Z2)
K-15 kanonik verisi (`s3a://ham/iot/tarih=*/*.jsonl`, 3.000.000 satır, 14 dosya) üzerinde ham `jsonl` ile eşit 14 dosyaya yazılan `parquet_snappy`, `parquet_zstd` ve `parquet_gzip` karşılaştırıldı (`kanit/z2-k15-olcum.txt`):


*Tablo 5.1 — Biçim ve Sıkıştırma Karşılaştırması*

| Biçim | Dosya | Boyut (Bayt) | Boyut (MiB) | Tasarruf | Yazma (sn) | Okuma Ort. (sn) | Okuma Med. (sn) | Hızlanma (Ort. / Med.) |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `jsonl` | 14 | 430.604.846 | 410,66 | %0,00 | — | 1,608 | 1,631 | 1,00x / 1,00x |
| `parquet_snappy` | 14 | 46.346.012 | 44,20 | %89,24 | 8,40* | 0,637 | 0,543 | 2,52x / 3,00x |
| `parquet_zstd` | 14 | 34.743.336 | 33,13 | %91,93 | 4,55 | 0,457 | 0,447 | 3,52x / 3,65x |
| `parquet_gzip` | 14 | 33.884.530 | 32,31 | %92,13 | 5,40 | 0,436 | 0,428 | 3,69x / 3,81x |

*\*İlk yazım (`parquet_snappy`) JVM JIT ve S3 bağlantı havuzu ısınmasını içerir.*

Sütunlu Parquet yapısı sayesinde en yavaş Parquet seçeneği (`parquet_snappy`) bile `jsonl`'ye göre ortalamada 2,52x (medyanda 3,00x) hızlandı. Yerel SeaweedFS S3A katmanında HTTP nesne aktarım maliyeti CPU sıkıştırma/açma maliyetine baskın çıktığı için daha küçük boyuta inen `parquet_zstd` (33,13 MiB) ve `parquet_gzip` (32,31 MiB), `parquet_snappy` (44,20 MiB) karşısında okumada da öne geçti. `gzip` depolamada 0,82 MiB daha küçük ve okumada 0,021 sn daha hızlı olmakla birlikte, `zstd` yazmada %15,7 daha hızlı (4,55 sn vs 5,40 sn) olduğu için sonraki aşamalarda varsayılan codec olarak seçildi.

**Projection ve predicate pushdown çalışıyor mu?** Z5 sorgusunun `explain()` çıktısında Parquet taraması (`kanit/z5-explain-planlari.txt`, düğüm 1):
`PushedFilters: [IsNotNull(bolge), IsNotNull(sicaklik), IsNotNull(nem)]` ve
`ReadSchema: struct<olay_zamani, sensor_id, bolge, sicaklik, nem>`. Filtre dosya okuyucusuna itildi; sorgunun kullanmadığı `titresim` sütunu
hiç okunmuyor (projection). `tarih` bölüm sütunu klasör adından gelir; tek gün sorgusunda okunan klasör sayısı 14'ten 1'e iner (aşağıdaki bölümleme ölçümü).

## 5.2 Bölümleme ve Küçük Dosya Compaction (Z4)
`tarih` sütununa göre bölümlenmiş `Parquet + Zstd` verisinde 280 küçük dosya (`ort. 131,7 KiB`, toplam 36,00 MiB) ile compaction sonrası 14 dosya (`ort. 2,35 MiB`, gün başına 1 dosya, toplam 32,85 MiB) karşılaştırıldı (`kanit/z4-compaction-olcum.txt`):

- Dosya sayısı `280 → 14` (20,0x azalma) ile metadata/footer yükünün azalmasına bağlı olarak toplam boyutta ek %8,75 küçülme elde edildi.
- 14 günlük tam taramada küçük dosyalı ilk tekrar soğuk başladığı için (2,037 sn; sonraki tekrarlar 1,007 sn ve 0,996 sn) compaction hızlanması **ortalamadan 3,21x** (`1,346 → 0,419 sn`), soğuk ilk tekrar etkisinden arındırılmış **medyandan 2,47x** (`1,007 → 0,408 sn`) olarak ölçüldü.
- 2026-11-15 tek gün sorgusu ortalamada `0,323 → 0,230 sn` (1,41x), medyanda `0,317 → 0,214 sn` (1,48x) hızlandı; kompakt katmanda `14 gün → 1 gün` partition pruning 1,83x (ort.) / 1,91x (med.) ek hızlanma verdi.
- 280 küçük dosyanın paralel yazımında (26,08 sn) 16 yazıcı 1 GiB varsayılan heap sınırında row-group küçültme uyarısı üretirken, 14 dosyalık compaction 3,74 sn'de uyarı üretmeden tamamlandı.

**Dizin düzeni.** Ham veri `s3://ham/iot/tarih=YYYY-MM-DD/*.jsonl`, temiz katman `s3://islenmis/iot/temiz/tarih=…/`, tablolar `s3://tablolar/<tablo>/`. Bölüm anahtarı `tarih`, çünkü toplu sorular gün ve saat üzerinden soruluyor ve tek gün sorgusu budamayla 1,83× hızlandı (ölçüldü). `sensor_id` ile bölmek 200 × 14 = 2.800 klasör ve gün başına 200 küçük dosya demekti; küçük dosya sorununu büyütürdü (hesap).

**HDFS yerine nesne deposunun bedeli.**

- *Listeleme:* S3'te gerçek klasör yoktur; bir "klasörü" okumak, önekle bütün anahtarları sayfa sayfa listelemektir. Dosya sayısı arttıkça sorgu başlamadan önceki listeleme ve dosya açma yükü artar; 280 küçük dosyanın 14 dosyaya göre 2,47× yavaş taranmasının bir kısmı budur (yorum; listeleme ayrıca ölçülmedi).
- *Atomik yeniden adlandırma yok:* HDFS'te bir iş çıktısını geçici klasöre yazıp tek bir `rename` ile yayınlar. S3'te `rename` kopyala + sil demektir, atomik değildir. Bunun sonucunu ölçtük: düz Parquet'e `overwrite` sırasında süreç öldürülünce eski veri silinmiş, yeni verinin yalnız 149.997 satırı kalmıştı ve okuma **hata vermeden** eksik sonuç döndürdü (Z7, bu bölümün sonunda). Bu yüzden paylaşılan tabloları Delta ile yazıyoruz: işlem günlüğüne commit girmeyen dosya okunmaz.

## 5.3 Delta Lake Time Travel ve Kesilen Yazma (`SIGKILL`) Deneyi (Z7)
`s3a://islenmis/z7_deney/delta_tt` üzerinde 2026-11-15 verisi (`v0`, 214.285 satır, `Akdeniz: 31.220`) yazıldıktan sonra hatalı `DELETE FROM ... WHERE bolge = 'Akdeniz'` (`v1`, 183.065 satır, `Akdeniz: 0`) çalıştırıldı. `versionAsOf=0` (1,56 sn) ile önceki sürüm doğrulandı ve `RESTORE TABLE ... TO VERSION AS OF 0` (`v2`, 6,22 sn) ile 214.285 satır (`Akdeniz: 31.220`) eksiksiz geri yüklendi (`kanit/z7-delta-deney.txt`).

3.000.000 satırlık `overwrite` işlemi sırasında sürece `SIGKILL` gönderildiğinde:

- **Parquet (`v2` committer):** `_SUCCESS=False` oluştu ve mevcut `v0` silinip yarım yazılan 149.997 satır kaldı (2.850.003 satır kayıp; okuma hata vermeden eksik veri döndürdü).
- **Delta Lake:** S3'te 3 adet yetim `.parquet` dosyası kalmasına rağmen `_delta_log` içinde yeni sürüm onaylanmadığından tablo atomik olarak `v0_saglam` (3.000.000 satır) durumunda kaldı.

# 6. Bölümleme, Çoğaltma ve Tutarlılık (Z3)

## 6.1 Sıcak Nokta (Data Skew) ve Tuzlama Analizi (Z3)
200 sensör anahtarı üzerindeki olay dağılımı ölçüldüğünde (`kanit/c_z3_sicak_nokta.txt`):

- En az olay: **10.673**, ortanca: **15.382**, en çok: **15.777** (`sensor-163`).
- Çarpıklık oranı (`en çok / ortanca`) yalnızca **1,03×** çıkmıştır.
- Spark 3.5 (`AQE kapalı`, 16 shuffle bölümü) üzerinde tuzlamasız toplama **1,97 sn**, `N=10` iki aşamalı tuzlamalı toplama ise **2,24 sn** (+0,26 sn ek shuffle maliyeti) sürmüştür. Belirgin bir anahtar çarpıklığı olmadığı için üretim hattında tuzlama uygulanmamıştır.

## 6.2 Konu tasarımı: bölüm sayısı, anahtar, sıralama (K-05, K-06)

**Bölüm sayısı = 3.** 20.000 olaylık yığın (tepe × 5 s) farklı bölüm sayılarıyla işlendi:


*Tablo 6.1 — Bölüm sayısı = 3*

| Bölüm | 1 | **3** | 6 | 12 |
|---|---|---|---|---|
| Ortalama işleme (ms) | 617 | **507** | 516 | 508 |
| Denge, `sensor_id` (en dolu ÷ ortalama) | – | **1,064** | 1,399 | 1,450 |

- Hepsi 5.000 ms sınırının çok altında; 3'ten sonra hız kazancı yok.
- Bölüm arttıkça denge bozuluyor, çünkü 200 anahtar az.
- 3 bölüm, ileride üç okuyucuya (makineye) bölmeye izin veriyor. Bölüm sayısı sonradan azaltılamaz; artırılırsa anahtar→bölüm eşlemesi değişir.
- 3 bölümde 20.000 olay 507 ms'de işlendi (hesap: ≈ 39.000 olay/s, tepenin ~10 katı). Yük bunun ötesine çıkarsa bölüm artırımı ve çok makine gerekir.

**Anahtar = `sensor_id`.** Aynı anahtar aynı bölüme düşer ve o bölümde yazılma sırasıyla durur. 3 bölümde denge:


*Tablo 6.2 — Anahtar = `sensor_id`*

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
- Aynı sensörün tekrar kopyalarının aynı bölüme düşmesi (§8.4).
- İleride "her sensörün son durumu" için log compaction imkânı.

**Bulgu (doğrulandı, `kanit/b8/bolumleyici-dogrulama.txt`):** Aynı anahtar Python üreticisinde ve Java istemcisinde farklı bölüme düşebiliyor
(denge 1,105 ↔ 1,064). Python üreticisinin yazdığı 201 anahtarın:

- 201'i librdkafka'nın `crc32 % 3` formülüyle uyuşuyor;
- yalnız 59'u Java'nın `murmur2 % 3` formülüyle uyuşuyor.

Sonuç: aynı konuya iki farklı istemciyle yazılırsa anahtar başına sıra garantisi bozulur. Tek üretici kullandığımız için bizde bu risk yok.

**Çoğaltma:** Kitte tek Kafka düğümü olduğu için replika 1. Üretimde replika 3 ve `min.insync.replicas=2` olmalıdır (öneri; kitte ölçülemez).

## 6.3 Üretici ayarları: `acks=all` + idempotent (K-07)


*Tablo 6.3 — Üretici ayarları: `acks=all` + idempotent*

| Ayar | Ne sağlar | Bedel |
|---|---|---|
| `acks=all` | Mesaj, eşzamanlı bütün kopyalar yazınca onaylanır → düğüm çökmesinde kayıp yok | Her mesajda en yavaş kopya beklenir |
| idempotent | Ağ hatasında yeniden gönderilen mesaj ikinci kez yazılmaz (üretici kimliği + sıra numarası) | Küçük üst bilgi |

**Ölçüm (B2):** Dört ayar kombinasyonunun hızı 47.839–48.623 olay/s; fark %1,6'nın altında. Kitte fark çıkmamasının üç nedeni var:

1. Replika 1 olduğu için `all` = 1.
2. Darboğaz Kafka değil, Python üreticisi.
3. Ağ hatası olmadığı için yeniden deneme yok.

**Faydası B8'de ölçüldü (`kanit/b8/kesinti-k17*.txt`):** Kafka 20 s durdurulup başlatıldı.

- `acks=0` ile 1 ölçüm sessizce kayboldu (583.945 üretildi → 583.944 Kafka'da; tek koşu).
- `acks=all` ile üç koşuda kayıp 0.

**Sınır:** `acks` yalnız Kafka'ya gönderilmiş mesajı korur, üreticinin yerel kuyruğundakini korumaz. Kafka 90 s kapalı kalınca kitin üreticisi
kuyruk dolduğu için çöktü ve 100.000 mesaj kayboldu (§11.3, K-17).

**Idempotent üretici tekrarı neden önlemiyor?** Verideki tekrarlar (~%0,2) ağ kaynaklı değil, uygulama düzeyinde: aynı olay iki ayrı `send` ile
gönderiliyor. Kafka bunları iki ayrı mesaj görür; ayıklama Spark'ta yapılır (§8.4).

## 6.4 Tutarlılık seçimi: ağ bölünmesinde C mi A mı? (PACELC)
Sistemin seçimi **PC/EC**: bölünmede (P) tutarlılık (C), normal çalışmada (E) gecikme yerine tutarlılık (C). Gerekçe kartta: kayıp sınırı %0,1 ve sayımların doğru olması, birkaç saniyelik ek gecikmeden önemli; uyarı süresini ayrı hızlı yol karşılıyor (§8.1).


*Tablo 6.4 — Tutarlılık seçimi: ağ bölünmesinde C mi A mı? (PACELC)*

| Bileşen | Bölünmede (P) | Normalde (E) | Dayanak |
| :--- | :--- | :--- | :--- |
| Kafka (`acks=all`, üretimde `min.insync.replicas=2`) | eşzamanlı kopya < 2 kalırsa yazma reddedilir → **C**; üretici bekletir (geri basınç) | her mesajda kopyalar beklenir → **C** (kitte replika 1, hız farkı < %1,6) | belgeden (ISR) · ölçüldü (B2, K-17) |
| Delta Lake üzerinde S3 | S3'e ulaşılamazsa yazma hata verir, yarım sürüm oluşmaz → **C** | commit atomik; okuyan yalnız onaylı sürümü görür → **C** | ölçüldü (A, Z7, Z11) |
| MongoDB (üretimde 3 üyeli replica set, `writeConcern: majority`) | çoğunluk yoksa yazma beklenir/reddedilir → **C** | çoğunluk onayı beklenir → **C** | belgeden; kitte tek `mongod` |
| Pano (okuma) | Mongo yoksa veri göstermez (bölüm 11, satır 10) | Delta 30 s'de bir yazıldığı için ~30–50 s geriden okur → bilerek **güncellik payı** | ölçüldü (C, Z11) · koddan |

Pano bu kuralın tek gevşek yeri: görüntü birkaç on saniye eski olabilir, ama eski olduğu bilinir; yanlış sayı göstermez.

# 7. Toplu Hat (Z5)

## 7.1 Spark Yürütme Planı ve Optimizasyonu (Z5)
`s3a://islenmis/z4_deney/kompakt` (3.000.000 satır) ile `s3a://tablolar/iot_t1` (2.352 satır) birleştirilip `bolge` ve `sensor_id` bazında sapma hesabı yapılan sorguda (`207 grup / 2.990.321 eşleşen ölçüm`) `local[8]` ve `4g` heap ile üç yapılandırma ölçüldü (`kanit/z5-spark-opt-olcum.txt`, `kanit/z5-explain-planlari.txt`; Spark UI görüntüleri aynı koşudan alınmıştır):


*Tablo 7.1 — Spark Yürütme Planı ve Optimizasyonu*

| Yapılandırma | Join / Plan Özeti | Tekrar 1 (sn) | Tekrar 2 (sn) | Tekrar 3 (sn) | Ortalama (sn) | Medyan (sn) | Baz'a Hız (Ort. / Med.) |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| `baz_sortmerge_200` | `SortMergeJoin=1`, `Exchange=4` | 11,333 | 7,134 | 8,834 | 9,101 | 8,834 | 1,00x / 1,00x |
| `varsayilan_spark` | `BroadcastHashJoin=1`, `Exchange=2` | 4,428 | 4,275 | 3,560 | 4,088 | 4,275 | 2,23x / 2,07x |
| `optimize_rol_a` | `BroadcastHashJoin=1`, `Exchange=2`, `shuffle=16` | 3,514 | 3,408 | 3,176 | 3,366 | 3,408 | 2,70x / 2,59x |

Varsayılan 1 GiB heap + 16 iş parçacığı ortamında `dropDuplicates` shuffle aşaması `OutOfMemoryError` ile kesildiği için bellek/paralellik `4g` ve `local[8]` olarak yapılandırıldı. Hızlanmanın ana bölümü (`SortMergeJoin → BroadcastHashJoin`, `Exchange: 4 → 2`) AQE açıkken Spark 3.5 tarafından otomatik seçilmekte olup, `optimize_rol_a` tarafındaki açık `broadcast` ve `shuffle.partitions=16` ayarı plan kararlılığını garanti ederken Spark varsayılanının üzerine ek 1,21x ortalama (1,25x medyan) kazanç sağlamıştır. Spark UI görüntülerinde (`kanit/z5-spark-ui-baz-karsilastirma.png`, `kanit/z5-spark-ui-optimize.png`) `baz_sortmerge_200` aşamasındaki 608 görevlik yük ile düşük bölümlü görev dağılımı doğrudan görülmektedir.

**İşin map / shuffle / reduce yapısı** (`kanit/z5-explain-planlari.txt`; `baz_sortmerge_200` planındaki düğüm numaraları):

1. *Map:* Parquet taraması + `IsNotNull` filtresi + `saat` sütununun hesaplanması (düğüm 1–4). Her görev kendi dosya parçasında çalışır, veri taşınmaz.
2. *Shuffle 1 — tekrar ayıklama (Exchange 7):* `dropDuplicates`, aynı satırın bütün kopyalarının aynı göreve gelmesini ister; satırlar `hashpartitioning(olay_zamani, sensor_id, sicaklik, nem)` ile dağıtılır. **Kaçınılmaz:** tekrarlar farklı dosyalarda olabilir.
3. *Shuffle 2 ve 3 — birleştirme (Exchange 11 ve 16):* `SortMergeJoin`, iki tarafın da `(tarih, saat, bolge)` anahtarına göre bölünüp sıralanmasını ister; büyük taraf (2.990.321 ölçüm) ve küçük taraf (`iot_t1`, 2.352 satır) ayrı ayrı karıştırılır. **Kaçınılabilir:** küçük taraf her göreve kopyalanırsa (`BroadcastExchange`) büyük tarafın taşınması gerekmez.
4. *Reduce — toplama (Exchange 21):* `(bolge, sensor_id)` için sapma ortalaması; önce her görevde kısmi toplam (`HashAggregate` 20), sonra anahtara göre shuffle ve son toplam (22). **Kaçınılmaz:** aynı sensörün ölçümleri birçok görevdedir.

**Performans kararı:** `optimize_rol_a` planında 11 ve 16 numaralı shuffle'lar yok; yerine tek `BroadcastExchange` var (`Exchange=4 → 2`) ve kalan iki shuffle 200 yerine 16 bölümle yapılıyor. Önce 9,101 s, sonra 3,366 s (ort., 3 tekrar; 2,70×). Neden: 2.352 satırlık tabloyu her göreve kopyalamak, 3 milyon satırı ağdan taşımaktan ucuz; 3 milyon satırlık iş için 200 bölüm çok küçük görev üretir (Spark UI'da 608 görev, Şekil 7.1).

![Şekil 7.1 — Spark UI, Jobs sayfası: baz_sortmerge_200 (iş 11: 5 aşama, 608 görev, 8 s) ile varsayilan_spark işleri (7–9 görev)](../kanit/z5-spark-ui-baz-karsilastirma.png)

*Şekil 7.1 — Spark UI (Jobs): `baz_sortmerge_200` tekrar 3, 5 aşama / 608 görev / 8 s sürerken Spark varsayılanı (AQE + otomatik broadcast) aynı sorguyu 7 ve 9 görevlik işlerle 3 s ve 1 s'de bitiriyor (`kanit/z5-spark-ui-baz-karsilastirma.png`; `z5-spark-ui-optimize.png` aynı koşu).*

## 7.2 Toplu hattın tamamı: ham → temiz → zenginleştirme → tablolar

1. **Temizleme** (`is/z10_temizle.py`, 36,97 s): `s3a://ham/iot/*/*.jsonl` ham kayıtlarından tam tekrarlar (`dropDuplicates`) ve eksik/fiziksel sınır dışı kayıtlar ayrılır (bölüm 10).
2. **Zenginleştirme:** temiz 2.987.912 kayıt `sensorler.csv` boyut tablosuyla `BroadcastHashJoin` ile birleştirilir ve `tarih` bölümlü Parquet olarak `s3a://islenmis/iot/temiz` katmanına yazılır.
3. **Toplulaştırma ve tablolar** (`is/iot_esik.py`, `is/iot_t1_t2.py`, 23,83 s): `iot_esik` (504 satır = 7 bölge × 24 saat × 3 ölçü), `iot_t1` (2.352 satır = 14 gün × 24 saat × 7 bölge) ve `iot_t2` (39 satır = model × kurulum yılı) Delta Lake tabloları (`kanit/z5-iot-t1-t2-dogrulama.txt`, `kanit/z5-iot-esik-dogrulama.txt`).

# 8. Akış Hattı (Z8)

## 8.1 Senaryo kartı ve ana gerilim


*Tablo 8.1 — Senaryo kartı ve ana gerilim*

| Hız | Tepe | Uyarı | Geç veri | Kayıp sınırı |
|---|---|---|---|---|
| 2.000 ölçüm/s | ×2 = 4.000/s | **5 s** | olayların %15'i en çok **2 dk** geç | ≤ %0,1 |

Az ölçüm kaybetmek için geç gelen ölçümü 2 dakika beklemek gerekir; uyarı ise 5 saniyede çıkmalıdır. Çözümümüz bu iki işi **iki ayrı ana**
ayırmaktır: uyarı, pencerenin kapanmasını beklemeden her 2 saniyelik yığında güncellenen sayımdan çıkar (`update` kipi). Kesin sayı ise
watermark geçince oluşur. Böylece uzun watermark yalnız belleği büyütür, uyarıyı geciktirmez (§8.5).

**Hat:** `uretici.py` → Kafka konusu `sensorler` (3 bölüm, anahtar `sensor_id`) → iki Spark Structured Streaming işi:

- **A1** "son 10 dk'da normal dışı sensör" (`is/akis/a1_anomali.py`),
- **A2** "susan sensör" (`is/akis/a2_susan.py`).

Her iş iki yola ayrılır:

- **hızlı yol:** her 2 s'de (A2'de 1 s) konsola uyarı;
- **kayıt yolu:** her 30 s'de Delta tablosuna MERGE (`s3a://tablolar/akis_iot_a1`, `akis_iot_a2`).

Checkpoint'ler `s3a://islenmis/_checkpoint/iot/` altındadır.

## 8.2 A1 — "son 10 dakikada normal dışı sensör" (K-08, K-09a–e)

**Normal dışı ölçüm (K-09a, A ile ortak; T2 aynı tabloyu kullanır):** Ölçüm, kendi bölgesinin o saatteki medyanından **5 × dirençli ss**'den
fazla saparsa anomalidir (dirençli ss = 1,4826 × MAD).

- Eşik tablosu 7 bölge × 24 saat × 3 ölçü = 504 satırdır.
- A'nın Spark tablosu B'nin bağımsız DuckDB hesabıyla 504/504 satırda aynı çıktı (fark 0,0).
- 3σ kuralı nemde sıçrama yokken ölçümlerin %0,25'ini işaretliyordu (k = 4'te %0,005). Bölge×saat tabanında k = 4/5/6 için oran %0,40'ta sabit kaldı (plato).

**Normal dışı sensör (K-09b–e):** Tek sıçrama sensörü normal dışı yapmaz.

- Toplu veride 190 sağlam sensörün sıçrama oranı %0,2–0,4; bu bağımsız ölçüm hatası.
- Arızalı 10 sensörde oran %2,0–2,7 ve sıçramalar kümeli.

Kural, ölçümle üç adımda bulundu:


*Tablo 8.2 — A1 — "son 10 dakikada normal dışı sensör"*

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


*Tablo 8.3 — Trigger = 2 s*

| Trigger | En kötü gecikme |
|---|---|
| 1 s | 1,77 s |
| **2 s** | **2,43 s** |
| 5 s | 5,65 s (26 yığının 18'i 5 s'yi aştı) |

Kitin varsayılanı olan 10 s kartı ihlal eder.

## 8.3 A2 — susan sensör (K-10, K-10b)

A2 **gelmeyen** veriyi arar. Spark gelmeyen anahtar için satır üretmez. Bu yüzden her yığında sensör listesi (`sensorler.csv`) ile bir
"son görülme" tablosu karşılaştırılır (`foreachBatch`).

İki tasarım kararı ölçümle zorunlu oldu:

1. **Son görülme = sensörün en büyük olay saati** (varış saati değil). Sensör sustuktan sonra eski ölçümleri ~2 dk boyunca geç gelmeye devam
   ediyor; varış saatine bakan kural susmayı 98–118 s geç gördü (B4).

2. **"Şimdi" = bütün sensörlerdeki en yeni olay saati** (duvar saati değil). Hat takılırsa "şimdi" de durur ve 200 sensöre birden yanlış alarm çıkmaz.
   Bu tasarım Kafka kesintisinde sınandı: altı koşuda kesinti kaynaklı sensör alarmı 0 (K-17).

**Yöntem yarışı (`kanit/b4/a2-sonuc-yaris1.txt`; 30 dk, 3,5 M mesaj, iki yöntem aynı işte aynı veride):**


*Tablo 8.4 — Yöntem yarışı*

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


*Tablo 8.5 — A2 — susan sensör*

| Eşik / yoklama | Koşu ortası susma (en az / medyan / en çok) | Yanlış alarm | A1'in 2 s'yi aşan yığını |
|---|---|---|---|
| 4 s / 2 s (`dog1`) | 4,5 / 5,0 / 6,3 s | 0 | %0,3 |
| **3 s / 1 s (`k10b1`, seçilen)** | **4,2 / 4,3 / 4,4 s** | 0 | %9 |
| 3 s / 0,5 s (`k10b2`) | 3,1 / 3,4 / 3,5 s | 0 | %19 |

Yarım saniyelik yoklama bir saniye daha kazandırıyor, ama aynı makinedeki A1'in yavaşlayan yığınlarını iki katına çıkarıyor. 3 s / 1 s kartı tutuyor.

**Sınırlar:**

- Koşu başında zaten susan sensörler, işin açılışından 5,4 s sonra bulunur (tek seferlik).
- Eşik üretim hızına bağlıdır: daha yavaş hızda sağlam sessizlik uzar.

## 8.4 Yazma biçimi ve tekrar ayıklama (K-11a, K-12)

**Hızlı yol / kayıt yolu (K-11a, `kanit/b5/k11a-sonuc.txt`).** İlk tasarım her 2 saniyelik yığında Delta tablosuna da yazıyordu:


*Tablo 8.6 — Hızlı yol / kayıt yolu*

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


*Tablo 8.7 — Tekrar ayıklama*

| Anahtar | Atılan | Sonuç |
|---|---|---|
| ham mesaj (değer baytları) | 2.351 (%0,201) | kalan 1.169.819 = üreticinin "gönderildi" sayısı, birebir |
| ayrıştırılmış bütün alanlar | 2.351 | aynı |
| (sensor_id, olay_zamani) | 130.497 (%11,1) | **128.146 gerçek ölçümü yanlışlıkla atar** |

Seçilen anahtar: ham mesajın 8 baytlık özeti (`xxhash64`) + olay saati (`dropDuplicates` + watermark).

- Tekrar çiftlerinin hepsi aynı bölümde, ardışık ofsette ve en çok 1 ms arayla. Bu yüzden durumu watermark süresi kadar tutmak yetiyor.
- A1 sonucuna etkisi küçük: ayıklanmasa sıçrama 3.459, ayıklanınca 3.454 (oran farkı 0,0002 puan). Ama ölçüm sayıları ayıklanmazsa %0,2 şişik kalır.
- A2'de ayıklama yok: A2 sensör başına en büyük olay saatini tutar, tekrar bunu değiştirmez.
- **B8 sonrası değişiklik (K-19, §11.3):** tepe yükte A1'in uyarı yolu 5 s'yi aştığı için **uyarı yolunda ayıklama kaldırıldı**; tablo ve sayım
  ayıklamaya devam ediyor. Bu yüzden kayıtlı sayılar değişmedi. Konsoldaki sıçrama sayısı tekrar oranı kadar şişik olabilir (tek ölçüm: 3.459 ↔ 3.454, %0,14);
  uyarı kararı değişmez.

## 8.5 Pencere + watermark (K-13)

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


*Tablo 8.8 — Geç oranı 0,3*

| W | Uyarı yolu kayıp | Tablo yolu kayıp | Durum belleği (uyarı / tablo) |
|---|---|---|---|
| 30 s | %29,31 | %14,08 | 11 / 25 MB |
| 1 dk | %19,63 | %4,80 | 20 / 38 MB |
| 90 s | %9,72 | %0,034 | 32 / 60 MB |
| 2 dk | **%0,265** (4.646 ölçüm) | %0 | 51 / 73 MB |
| **2,5 dk** | **%0** | **%0** | **60 / 74 MB** |
| 3 dk | %0 | %0 | 71 / 125 MB |

**Kart oranı 0,15 (`kanit/b6/k13-sonuc-k13b.txt`).** 1.757.369 ölçümün %14,97'si geç; gecikme 30,0 … 120,0 s (medyan 75 s).


*Tablo 8.9 — Kart oranı 0,15*

| W | Uyarı yolu kayıp | Tablo yolu kayıp | Durum belleği (uyarı / tablo) |
|---|---|---|---|
| 90 s | %4,64 (81.539 ölçüm) | %0,001 (18) | 37 / 70 MB |
| 2 dk | **%0,003** (57 ölçüm) | %0 | 57 / 78 MB |
| **2,5 dk** | **%0** | **%0** | **65 / 81 MB** |

**İki oranın karşılaştırması (kaçırılan ölçüm):**


*Tablo 8.10 — İki oranın karşılaştırması*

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

## 8.6 Teslim garantisi ve yeniden başlatma (K-14)

Spark + Kafka **en az bir kez** verir. Bir yığın işlendikten sonra, checkpoint'e "bitti" yazılmadan önce çökülürse o yığın yeniden gelir.
Çift sayımı yazmanın kendisi önlemelidir.

**Deney (`is/olcum/b7_k14_deneyi.sh`).**

- Sabit bir kayıt (927.438 mesaj) her koşuda yeniden oynatıldı.
- A1 her koşuda üç kez `kill -9` ile öldürüldü:
  - rastgele bir anda;
  - tablo yazması sürerken;
  - yazma bittikten sonra, checkpoint işlenmeden önce (en kötü an).
- Tablo, hiç kesilmeyen koşuyla satır satır karşılaştırıldı (`kanit/b7/k14-sonuc-k14a.txt`).


*Tablo 8.11 — Teslim garantisi ve yeniden başlatma*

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


*Tablo 8.12 — Teslim garantisi ve yeniden başlatma: Garanti*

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
(§11.3, K-17).

# 9. Servis Deposu ve Pano (Z6, Z9)

## 9.1 Servis Deposu Tasarımı ve Gecikme Ölçümü (Z6)
Son kullanıcı sorgularının doğrudan S3 üzerindeki ham/Parquet dosyalarını taramasını önlemek amacıyla ön-hesaplanmış özetler **MongoDB 7.0** (`bsm461` veritabanı) üzerine aktarılmış ve bileşik indeksler tanımlanmıştır (`servis/z6_mongo_yukle_olcum.py`; yükleme + indeksleme 1,83 sn, `kanit/c_z6_servis_gecikme.txt`):

- `sensor_ozet` (200 belge): `sensor_id (unique)`, `(bolge, anomali_sayisi DESC)`
- `bolge_saat_ozet` (168 belge = 7 bölge × 24 saat): `(bolge, saat)` (unique)
- `akis_a1_anomali` ve `akis_a2_susan`: `(esik_asildi, pencere_bit DESC)`

`N = 1.000` karışık okuma sorgusu altında ölçülen gecikme değerleri:

- **p50 (ortanca):** 0,28 ms · **p95:** 0,41 ms · **p99:** **0,47 ms** · **En yüksek:** 1,84 ms
- Senaryo kartındaki **`≤ 2.000 ms`** hedefi 4.255× güvenlik payıyla karşılanmıştır (hesap: 2.000 / 0,47).

## 9.2 Erişim deseni, veri modeli ve seçim gerekçesi (Z6)
**Hangi sorgu, ne sıklıkla?** Panonun sorduğu sorular `servis/pano_api.py`'deki uç noktalardır (koddan):


*Tablo 9.1 — Hangi sorgu, ne sıklıkla?*

| Uç nokta | Sorgu | İndeks | Sıklık |
| :--- | :--- | :--- | :--- |
| `/api/ozet?bolge=…` | bir bölgenin sensörleri, anomali sayısına göre sıralı, ilk 10 | `(bolge, anomali_sayisi DESC)` | pano açıkken 10 sn'de bir |
| `/api/sensor/<id>` | tek sensörün özeti | `sensor_id` (unique) | kullanıcı tıkladıkça |
| `/api/anomaliler`, `/api/susan` | eşiği aşan son pencereler | `(esik_asildi, pencere_bit DESC)` | 10 sn'de bir |

Erişim deseni **anahtarla nokta okuma + küçük bir filtreli sıralama**dır; tarama ya da tam metin araması yoktur. Gecikme sınırı p99 ≤ 2.000 ms.

**Veri modeli: gömme.** `sensor_ozet` belgesi sensörün `bolge`, `model`, `kurulum_yili` bilgisini kendi içinde taşır; boyut tablosuyla birleştirme yükleme sırasında bir kez yapılır, pano sorgusu birleştirme yapmaz. Referans (ayrı `sensorler` koleksiyonu) seçilseydi her pano isteği iki okuma olurdu. Bedeli: bir sensörün modeli değişirse özet yeniden yüklenmeli; yükleme zaten koleksiyonu baştan yazıyor (1,83 sn).

**Alternatifler:**

- *Panoyu doğrudan S3'teki Parquet'ten DuckDB ile beslemek:* temiz katmanın tam taraması 0,22 sn sürdü (`kanit/c_z10_temizleme_ozeti.txt`), yani bugün sınırın altında. Ama her 10 sn'de bir tam tarama demek; süre veriyle büyür (30 günde 14 günün ~2 katı, hesap) ve her istek S3'teki bütün dosyaları yeniden okur. Özet koleksiyonundaki nokta okuma veri büyüdükçe değişmez. Canlı akış tablolarını (`akis_iot_a1/_a2`) bu yolla okuyoruz, çünkü onlar küçüktür (aşağıda).
- *Redis:* anahtarla okumada uygun ama "bölgeye göre filtrele + anomaliye göre sırala" için ikincil indeks yok; sıralı kümeleri elle kurmak gerekir. (yorum; ölçülmedi)
- *PostgreSQL:* bu desen için o da yeterdi; MongoDB'yi belge modeli (gömme) ve kitte hazır olduğu için seçtik. (yorum; ölçülmedi)

**Shard / bölüm anahtarı riski.** Kitte tek `mongod` var, parçalama yok. Sensör sayısı büyüyüp parçalamak gerekirse:

- `bolge` anahtarı **kötü** olur: yalnız 7 değer var (az kardinalite), en çok 7 parçaya bölünebilir ve kalabalık bölge sıcak nokta olur.
- `sensor_id` (hashed) **dengelidir**, ama "bir bölgenin sensörleri" sorgusu bütün parçalara gider (scatter-gather).
- Öneri: `{bolge: 1, sensor_id: 1}` bileşik anahtar; bölge sorgusu hedefli kalır, bir bölge içinde sensörlere bölünür. (öneri; ölçülmedi)

## 9.3 Canlı İzleme Panosu ve Akış Entegrasyonu (Z9)

- **Ne gösteriyor?** Toplam sensör/ölçüm/uç değer kartları, servis p99'u, bölgeye göre en riskli 10 sensör, A1'in eşiği aşan pencereleri ve A2'nin susan sensörleri (Şekil 9.1).
- **Verisini nereden alıyor?** Toplu özetler MongoDB'den; akış sonuçları B'nin Delta tabloları `s3://tablolar/akis_iot_a1` ve `akis_iot_a2`'den DuckDB **`delta_scan`** ile (`ORDER BY pencere_bit DESC LIMIT 500`) okunup Mongo'ya aktarılır.
- **Ne sıklıkla güncelleniyor?** Tarayıcı her **10 sn**'de API'yi yeniden çağırır (`setInterval(yukle, 10000)`); akış tabloları ise **30 sn**'de bir yazılır (bölüm 8). Bu yüzden pano uyarıyı en çok ~30–50 sn geriden gösterir; uyarının kendisi konsolda 5 sn içinde çıkar.
- **Neden Kibana değil?** Kibana yalnız Elasticsearch'teki veriyi gösterir; sonuçlarımızı ayrıca ES'e yazmak gerekirdi. Python + DuckDB, Delta tablolarını kopyalamadan okuyor.

![Şekil 9.1 — Canlı izleme panosu](../kanit/c_pano.png)

*Şekil 9.1 — `servis/pano_api.py` (`http://localhost:8000`): MongoDB toplu özetleri ve canlı A1/A2 Delta akış rozetleri (`kanit/c_pano.png`).*

# 10. Veri Kalitesi ve Bulgular: KVKK Notu, Kirli Veri, Grafikler (Z10)

## 10.1 Veri Sözleşmesi ve Kirli Veri Temizliği (Z10)
K-15 kanonik ham verisi (2026-11-10..2026-11-23, 3.000.000 satır) üzerinde Spark 3.5 ile uygulanan temizleme ve boyut zenginleştirme (`sensorler.csv`) sonuçları (`kanit/c_z10_temizleme_ozeti.txt`):


*Tablo 10.1 — Veri Sözleşmesi ve Kirli Veri Temizliği*

| Aşama | Kayıt Sayısı | Oran | Açıklama |
| :--- | :---: | :---: | :--- |
| Ham giriş (`s3://ham/iot`) | 3.000.000 | %100,000 | 14 günlük JSONL ham telemetri |
| Silinen tam tekrar (duplicate) | -6.050 | %0,202 | Tüm sütunlar üzerinden birebir tekrar |
| Karantinaya alınan kayıt | -6.038 | %0,201 | Null `sensor_id`/ölçüm veya fiziksel sınır dışı (`s3://islenmis/iot/karantina`) |
| **Temiz + zenginleştirilmiş** | **2.987.912** | **%99,597** | `s3://islenmis/iot/temiz` (Parquet) |
| └─ Sabit eşikli uç değer işaretli | 9.235 | %0,309 | Sıcaklık `> 50 °C` veya titreşim `> 2,5` (`TX-200` arızalı grup) |

- **Katman karşılaştırması:** Ham JSONL (3.000.000 satır, 410,66 MiB) ve temiz/zenginleştirilmiş Parquet (2.987.912 satır, 77,14 MiB) arasında **%81,2 boyut azalması** gözlendi. DuckDB `COUNT(*)` süreleri sırasıyla 1,05 sn ve 0,22 sn (4,8×). Sorgu ve katman farkları bu orana dahildir. Eşit satırlı kodek deneyi Z2'de verilmiştir. Yeniden ölçüm betiği `analiz/z10_depolama_olcum.py`.
- **Ne yaptık?** Birebir tekrarları **attık** (aynı olayın ikinci kopyası bilgi taşımaz). Eksik alanlı ve fiziksel sınır dışı kayıtları **silmedik, ayırdık**: `s3://islenmis/iot/karantina` altında duruyorlar, kural değişirse geri alınabilirler. Hiçbir değeri tahminle **düzeltmedik**; uç değerleri de atmadık, `anomali_bayragi` ile işaretledik (arıza bilgisi taşıyorlar).

## 10.2 KVKK notu (Z10)
**Soru:** Veri sözlüğümüzde (Ek, Tablo Ek.1) kişiyi tanımlayabilecek bir alan var mı?

- **Doğrudan kimlik yok.** Ham olayda `olay_zamani`, `sensor_id`, `bolge`, `sicaklik`, `nem`, `titresim`; boyut tablosunda `model`, `kurulum_yili` var. Ad, T.C. kimlik no, telefon, IP adresi ya da cihaz MAC adresi tutulmuyor (veri sözlüğü, `kanit/c_tani_olcek_kirli.txt`).
- **Dolaylı risk `sensor_id` + `olay_zamani`'da.** Sensörler işletmenin cihazlarıdır; bir sensör bir kişiye (ör. tek kişinin çalıştığı makine, bir evdeki cihaz) bağlanabilirse, o sensörün susması ya da ölçüm deseni kişinin orada olup olmadığını gösterebilir. KVKK md. 3'e göre "kimliği belirlenebilir" kişiye ait her bilgi kişisel veridir; bu durumda bu ikili kişisel veri sayılır. (yorum)
- **Konum kaba tutuluyor.** `bolge` 7 coğrafi bölge düzeyinde; adres ya da koordinat yok.

**Ne yapıyoruz / ne yaparız:**

*Tablo 10.2 — Ne yapıyoruz / ne yaparız*

| Alan | Kitte (bugün) | Üretimde |
| :--- | :--- | :--- |
| `sensor_id` | Takma ad gibi (`sensor-097`); sensör ↔ kişi/adres eşlemesi sistemde **hiç tutulmuyor** | Bir kişiye bağlanan sensörler için anahtarlı özet (HMAC) ile takma ad; eşleme tablosu ayrı ve erişimi kısıtlı tutulur (öneri; uygulanmadı) |
| `olay_zamani` | Milisaniye hassasiyetinde saklanıyor (A1/A2 bunu gerektiriyor) | Ham veri kartın 30 gününden sonra silinir; panoda ve toplu özetlerde saatlik düzeye indirilir (T1 zaten saatlik) |
| `bolge` | 7 bölge | Daha ince konum eklenmez |
| Erişim | Kafka, S3 ve MongoDB'de güvenlik kapalı (Tablo 3.2) | TLS + kimlik doğrulama; kişisel veri sayılan tablolar için rol tabanlı erişim (öneri; uygulanmadı) |

**Sonuç:** Bu veri kümesinde maskelenecek doğrudan kişisel alan yok; tek risk sensörün bir kişiye bağlanması. Bu yüzden eşlemeyi hiç saklamamayı seçtik; bağlanması gerekirse takma ad + saklama süresi + erişim kısıtı uygularız.

## 10.3 İki toplu sorunun grafikleri (T1, T2)
Grafikler A'nın Delta tablolarından (`iot_t1`, `iot_t2`) `is/c_grafik_uret.py` ile çizildi; grafiklerdeki sayıların metin dökümü `kanit/c_t1_t2_grafik_veri.txt`.

![Şekil 10.1 — T1: bölge × saat ortalama sıcaklık, nem, titreşim](../kanit/c_t1_grafik.png)

*Şekil 10.1 — Bulgu: Yedi bölgenin hepsinde sıcaklık gün içinde aynı biçimde yaklaşık 8 °C salınıyor (en düşük 00 UTC, en yüksek 12–13 UTC); bölgeler arasındaki fark (Akdeniz 25,5–33,5 °C, Doğu Anadolu 7,0–15,0 °C) gün içi farktan büyük. Nem ve titreşim gün içinde değişmiyor.*

![Şekil 10.2 — T2: model × kurulum yılı anomali ve veri kaybı oranı](../kanit/c_t2_grafik.png)

*Şekil 10.2 — Bulgu: Anomali oranı yalnız TX-200'de yüksek (model geneli %1,125; 2022 kurulumlu %1,69, 2020 kurulumlu %1,62), diğer bütün model–yıl gruplarında %0,26–0,33. Veri kaybı ise modele bağlı değil, tek tek gruplarda yoğunlaşıyor: SN-10 2025 %27,3 (tek sensör), SN-12 2023 %17,7, TX-100 2020 %14,9.*

**Not — iki anomali tanımı:** Toplu temizleme katmanında (`Z10`) donanım arızasını yakalamak için sabit fiziksel eşikler (`sıcaklık > 50 °C` veya `titreşim > 2,5`, panoda *"Uç Değer"*), akış katmanında (`A1`) ise mevsimsel/bölgesel sapmaları yakalamak için `bölge × saat` medyan ± `5 × dss` (`iot_esik`) kullanılmıştır. Şekil 10.2 akıştaki tanımı (K-09a) kullanır; Tablo 10.1'deki 9.235 uç değer sabit eşiklidir.

# 11. Bu Sistem Nerede Kırılır? (Z11)

## 11.1 Kırılma tablosu


Yönergenin Z11 tablosu: kırılma noktası · tetikleyen ne · belirtisi (neye bakınca görürsünüz) · ne yaparsınız. Son sütun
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
| 10 | Servis deposu (tek MongoDB) | Pano açıkken `docker compose stop mongo` | sayfa (`GET /`) 0,018 s'de HTTP 200 dönüyor, ama `/api/ozet` ve `/api/anomaliler` istemcinin 25 s beklemesinde yanıt vermedi (PyMongo'nun sunucu seçim zaman aşımı varsayılan 30 s, belgeden; pano veri alamıyor). `start mongo` sonrası 4,2 s içinde 200 sensör yeniden okundu, API kendiliğinden toparlandı | 3 üyeli MongoDB replica set + API katmanında `serverSelectionTimeoutMS=2000` ve son başarılı yanıt önbelleği | ✓ C · `kanit/c_z11_mongo_deney.txt` |

**Okuma notu:** 3–5 aynı tetikleyicinin (Kafka kesintisi) üç ayrı katmandaki sonucudur. Kesinti süresi büyüdükçe kırılma sırası
53,5 s (üretici) → 67,7 / 68,7 s (Spark sorguları) idi; düzeltmelerden sonra 90 s kesintide kayıp 0.

**"Hiçbir yerde kırılmaz" demiyoruz:** düzeltilmemiş iki kırılma var: 8 (A1 belleği, kartın ~2,8 katında) ve 9 (tek düğüm: kitte çözülemez).

## 11.2 SeaweedFS S3 Kesintisi ve Toparlanma Deneyi (Z11)
`s3a://islenmis/z11_deney/delta_kirilma` tablosu üzerinde (`v0`: 214.285 satır) `docker compose stop s3` ile nesne deposu durduruldu (`kanit/z11-kirilma-deney.txt`):

- Konteyner durdurulduğunda Docker iç DNS kaydı (`s3`) da kalktığından, fail-fast S3A ayarlarıyla yapılan Delta okuma (22,460 sn) ve yazma (14,868 sn) denemeleri bir zaman aşımı yerine doğrudan DNS ad çözümleme hatasıyla (`Py4JJavaError` / `java.net.UnknownHostException: s3`) sonlandı; yarım veya bozuk kayıt oluşmadı.
- `docker compose start s3` sonrası servis 11,06 sn'de `healthy` oldu. Kesinti öncesi `v0` yeniden okundu (214.285 satır, hazırlık etiketi korundu) ve yeni `v1` yazıldı (214.285 satır, 4,048 sn). Ortak Delta tabloları okunabildi ve beklenen satır sayılarını verdi (`iot_esik=504`, `iot_t1=2.352`, `iot_t2=39`). `DESCRIBE HISTORY` bu koşuda dört sürüm gösterdi. Temiz bir deney tablosunda beklenen sayı ikidir. Kalıcı volume ve Delta işlem günlüğüyle bu koşuda okuma ve yazma toparlandı. Tek SeaweedFS kapsayıcısı erişilebilirlik açısından tek hata noktasıdır (SPOF).

## 11.3 Sistem nerede kırılır? (Z11 — Rol B'nin üç deneyi)

### 11.3.1 Kafka kesintisi (K-17; `is/olcum/b8_kesinti_deneyi.sh`, `kanit/b8/kesinti-k17*.txt`)
Üretici 2.000/s yazarken ve A1, A2 çalışırken Kafka `docker compose stop` ile durduruldu, 20 s ya da 90 s sonra yeniden başlatıldı.
Konu `LogAppendTime` ile kuruldu, böylece Kafka'nın damgası gerçek varış anını verdi. Kayıp = üreticinin ürettiği − Kafka'daki ayrı ölçüm.


*Tablo 11.2 — Kafka kesintisi*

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

### 11.3.2 S3 yavaşlığı (K-18; `kanit/b8/s3a-tani.txt`)
B8'in ilk koşusunda A1'in 2 s'lik yığınları 12 s sürmeye başladı. Tanı şöyle:


*Tablo 11.3 — S3 yavaşlığı*

| A1 uyarı yığını medyan | ms |
|---|---|
| checkpoint yerel diskte (`/tmp`) | 801 |
| checkpoint S3'te, varsayılan ayar | 11.956 |
| checkpoint S3'te, deney artıkları silindikten sonra | 12.103 (değişmedi) |
| **checkpoint S3'te, `fs.s3a.directory.marker.retention=keep`** | **950** |

Spark'ın S3 bağlayıcısı her dosya yazışından sonra üst klasörlerin "dizin işareti" nesnelerini silmeye çalışıyor. 8 paralel yazmada bu silmeler
SeaweedFS'te birbirini bekletiyor: işlem başına 511 ms, ayarla 43 ms. Ayar `spark-defaults.conf`'ta ve herkesin Spark işini etkiliyor.

### 11.3.3 Tepe yük (K-19; `is/olcum/b8_tepe_deneyi.sh`, `kanit/b8/tepe-ozet.txt`)
Gerçek ayarlarla A1 ve A2 çalışırken 1, 2 ve 3 üretici (her biri `--hiz 2000`) ile ~20–28 dk koşuldu. Her koşuda 2 atak × 10 sensör enjekte edildi.
Hız, Kafka'daki mesaj sayısından ölçüldü. Tek Python üreticisi ölçümde 1.896/s verdi; bu yüzden tepe yük (4.000/s) tam tutturulamadı.


*Tablo 11.4 — Tepe yük*

| Hız (ölçülen) | A1: ≤ 5 s / en kötü | A1: 2 s'yi aşan uyarı yığını | A2 en kötü | Spark belleği |
|---|---|---|---|---|
| 1.896/s (kart) | 20/20 · 3,84 s | %0,8 | 4,1 s | 4,46 GiB |
| 3.697/s (kartın 1,85 katı) | **10/20 · 5,74 s** | **%41,2** | 4,4 s | 4,50 GiB |
| 3.695/s + **uyarı yolunda ayıklama yok** | **20/20 · 4,30 s** | %8,4 | 4,3 s | 4,38 GiB |
| 5.575/s (kartın 2,79 katı) + aynı ayar | 10/20 (2. atakta A1 yoktu) | 109 yığın (OOM'dan önce) | 4,3 s | 4,41 GiB |

- **İlk kırılma, işlem süresi.** Bellek değişmezken A1'in uyarı yığını medyanı 1,01 s'den 1,73 s'ye çıktı. Yığın 2 s'yi aşınca sonraki
  gecikiyor ve atak böyle bir ana denk gelince tespit 5,74 s oldu.

- **Çözüm (Eren'in kararı):** uyarı yolunda tekrar ayıklamayı kaldırmak. Tekrarlar uyarı kararını değiştirmiyor (§8.4); tablo ayıklamaya
  devam ediyor.

- **Bedeli:** Kafka'ya yazabilen biri aynı anormal mesajı tekrarlayarak sahte uyarıyı biraz daha kolay tetikleyebilir. Asıl koruma
  Kafka'ya yazma yetkisi; kitte güvenlik kapalı.

- **İkinci kırılma, A1 sürecinin belleği.** 5.575/s'de 14,7 dk sonra A1'in 1 GB'lık sürücü heap'i doldu (`OutOfMemoryError`) ve A1 tümden kapandı.
  Kitin belleği değil (5,64 / 6,62 GiB), A1'e ayrılan 1 GB sınır. Sorgu içi yeniden başlatma (K-17) JVM ölünce çalışmıyor.

- Önerilen çözümler (ölçülmedi): sürücü belleği 2 GB, ya da durumu heap dışına alan RocksDB durum deposu.
- A2 her hızda kartı tuttu (≤ 4,4 s). Bir yanlış alarm görüldü (3.697/s, koşunun 6. s'si); nedeni ölçülmedi.

# 12. Yapay Zekâ Kullanım Beyanı (Z12)

Ekip, ortam sorunlarının teşhisi, ölçüm/deney betiklerinin iskeleti, kod ve tutarlılık incelemesi ve rapor düzenlemesinde üretken yapay zekâ araçları (**Claude Code**, **Gemini** ve **OpenAI Codex**) kullandı. Her üyenin tarih–araç–adım dökümü `rapor/yz-gunlugu-A.md`, `yz-gunlugu-B.md`, `yz-gunlugu-C.md` dosyalarındadır.

- **Rol A (Ali Selman Erkan):** `Z2` biçim/kodek, `Z4` birleştirme, `Z5` Spark optimizasyonu ve `Z7/Z11` Delta dayanıklılık deneylerinin betik taslakları ile bölüm 5 ve 7'nin düzenlenmesinde YZ desteği kullandı; deneylerin hepsini yerel kümede çalıştırıp Spark UI görüntüleri ve `kanit/olcum/A.csv` ölçümleriyle doğruladı. Codex, yönerge incelemesi, tekrar çalıştırma, Z11 betiği ve teslim kapağı kontrolüne destek verdi.
- **Rol B (Eren Kartal):** Kafka konu/üretici ayarları (K-04…K-07), A1/A2 akış işleri (K-08…K-14), Z11 kesinti ve tepe yük deneyleri (K-17…K-19), ekran kaydı otomasyonu ve final raporun son düzeltmeleri ile sunum dosyasında Claude Code kullandı. Eşik ve ayar seçimlerini ölçüm sonuçlarına göre kendisi yaptı; YZ çıktılarında bulunan hesap ve etiket hatalarını kanıt dosyalarından düzeltti.
- **Rol C (Ali Halit Örnek):** `docker-compose.yml` S3 sağlık denetimi düzeltmesi, `Z1` ölçek hesabı, `Z10` temizleme/karantina hattı, `Z3` sıcak nokta ölçümü, `Z6` MongoDB servis deposu, `pano_api.py` canlı Delta arayüzü ve rapor birleştirmesinde Gemini kullandı; sayısal çıktıları `kanit/c_*.txt` dosyalarıyla doğruladı.

Kod, kararlar ve bulgular ekip üyelerince çalıştırılarak doğrulandı; sorumluluk ekibindir. Raporda ölçülmemiş her ifade "(hesap)", "(belgeden)", "(yorum)" ya da "(öneri; ölçülmedi)" diye etiketlidir.

# 13. Katkı Beyanı

Kaynak: GitHub PR'ları ve commit geçmişi (`git log`), ekip karar defterleri (`notlar/A/`, `notlar/B/`, `notlar/C/`), YZ günlükleri (`rapor/yz-gunlugu-*.md`).


*Tablo 13.1 — Katkı Beyanı*

| Üye | Rol | Yaptığı işler | PR'lar |
|---|---|---|---|
| Eren Kartal · B231210065 | B — akış hattı | Kafka konu tasarımı (3 bölüm, `sensor_id`; Z3), üretici ayarları (`acks=all`, idempotent); A1 normal dışı sensör ve A2 susan sensör akış işleri; Delta çıktısı (MERGE) ve tekrar ayıklama; watermark deneyi (K-13); teslim garantisi deneyi (3 × kill -9, K-14); Z11 kırılma deneyleri (Kafka kesintisi, S3A, tepe yük); ortak veri sürümü (`--son-gun`, K-15); README (sıfırdan çalıştırma bölümü ve denemesi) ve docker-compose; canlı gösterim ve ekran kaydı; rapor bölüm 6/8 (akış), Z0 ve Z11 taslakları; final raporun son düzeltmeleri (8 Ara: KVKK notu, Z1/Z3/Z4/Z5/Z6 eksik başlıkları, T1/T2 grafiklerinin A'nın tablolarından yeniden çizimi, 13 başlıklı PDF derlemesi) ve sunum dosyası | #2, #5, #7, #8, #9, #11, #13, #14, #16, #18, #19, #21 |
| Ali Selman Erkan · B231210103 | A — toplu işleme ve depolama | Kurulum kanıtları; Z2 biçim/kodek ölçümleri (JSONL ↔ Parquet Snappy/Zstd/Gzip); Z4 küçük dosya birleştirme ve bölüm budama; Z5 Spark optimizasyonu, explain ve Spark UI; eşik tablosu `iot_esik` ve T1/T2 Delta tabloları; Z7 Delta zaman yolculuğu ve `SIGKILL` deneyi; Z11 S3 kesintisi deneyi; rapor bölüm 5/7 | #1, #6, #12, #17 |
| Ali Halit Örnek · B231210385 | C — veri kalitesi, servis, pano, rapor | Faz 0 (kit, `ortam.png`, `senaryo.txt`); Z1 ölçek hesabı; Z10 kirli veri temizleme ve karantina; Z3 sıcak nokta ölçümü; Z6 MongoDB servis deposu ve gecikme ölçümü; canlı pano (`pano_api.py`, `delta_scan`); Z11 MongoDB kesinti deneyi; T1/T2 grafikleri; KVKK ve veri sözlüğü eki; rapor iskeleti ve final birleştirme (bölüm 1–10) | #3, #4, #10, #15 |

Üç üye yukarıdaki dağılımı onaylar: Eren Kartal ☑ · Ali Selman Erkan ☑ · Ali Halit Örnek ☑

# Ekler (sayfa sınırı dışı)

## Ek.1 Ortam ve ölçüm kanıtları
- **Üye C Kanıtları:** `kanit/c_tani_olcek_kirli.txt`, `kanit/c_z10_temizleme_ozeti.txt`, `kanit/c_z3_sicak_nokta.txt`, `kanit/c_z6_servis_gecikme.txt`, `kanit/c_pano.png`, `kanit/c_t1_t2_grafik_veri.txt`, `kanit/c_z11_mongo_deney.txt`
- **Rol A Kanıtları:** `kanit/z2-k15-olcum.txt`, `kanit/z4-compaction-olcum.txt`, `kanit/z5-spark-opt-olcum.txt`, `kanit/z7-delta-deney.txt`, `kanit/z11-kirilma-deney.txt`, `kanit/olcum/A.csv`
- **Rol B Kanıtları:** `kanit/b1/` (Kafka keşfi), `kanit/b2/` (bölüm sayısı, acks), `kanit/b3/`, `kanit/b4/`, `kanit/b5/`, `kanit/b6/`, `kanit/b7/`, `kanit/b8/` (Z11 kırılma: Kafka kesintisi, S3A, tepe yük), `kanit/olcum/B.csv`; karar defteri `notlar/B/B-karar-defteri.md`


![Şekil Ek.1 — Ortam doğrulama](../kanit/ortam.png)

*Şekil Ek.1 — Yerel Docker ortamı ve bileşen doğrulama çıktısı (`kanit/ortam.png`).*


## Ek.2 Veri sözlüğü (`s3://ham/iot` ve `sensorler.csv`)
*Tablo Ek.1 — Veri sözlüğü. Boş sayıları ham veridedir (3.000.000 kayıt, tekrar ayıklamadan önce; `kanit/c_tani_olcek_kirli.txt`). Bu kusurlu kayıtların hepsi Z10'da karantinaya ayrıldı: tekrar ayıklamadan sonra karantina toplamı 6.038 (`kanit/c_z10_temizleme_ozeti.txt`).*

| Tablo / Kaynak | Alan Adı | Veri Türü | Birim | Örnek Değer | Bilinen Kusur / Temizleme Kuralı (`Z10`) |
| :--- | :--- | :--- | :--- | :--- | :--- |
| Ham Telemetri (`jsonl`) | `olay_zamani` | `VARCHAR` (ISO-8601) | UTC zaman (ms) | `2026-11-11T00:32:36.447Z` | Boş yok (0); geç gelebilir (%15, ≤ 2 dk; kart). Zamana çevrilemeyen kayıt karantinaya |
| Ham Telemetri (`jsonl`) | `sensor_id` | `VARCHAR` | Kimlik | `sensor-097` | 1.215 boş → karantina; 200 farklı değer |
| Ham Telemetri (`jsonl`) | `bolge` | `VARCHAR` | 7 coğrafi bölge | `Güneydoğu` | 1.225 boş → karantina |
| Ham Telemetri (`jsonl`) | `sicaklik` | `DOUBLE` | `°C` | 25.28 | 1.184 boş → karantina; `[-50, 100]` dışı → karantina |
| Ham Telemetri (`jsonl`) | `nem` | `DOUBLE` | `%` (bağıl nem) | 44.6 | 1.231 boş → karantina; `[0, 100]` dışı → karantina |
| Ham Telemetri (`jsonl`) | `titresim` | `DOUBLE` | kitte belirtilmemiş (birimsiz) | 0.139 | 1.199 boş → karantina; `< 0` → karantina |
| Ham Telemetri (`jsonl`) | `tarih` | `DATE` | gün | 2026-11-11 | Alanda değil, klasör adından (`tarih=…/`); bölüm anahtarı |
| Boyut (`sensorler.csv`) | `sensor_id` | `VARCHAR` | Kimlik | `sensor-097` | birleştirme anahtarı (`BroadcastHashJoin`) |
| Boyut (`sensorler.csv`) | `bolge` | `VARCHAR` | 7 coğrafi bölge | `Güneydoğu` | ham olayda `bolge` boşsa buradan doldurulabilirdi; Z10 bu kayıtları ayırmayı seçti (yorum) |
| Boyut (`sensorler.csv`) | `model` | `VARCHAR` | donanım kodu (5 model) | `TX-200` | birleştirmeyle eklenir |
| Boyut (`sensorler.csv`) | `kurulum_yili` | `BIGINT` | yıl (2018–2025) | 2022 | birleştirmeyle eklenir |

**Üreticinin dört kusuru ve verimizdeki örneği:** çarpık anahtar (en dolu sensör ÷ ortanca = 1,03; bölüm 6) · geç olay (%15, ≤ 2 dk; bölüm 8) · tekrar eden olay (6.050 birebir tekrar; bölüm 10) · kirli veri (boş alanlar, yukarıdaki tablo).

## Ek.3 Kaynakça
1. Apache Kafka 4.0 Documentation — KRaft, konu bölümleri, üretici `acks` ve idempotence. https://kafka.apache.org/documentation/
2. Apache Spark 3.5.3 Documentation — Structured Streaming Programming Guide (watermark, durum deposu) ve SQL Performance Tuning. https://spark.apache.org/docs/3.5.3/
3. Delta Lake 3.2.1 Documentation — ACID işlemler, `MERGE INTO`, zaman yolculuğu ve `RESTORE`. https://docs.delta.io/3.2.1/
4. MongoDB 7.0 Manual — bileşik indeksler, okuma/yazma onayı (write concern), replica set, parçalama anahtarı. https://www.mongodb.com/docs/v7.0/
5. SeaweedFS Wiki — S3 uyumlu nesne deposu ve çoğaltma ayarı. https://github.com/seaweedfs/seaweedfs/wiki
6. DuckDB 1.1 Documentation — `httpfs` ve `delta` (`delta_scan`) eklentileri. https://duckdb.org/docs/
7. 6698 Sayılı Kişisel Verilerin Korunması Kanunu, Resmî Gazete 29677, 7 Nisan 2016 (md. 3: kişisel veri tanımı).
8. BSM 461 Büyük Veriye Giriş, Dönem Projesi Ödev Yönergesi ve başlangıç kiti (Şablon 3 `iot`), 2026–2027 Güz.
