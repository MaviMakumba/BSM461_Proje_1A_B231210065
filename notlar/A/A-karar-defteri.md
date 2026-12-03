# A — Karar Defteri (K-15 Veri, Z2, Z4, Z5, Z7 ve Z11 · Rol A)

> Amaç: Teknik seçimlerin arkasındaki bağlamı, değerlendirilen seçenekleri, ölçümle doğrulanmış gerekçeyi ve kabul edilen bedelleri kayıt altına almak.
> Durum etiketleri: `ÖLÇÜLDÜ` (deney ve kanıt dosyasıyla doğrulandı) · `KARAR` (uygulandı)

## A-01 — K-15 Kanonik Veri Üretimi (`--son-gun 2026-11-23`)
- **Durum:** `ÖLÇÜLDÜ`
- **Bağlam:** Farklı günlerde çalıştırılan veri üretim komutlarının farklı kayıt sayıları üretmesi ekip içi karşılaştırmalarda tutarsızlık yaratıyordu.
- **Seçim:** Tüm toplu ve ortak tablo üretimlerinde `--son-gun 2026-11-23` parametresi sabitlendi (`3.000.000` ham olay, `6.050` tekrar).
- **Gerekçe:** Sabit tarih parametresi ile üretici çıktısı tekrarlanabilir hale geldi; ortak Delta tabloları (`iot_esik`: 504, `iot_t1`: 2.352, `iot_t2`: 39) ve B/C ölçümleri aynı temel veri üzerinde hizalandı.
- **Bedeli:** Yeni gün simülasyonu gerektiğinde tarih parametresi açıkça değiştirilmelidir.

## A-02 — Z2 Biçim ve Sıkıştırma Seçimi (`Parquet + Zstd`)
- **Durum:** `ÖLÇÜLDÜ` (`kanit/z2-k15-olcum.txt`, `kanit/olcum/A.csv`)
- **Bağlam:** 3.000.000 satırlık (14 dosya, `410.66 MiB`) ham `jsonl` verisinin analitik sorgu ve S3 depolama maliyetini azaltmak.
- **Seçenekler ve Ölçüm (3'er okuma tekrarı, `sicaklik > 20.0` + `groupBy sensor_id`):**
  - `jsonl` (ham): `410.66 MiB` (`1.00x`), okuma ort. `1.608 sn` (medyan `1.631 sn`).
  - `parquet_snappy`: `44.20 MiB` (`%89.24` tasarruf), yazma `8.40 sn`, okuma ort. `0.637 sn` (medyan `0.543 sn`, `2.52x` hızlanma).
  - `parquet_zstd`: `33.13 MiB` (`%91.93` tasarruf), yazma `4.55 sn`, okuma ort. `0.457 sn` (medyan `0.447 sn`, `3.52x` hızlanma).
  - `parquet_gzip`: `32.31 MiB` (`%92.13` tasarruf), yazma `5.40 sn`, okuma ort. `0.436 sn` (medyan `0.428 sn`, `3.69x` hızlanma).
- **Seçim:** `Parquet + Zstd` (`parquet_zstd`).
- **Gerekçe:** Yerel SeaweedFS S3A HTTP I/O maliyetinin CPU açma maliyetine baskın gelmesi nedeniyle daha küçük boyuta inen codec'ler okumada da avantaj sağladı; `zstd`, `gzip`'e neredeyse eşit sıkıştırma (`%91.93` vs `%92.13`) sunarken daha düşük yazma süresi (`4.55 sn` vs `5.40 sn`) verdi.
- **Bedeli:** `gzip`'e göre `0.82 MiB` daha fazla disk ve `0.021 sn` daha yüksek ortalama okuma süresi kabul edildi.

## A-03 — Z4 Bölümleme ve Küçük Dosya Compaction (`tarih` Bölümü, 280 → 14 Dosya)
- **Durum:** `ÖLÇÜLDÜ` (`kanit/z4-compaction-olcum.txt`, `kanit/olcum/A.csv`)
- **Bağlam:** Çok sayıda küçük Parquet dosyasının S3 listeleme ve okuma maliyetine etkisini ölçmek ve gidermek.
- **Seçim:** `tarih` sütununa göre bölümlenmiş `Parquet + Zstd` katmanında `repartition("tarih").sortWithinPartitions("tarih")` ile compaction uygulanarak dosya sayısı `280` (`ort. 131.7 KiB`) seviyesinden `14` (`ort. 2.35 MiB`, gün başına 1 dosya) seviyesine düşürüldü.
- **Gerekçe:** Dosya sayısı `20.0x` azaldı; 14 günlük tam tarama ortalaması `1.346 sn`'den `0.419 sn`'ye (`3.21x` hızlanma) indi, `2026-11-15` tek gün sorgusu `0.323 sn`'den `0.230 sn`'ye (`1.41x`) düştü ve dosya başı metadata/footer yükü kalktığı için toplam boyutta ek `%8.75` (`36.00 MiB -> 32.85 MiB`) küçülme sağlandı. Kompakt katmanda `14 gün -> 1 gün` partition pruning `1.83x` ek hızlanma verdi.
- **Bedeli:** Compaction sırasında yeniden yazma (`3.74 sn`) maliyeti doğar; 280 küçük dosyanın ilk yazımında 16 paralel yazıcı `1 GiB` varsayılan heap sınırında row-group küçültme uyarısı üretti.

## A-04 — Z5 Spark Yürütme Optimizasyonu (`local[8]`, `4g` Heap, `shuffle=16`, Broadcast)
- **Durum:** `ÖLÇÜLDÜ` (`kanit/z5-spark-opt-olcum.txt`, `kanit/z5-explain-planlari.txt`, `kanit/z5-spark-ui-optimize.png`, `kanit/z5-spark-ui-baz-karsilastirma.png`)
- **Bağlam:** 3.000.000 satırlık kompakt verinin `iot_t1` (2.352 satır) ile birleştirilip `groupBy("bolge", "sensor_id")` sapma hesabı yapılan sorguda shuffle ve heap darboğazlarını gidermek.
- **Seçim ve Ölçüm (3'er tekrar, `207 grup / 2.990.321 eşleşen ölçüm` doğrulamalı):**
  - `baz_sortmerge_200` (`shuffle=200`, `AQE=false`, `broadcast` kapalı): `SortMergeJoin=1`, `Exchange=4`, ort. `9.023 sn` (medyan `8.089 sn`).
  - `varsayilan_spark` (`shuffle=200`, `AQE=true`, `autoBroadcast=10MB`): `BroadcastHashJoin=1`, `SortMergeJoin=0`, `Exchange=2`, ort. `3.939 sn` (medyan `3.732 sn`, `2.29x`).
  - `optimize_rol_a` (`shuffle=16`, `AQE=true`, açık `F.broadcast(t1)`): `BroadcastHashJoin=1`, `Exchange=2`, ort. `3.681 sn` (medyan `3.294 sn`, baz'a göre `2.45x`, varsayılana göre `1.07x` ort. / `1.13x` medyan).
- **Gerekçe:** Varsayılan `1 GiB` heap ve 16 iş parçacığında `dropDuplicates` shuffle aşamasında `OutOfMemoryError` görüldüğü için driver heap `4g` ve paralellik `local[8]` olarak ayarlandı. Küçük `iot_t1` tablosunun broadcast edilmesi `Exchange` sayısını `4 -> 2`'ye indirdi; `shuffle.partitions` değerinin `200 -> 16`'ya çekilmesi Spark UI'da görev patlamasını (`608` görev yerine küçük/dengeli görev setleri) önleyerek süreyi daha da iyileştirdi.
- **Bedeli:** Açık `broadcast` ve `shuffle=16` ayarı tek makine/küçük boyutlu sağ tablo (`iot_t1`) senaryosuna optimize edilmiştir; çok büyük sağ tablolar veya çok düğümlü kümeler için `shuffle.partitions` değeri küme çekirdek ve veri boyutuna göre yeniden ölçeklenmelidir.

## A-05 — Z7 Delta Lake Time Travel ve Kesilen Yazma (`SIGKILL`) Dayanıklılığı
- **Durum:** `ÖLÇÜLDÜ` (`kanit/z7-delta-deney.txt`, `kanit/olcum/A.csv`)
- **Bağlam:** Hatalı silme/güncelleme sonrası sürüme dönüş ve yazma ortasında süreç kopması (`SIGKILL`) sırasındaki veri bütünlüğünü ölçmek.
- **Seçim:** Üretilmiş/işlenmiş kritik tablolar için ham dosya tabanlı Parquet yerine `_delta_log` işlem günlüğüne sahip Delta Lake kullanılması.
- **Gerekçe:** `2026-11-15` verisinde (`214.285` satır, `Akdeniz: 31.220`) yapılan hatalı `DELETE` (`v1`, `183.065` satır, `Akdeniz: 0`) sonrası `versionAsOf=0` (`1.56 sn`) ve `RESTORE TABLE ... TO VERSION AS OF 0` (`v2`, `6.22 sn`) ile `214.285` satır (`Akdeniz: 31.220`) eksiksiz geri alındı. `3.000.000` satırlık overwrite sırasında `SIGKILL` uygulandığında `Parquet` (`v2` committer) `_SUCCESS=False` ve yarım dosya bırakarak `149.997` satıra indi (`2.850.003` satır kayıp); `Delta Lake` ise S3'te 3 yetim `.parquet` dosyası kalsa da `_delta_log` onayı olmadığı için `3.000.000` satırlık `v0_saglam` durumunu korudu.
- **Bedeli:** `_delta_log` JSON dosyaları ek metadata saklar ve `RESTORE` / `DELETE` işlemleri yeni sürüm dosyaları üretir.

## A-06 — Z11 SeaweedFS S3 Kesinti ve Toparlanma Kırılma Deneyi
- **Durum:** `ÖLÇÜLDÜ` (`kanit/z11-kirilma-deney.txt`, `kanit/olcum/A.csv`)
- **Bağlam:** Nesne deposu (`bsm461-s3`) kesintisinde Spark/Delta davranışını ve servis geri geldiğinde toparlanma süre/bütünlüğünü doğrulamak.
- **Seçim:** Kırılma senaryosunda S3A fail-fast parametreleri (`attempts.maximum=1`, `retry.limit=1`, `2 sn` zaman aşımı) ile hata yakalanıp `docker compose start s3` sonrası tam bütünlük testi yapıldı.
- **Gerekçe:** `docker compose stop s3` sonrasında Delta okuma (`22.460 sn`) ve yazma (`14.868 sn`) `Py4JJavaError` (`java.net.UnknownHostException: s3`) ile kontrollü hata verdi; veri bozulması yaşanmadı. S3 başlatıldıktan sonra `11.06 sn`'de `healthy` oldu; `v0` (`214.285` satır) bozulmadan okundu, `v1` (`214.285` satır, `4.048 sn`) yazıldı ve ortak tablolar (`iot_esik=504`, `iot_t1=2.352`, `iot_t2=39`) kayıpsız doğrulandı.
- **Bedeli:** Tek `bsm461-s3` konteyneri erişilebilirlik açısından tek hata noktasıdır (SPOF); kesinti süresince S3'e bağımlı okuma/yazma akışları durur.