# Rol A Rapor Taslağı — Bölüm 5 ve Bölüm 7 (BSM 461)

## Bölüm 5 — Veri İşleme, Depolama ve Spark Optimizasyon Bulguları (Rol A)

### 5.1 Biçim ve Sıkıştırma Karşılaştırması (Z2)
K-15 kanonik verisi (`s3a://ham/iot/tarih=*/*.jsonl`, `3.000.000` satır, `14` dosya) üzerinde ham `jsonl` ile eşit `14` dosyaya yazılan `parquet_snappy`, `parquet_zstd` ve `parquet_gzip` karşılaştırıldı (`kanit/z2-k15-olcum.txt`):

| Biçim | Dosya | Boyut (Bayt) | Boyut (MiB) | Tasarruf | Okuma Ort. (sn) | Okuma Medyan (sn) | Hızlanma |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `jsonl` | 14 | 430.604.846 | 410.66 | %0,00 | 1,608 | 1,631 | 1,00x |
| `parquet_snappy` | 14 | 46.346.012 | 44,20 | %89,24 | 0,637 | 0,543 | 2,52x |
| `parquet_zstd` | 14 | 34.743.336 | 33,13 | %91,93 | 0,457 | 0,447 | 3,52x |
| `parquet_gzip` | 14 | 33.884.530 | 32,31 | %92,13 | 0,436 | 0,428 | 3,69x |

Sütunlu Parquet yapısı ve koşula bağlı okuma/budama sayesinde en yavaş Parquet seçeneği (`parquet_snappy`) bile `jsonl`'ye göre `2,52x` hızlandı. Yerel SeaweedFS S3A katmanında HTTP nesne aktarım maliyeti CPU sıkıştırma/açma maliyetine baskın olduğu için `parquet_zstd` (`33,13 MiB`, yazma `4,55 sn`) ve `parquet_gzip` (`32,31 MiB`, yazma `5,40 sn`), `parquet_snappy` (`44,20 MiB`)'den daha hızlı okundu. Yazma hızı ve sıkıştırma dengesi nedeniyle `parquet_zstd` seçildi.

### 5.2 Bölümleme ve Küçük Dosya Compaction (Z4)
`tarih` sütununa göre bölümlenmiş `Parquet + Zstd` verisinde `280` küçük dosya (`ort. 131,7 KiB`, toplam `36,00 MiB`) ile compaction sonrası `14` dosya (`ort. 2,35 MiB`, gün başına 1 dosya, toplam `32,85 MiB`) karşılaştırıldı (`kanit/z4-compaction-olcum.txt`):
- Dosya sayısı `280 -> 14` (`20,0x` azalma) ile toplam boyutta metadata/footer azalmasına bağlı `%8,75` ek küçülme elde edildi.
- 14 günlük tam tarama ortalaması `1,346 sn -> 0,419 sn` (`3,21x` hızlanma), `2026-11-15` tek gün sorgusu `0,323 sn -> 0,230 sn` (`1,41x` hızlanma) oldu. Kompakt katmanda `14 gün -> 1 gün` partition pruning `1,83x` ek hızlanma sağladı.
- 280 küçük dosyanın paralel yazımında (`26,08 sn`) 16 yazıcı `1 GiB` varsayılan heap sınırında row-group küçültme uyarısı üretirken, `14` dosyalık compaction `3,74 sn`'de uyarı üretmeden tamamlandı.

### 5.3 Spark Yürütme Planı ve Optimizasyonu (Z5)
`s3a://islenmis/z4_deney/kompakt` (`3.000.000` satır) ile `s3a://tablolar/iot_t1` (`2.352` satır) birleştirilip `bolge` ve `sensor_id` bazında sapma hesabı yapılan sorguda (`207 grup / 2.990.321 eşleşen ölçüm`) `local[8]` ve `4g` heap ile üç yapılandırma ölçüldü (`kanit/z5-spark-opt-olcum.txt`, `kanit/z5-explain-planlari.txt`):

| Yapılandırma | Join / Plan Özeti | Tekrar 1 (sn) | Tekrar 2 (sn) | Tekrar 3 (sn) | Ortalama (sn) | Medyan (sn) |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: |
| `baz_sortmerge_200` | `SortMergeJoin=1`, `Exchange=4` | 11,368 | 8,089 | 7,612 | 9,023 | 8,089 |
| `varsayilan_spark` | `BroadcastHashJoin=1`, `Exchange=2` | 4,467 | 3,732 | 3,618 | 3,939 | 3,732 |
| `optimize_rol_a` | `BroadcastHashJoin=1`, `Exchange=2`, `shuffle=16` | 4,575 | 3,173 | 3,294 | 3,681 | 3,294 |

Küçük `iot_t1` tablosunun broadcast edilmesi `Exchange` sayısını `4 -> 2`'ye düşürerek `2,29x` hızlanma sağladı; `shuffle.partitions=16` ayarı ise ortalamada `3,681 sn` (`baz`'a göre `2,45x`, varsayılana göre `1,07x`) ve medyanda `3,294 sn` (`varsayılana` göre `1,13x`) elde etti. Spark UI görüntülerinde (`kanit/z5-spark-ui-baz-karsilastirma.png`, `kanit/z5-spark-ui-optimize.png`) `200` shuffle bölümüyle oluşan yüksek görev sayısı (`608` görev) ile düşük bölümlü çalıştırmalar arasındaki görev dağılımı farkı görülmektedir.

---

## Bölüm 7 — Delta Lake Dayanıklılığı ve Kırılma Senaryosu (Rol A)

### 7.1 Delta Lake Time Travel ve Kesilen Yazma (`SIGKILL`) Deneyi (Z7)
`s3a://islenmis/z7_deney/delta_tt` üzerinde `2026-11-15` verisi (`v0`, `214.285` satır, `Akdeniz: 31.220`) yazıldıktan sonra hatalı `DELETE FROM ... WHERE bolge = 'Akdeniz'` (`v1`, `183.065` satır, `Akdeniz: 0`) çalıştırıldı. `versionAsOf=0` (`1,56 sn`) ile önceki sürüm okundu ve `RESTORE TABLE ... TO VERSION AS OF 0` (`v2`, `6,22 sn`) ile `214.285` satır (`Akdeniz: 31.220`) eksiksiz geri yüklendi (`kanit/z7-delta-deney.txt`).

`3.000.000` satırlık `overwrite` işlemi sırasında sürece `SIGKILL` gönderildiğinde:
- **Parquet (`v2` committer):** `_SUCCESS=False` oluştu ve mevcut `v0` üzerine yarım yazılan `149.997` satır kaldı (`2.850.003` satır kayıp; okuma hata vermeden eksik veri döndü).
- **Delta Lake:** S3'te 3 adet yetim `.parquet` dosyası kalmasına rağmen `_delta_log` içinde yeni sürüm onaylanmadığından tablo atomik olarak `v0_saglam` (`3.000.000` satır) durumunda kaldı.

### 7.2 SeaweedFS S3 Kesintisi ve Toparlanma Deneyi (Z11)
`s3a://islenmis/z11_deney/delta_kirilma` tablosu üzerinde (`v0`: `214.285` satır) `docker compose stop s3` ile nesne deposu durduruldu (`kanit/z11-kirilma-deney.txt`):
- Fail-fast S3A ayarlarıyla yapılan Delta okuma (`22,460 sn`) ve yazma (`14,868 sn`) denemeleri `Py4JJavaError` (`java.net.UnknownHostException: s3`) ile sonlandı; yarım veya bozuk kayıt oluşmadı.
- `docker compose start s3` sonrası servis `11,06 sn`'de `healthy` duruma döndü. Kesinti öncesi `v0` (`214.285` satır) eksiksiz okundu, yeni `v1` (`214.285` satır, `4,048 sn`) yazıldı ve ortak üretim tabloları (`iot_esik=504`, `iot_t1=2.352`, `iot_t2=39`) veri kaybı olmadan doğrulandı. Tek SeaweedFS konteyneri erişilebilirlik açısından tek hata noktası (SPOF) olmakla birlikte, kalıcı volume ve Delta `_delta_log` bütünlüğü kesinti sonrasında kayıpsız toparlanma sağladı.