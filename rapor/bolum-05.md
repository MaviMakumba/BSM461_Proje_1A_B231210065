# Bölüm 5 — Veri İşleme, Depolama ve Spark Optimizasyon Bulguları (Rol A)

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

## 5.3 Spark Yürütme Planı ve Optimizasyonu (Z5)
`s3a://islenmis/z4_deney/kompakt` (`3.000.000` satır) ile `s3a://tablolar/iot_t1` (`2.352` satır) birleştirilip `bolge` ve `sensor_id` bazında sapma hesabı yapılan sorguda (`207 grup / 2.990.321 eşleşen ölçüm`) `local[8]` ve `4g` heap ile üç yapılandırma ölçüldü (`kanit/z5-spark-opt-olcum.txt`, `kanit/z5-explain-planlari.txt`; Spark UI görüntüleri aynı koşudan alınmıştır):

| Yapılandırma | Join / Plan Özeti | Tekrar 1 (sn) | Tekrar 2 (sn) | Tekrar 3 (sn) | Ortalama (sn) | Medyan (sn) | Baz'a Hız (Ort. / Med.) |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| `baz_sortmerge_200` | `SortMergeJoin=1`, `Exchange=4` | 11,333 | 7,134 | 8,834 | 9,101 | 8,834 | 1,00x / 1,00x |
| `varsayilan_spark` | `BroadcastHashJoin=1`, `Exchange=2` | 4,428 | 4,275 | 3,560 | 4,088 | 4,275 | 2,23x / 2,07x |
| `optimize_rol_a` | `BroadcastHashJoin=1`, `Exchange=2`, `shuffle=16` | 3,514 | 3,408 | 3,176 | 3,366 | 3,408 | 2,70x / 2,59x |

Varsayılan `1 GiB` heap + 16 iş parçacığı ortamında `dropDuplicates` shuffle aşaması `OutOfMemoryError` ile kesildiği için bellek/paralellik `4g` ve `local[8]` olarak yapılandırıldı. Hızlanmanın ana bölümü (`SortMergeJoin → BroadcastHashJoin`, `Exchange: 4 → 2`) AQE açıkken Spark 3.5 tarafından otomatik seçilmekte olup, `optimize_rol_a` tarafındaki açık `broadcast` ve `shuffle.partitions=16` ayarı plan kararlılığını garanti ederken Spark varsayılanının üzerine ek `1,21x` ortalama (`1,25x` medyan) kazanç sağlamıştır. Spark UI görüntülerinde (`kanit/z5-spark-ui-baz-karsilastirma.png`, `kanit/z5-spark-ui-optimize.png`) `baz_sortmerge_200` aşamasındaki 608 görevlik yük ile düşük bölümlü görev dağılımı doğrudan görülmektedir.
