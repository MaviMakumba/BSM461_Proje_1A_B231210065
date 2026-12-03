# A — Karar Defteri (K-15 Veri, Z2, Z4, Z5, Z7 ve Z11 · Rol A)

> Amaç: Teknik seçimlerin bağlamını, alternatiflerini, ölçümle doğrulanmış gerekçesini, kabul edilen bedellerini ve olası jüri/hoca sorularının yanıtlarını kayıt altına almak.
> Durum etiketleri: `ÖLÇÜLDÜ` (deney ve kanıt dosyasıyla doğrulandı) · `KARAR` (uygulandı)

## A-01 — K-15 Kanonik Veri Üretimi (`--son-gun 2026-11-23`)
- **Durum:** `ÖLÇÜLDÜ`
- **Bağlam:** Farklı günlerde çalıştırılan veri üretiminin farklı satır sayıları üretmesi ekip içi karşılaştırmalarda tutarsızlık yaratıyordu.
- **Seçim:** Tüm toplu ve ortak tablo üretimlerinde `--son-gun 2026-11-23` parametresi sabitlendi (`3.000.000` ham olay, `6.050` tekrar).
- **Gerekçe:** Sabit tarih parametresi ile üretici çıktısı deterministik hale geldi; ortak Delta tabloları (`iot_esik`: 504, `iot_t1`: 2.352, `iot_t2`: 39) ve B/C ölçümleri aynı temel veri üzerinde hizalandı.
- **Bedeli:** Yeni gün simülasyonu gerektiğinde tarih parametresi açıkça güncellenmelidir.

## A-02 — Z2 Biçim ve Sıkıştırma Seçimi (`Parquet + Zstd`)
- **Durum:** `ÖLÇÜLDÜ` (`kanit/z2-k15-olcum.txt`, `kanit/olcum/A.csv`)
- **Bağlam:** 3.000.000 satırlık (14 dosya, `410,66 MiB`) ham `jsonl` verisinin analitik sorgu ve S3 depolama maliyetini azaltmak.
- **Seçenekler ve Ölçüm (3'er okuma tekrarı, `sicaklik > 20.0` + `groupBy sensor_id`):**
  - `jsonl` (ham): `410,66 MiB` (`1,00x`), okuma ort. `1,608 sn` (medyan `1,631 sn`).
  - `parquet_snappy`: `44,20 MiB` (`%89,24` tasarruf), yazma `8,40 sn` *(ilk yazım ısınması dahil)*, okuma ort. `0,637 sn` (medyan `0,543 sn`; hızlanma ort. `2,52x` / medyan `3,00x`).
  - `parquet_zstd`: `33,13 MiB` (`%91,93` tasarruf), yazma `4,55 sn`, okuma ort. `0,457 sn` (medyan `0,447 sn`; hızlanma ort. `3,52x` / medyan `3,65x`).
  - `parquet_gzip`: `32,31 MiB` (`%92,13` tasarruf), yazma `5,40 sn`, okuma ort. `0,436 sn` (medyan `0,428 sn`; hızlanma ort. `3,69x` / medyan `3,81x`).
- **Seçim:** `Parquet + Zstd` (`parquet_zstd`).
- **Gerekçe:** Yerel SeaweedFS S3A katmanında HTTP I/O maliyeti CPU açma maliyetine baskın çıktığı için daha küçük boyuta sıkıştıran `zstd` ve `gzip`, `snappy`'den okumada da hızlı çalıştı. `gzip` depolamada `0,82 MiB` daha küçük (`%92,13` vs `%91,93`) ve okumada `0,021 sn` daha hızlı olsa da, **`zstd` yazmada `gzip`'ten `%15,7` daha hızlıdır (`4,55 sn` vs `5,40 sn`)**; periyodik compaction ve toplu yazma iş yüklerinde CPU/yazma bütçesini koruyup neredeyse aynı sıkıştırma oranını verdiği için `zstd` seçildi.
- **Bedeli:** `gzip`'e göre `0,82 MiB` ek disk alanı ve `0,021 sn` ortalama (`0,019 sn` medyan) okuma farkı kabul edildi.

## A-03 — Z4 Bölümleme ve Küçük Dosya Compaction (`tarih` Bölümü, 280 → 14 Dosya)
- **Durum:** `ÖLÇÜLDÜ` (`kanit/z4-compaction-olcum.txt`, `kanit/olcum/A.csv`)
- **Bağlam:** Çok sayıda küçük Parquet dosyasının S3 listeleme, metadata ve okuma maliyetine etkisini ölçmek ve gidermek.
- **Seçim:** `tarih` sütununa göre bölümlenmiş `Parquet + Zstd` katmanında `repartition("tarih").sortWithinPartitions("tarih")` ile compaction uygulanarak dosya sayısı `280` (`ort. 131,7 KiB`) seviyesinden `14` (`ort. 2,35 MiB`, gün başına 1 dosya) seviyesine düşürüldü.
- **Gerekçe:** Dosya sayısı `20,0x` azaldı ve metadata/footer tekrarının kalkmasıyla toplam boyutta ek `%8,75` (`36,00 MiB → 32,85 MiB`) küçülme elde edildi. 14 günlük tam taramada soğuk ilk tekrar (`2,037 sn`) sonrası ısınmış tekrarlar `~1,00 sn` düzeyindedir; compaction ile süre ortalamada `1,346 sn → 0,419 sn` (**`3,21x`**), soğuk başlangıç etkisinden arındırılmış medyanda `1,007 sn → 0,408 sn` (**`2,47x`**) iyileşti. `2026-11-15` tek gün sorgusu ortalamada `0,323 sn → 0,230 sn` (`1,41x`), medyanda `0,317 sn → 0,214 sn` (`1,48x`) oldu; kompakt katmanda `14 gün → 1 gün` partition pruning `1,83x` (ort.) / `1,91x` (med.) ek hızlanma verdi.
- **Bedeli:** Compaction işlemi ek `3,74 sn` yeniden yazma maliyeti doğurur; ayrıca 280 küçük dosyanın ilk yazımında (`26,08 sn`) 16 paralel yazıcı `1 GiB` varsayılan heap sınırında row-group küçültme uyarısı üretti.

## A-04 — Z5 Spark Yürütme Optimizasyonu (`local[8]`, `4g` Heap, `shuffle=16`, Broadcast)
- **Durum:** `ÖLÇÜLDÜ` (`kanit/z5-spark-opt-olcum.txt`, `kanit/z5-explain-planlari.txt`, `kanit/z5-spark-ui-optimize.png`, `kanit/z5-spark-ui-baz-karsilastirma.png`)
- **Bağlam:** 3.000.000 satırlık kompakt verinin `iot_t1` (2.352 satır) ile birleştirilip `groupBy("bolge", "sensor_id")` sapma hesabı yapılan sorguda bellek, join ve shuffle darboğazlarını ölçmek ve gidermek.
- **Seçim ve Son Koşu Ölçümü (Spark UI görselleriyle birebir aynı koşu, 3'er tekrar, `207 grup / 2.990.321 eşleşen ölçüm`):**
  - `baz_sortmerge_200` (`shuffle=200`, `AQE=false`, `broadcast` kapalı): `SortMergeJoin=1`, `Exchange=4`, tekrarlar `11,333 / 7,134 / 8,834 sn`, ort. **`9,101 sn`**, medyan **`8,834 sn`**.
  - `varsayilan_spark` (`shuffle=200`, `AQE=true`, `autoBroadcast=10MB`): `BroadcastHashJoin=1`, `SortMergeJoin=0`, `Exchange=2`, tekrarlar `4,428 / 4,275 / 3,560 sn`, ort. **`4,088 sn`**, medyan **`4,275 sn`** (baz'a göre ort. `2,23x` / medyan `2,07x`).
  - `optimize_rol_a` (`shuffle=16`, `AQE=true`, açık `F.broadcast(t1)`): `BroadcastHashJoin=1`, `Exchange=2`, tekrarlar `3,514 / 3,408 / 3,176 sn`, ort. **`3,366 sn`**, medyan **`3,408 sn`** (baz'a göre ort. **`2,70x`** / medyan **`2,59x`**; Spark varsayılanına göre ort. **`1,21x`** / medyan **`1,25x`**).
- **Hoca sorarsa ("Kazancın çoğu AQE'nin Broadcast seçiminden geliyor; senin ayarın ne kattı?"):**
  1. **Kararlılık (OOM çözümü):** Spark'ın kutudan çıkan varsayılan `1 GiB` heap + 16 iş parçacığı ayarında 3M satırlık `dropDuplicates` shuffle aşaması `java.lang.OutOfMemoryError` ile düştü; `local[8]` + `4g` heap ayarı işi sıfır hata ve sıfır spill ile kararlı hale getirdi.
  2. **Plan garantisi:** Açık `F.broadcast(t1)` kullanımı, Delta istatistikleri eksik veya güncel olmadığında dahi Spark'ın küçük referans tabloyu `SortMergeJoin`'e düşürmesini engeller.
  3. **Görev zamanlama azaltımı:** Spark 3.5 AQE açıkken bile `shuffle.partitions=200` ile ilk shuffle haritasını 200 bölmeye göre planlayıp sonradan birleştirir; `shuffle=16` ayarı tek makinede başlangıç görev yükünü ve Spark UI'daki görev sayısını daraltarak varsayılanın üzerine ek **`1,21x`** ortalama (**`1,25x`** medyan) kazanç sağladı.
- **Bedeli:** `shuffle=16` ve açık `broadcast` tek makine / küçük sağ tablo (`iot_t1`) için uygundur; çok düğümlü küme veya büyük boyutlu sağ tabloda yeniden ölçeklenmelidir.

## A-05 — Z7 Delta Lake Time Travel ve Kesilen Yazma (`SIGKILL`) Dayanıklılığı
- **Durum:** `ÖLÇÜLDÜ` (`kanit/z7-delta-deney.txt`, `kanit/olcum/A.csv`)
- **Bağlam:** Hatalı silme sonrası sürüme dönüş ve yazma ortasında süreç kopması (`SIGKILL`) sırasındaki veri bütünlüğünü kanıtlamak.
- **Seçim:** İşlenmiş ve ortak analitik tablolar için ham Parquet yerine `_delta_log` işlem günlüğüne sahip Delta Lake kullanılması.
- **Gerekçe:** `2026-11-15` verisinde (`214.285` satır, `Akdeniz: 31.220`) hatalı `DELETE` (`v1`, `183.065` satır, `Akdeniz: 0`) sonrası `versionAsOf=0` (`1,56 sn`) ve `RESTORE TABLE ... TO VERSION AS OF 0` (`v2`, `6,22 sn`) ile tüm satırlar eksiksiz geri alındı. `3.000.000` satırlık `overwrite` sırasında `SIGKILL` uygulandığında `Parquet` (`v2` committer) `_SUCCESS=False` ve yarım dosya bırakarak `149.997` satıra indi (`2.850.003` satır sessiz kayıp); `Delta Lake` ise S3'te 3 yetim `.parquet` dosyası oluşsa da `_delta_log` onayı olmadığı için `3.000.000` satırlık `v0_saglam` durumunu korudu.
- **Bedeli:** `_delta_log` JSON dosyaları ek metadata saklar; yetim dosyaların temizliği için periyodik `VACUUM` gerekir.

## A-06 — Z11 SeaweedFS S3 Kesinti ve Toparlanma Kırılma Deneyi
- **Durum:** `ÖLÇÜLDÜ` (`kanit/z11-kirilma-deney.txt`, `kanit/olcum/A.csv`)
- **Bağlam:** Nesne deposu (`bsm461-s3`) kesintisinde Spark/Delta davranışını ve toparlanma bütünlüğünü doğrulamak.
- **Seçim:** Fail-fast S3A ayarları (`attempts.maximum=1`, `retry.limit=1`, `2 sn` zaman aşımı) ile `docker compose stop s3` kesintisi ve `start s3` sonrası bütünlük testi uygulandı.
- **Gerekçe:** `docker compose stop s3` ile konteyner durdurulduğunda Docker iç DNS kaydı (`s3`) da kalktığı için ölçülen hata "S3 bağlantıyı reddetti" değil, **ad çözümleme hatasıdır (`java.net.UnknownHostException: s3`)**; Delta okuma (`22,460 sn`) ve yazma (`14,868 sn`) sessiz bozulmaya yol açmadan fail-fast durdu. `docker compose start s3` sonrası servis `11,06 sn`'de `healthy` oldu; `v0` (`214.285` satır) korundu, `v1` (`214.285` satır, `4,048 sn`) yazıldı ve ortak tablolar (`iot_esik=504`, `iot_t1=2.352`, `iot_t2=39`) kayıpsız doğrulandı.
- **Sürüm geçmişi notu:** `DESCRIBE HISTORY` çıktısında 4 sürüm görünmesi, ilk yarıda kalan denemeden kalan `delta_kirilma` tablosu üzerine `mode("overwrite")` yazılmasından kaynaklanır (temiz/sıfır tabloda 2 sürüm beklenir; bu aynı zamanda Delta `overwrite` işleminin geçmiş sürümleri sakladığını gösterir).
- **Bedeli:** Tek `bsm461-s3` konteyneri erişilebilirlik açısından tek hata noktasıdır (SPOF); kesinti süresince S3 bağımlı işler durur.