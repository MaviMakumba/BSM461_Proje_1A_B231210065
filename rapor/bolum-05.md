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

**Projection ve predicate pushdown çalışıyor mu?** Z5 sorgusunun `explain()` çıktısında Parquet taraması (`kanit/z5-explain-planlari.txt`, düğüm 1):
`PushedFilters: [IsNotNull(bolge), IsNotNull(sicaklik), IsNotNull(nem)]` ve
`ReadSchema: struct<olay_zamani, sensor_id, bolge, sicaklik, nem>`. Filtre dosya okuyucusuna itildi; sorgunun kullanmadığı `titresim` sütunu
hiç okunmuyor (projection). `tarih` bölüm sütunu klasör adından gelir; tek gün sorgusunda okunan klasör sayısı 14'ten 1'e iner (aşağıdaki bölümleme ölçümü).

## 5.2 Bölümleme ve Küçük Dosya Compaction (Z4)
`tarih` sütununa göre bölümlenmiş `Parquet + Zstd` verisinde `280` küçük dosya (`ort. 131,7 KiB`, toplam `36,00 MiB`) ile compaction sonrası `14` dosya (`ort. 2,35 MiB`, gün başına 1 dosya, toplam `32,85 MiB`) karşılaştırıldı (`kanit/z4-compaction-olcum.txt`):
- Dosya sayısı `280 → 14` (`20,0x` azalma) ile metadata/footer yükünün azalmasına bağlı olarak toplam boyutta ek `%8,75` küçülme elde edildi.
- 14 günlük tam taramada küçük dosyalı ilk tekrar soğuk başladığı için (`2,037 sn`; sonraki tekrarlar `1,007 sn` ve `0,996 sn`) compaction hızlanması **ortalamadan `3,21x`** (`1,346 → 0,419 sn`), soğuk ilk tekrar etkisinden arındırılmış **medyandan `2,47x`** (`1,007 → 0,408 sn`) olarak ölçüldü.
- `2026-11-15` tek gün sorgusu ortalamada `0,323 → 0,230 sn` (`1,41x`), medyanda `0,317 → 0,214 sn` (`1,48x`) hızlandı; kompakt katmanda `14 gün → 1 gün` partition pruning `1,83x` (ort.) / `1,91x` (med.) ek hızlanma verdi.
- 280 küçük dosyanın paralel yazımında (`26,08 sn`) 16 yazıcı `1 GiB` varsayılan heap sınırında row-group küçültme uyarısı üretirken, `14` dosyalık compaction `3,74 sn`'de uyarı üretmeden tamamlandı.

**Dizin düzeni.** Ham veri `s3://ham/iot/tarih=YYYY-MM-DD/*.jsonl`, temiz katman `s3://islenmis/iot/temiz/tarih=…/`, tablolar `s3://tablolar/<tablo>/`. Bölüm anahtarı `tarih`, çünkü toplu sorular gün ve saat üzerinden soruluyor ve tek gün sorgusu budamayla 1,83× hızlandı (ölçüldü). `sensor_id` ile bölmek 200 × 14 = 2.800 klasör ve gün başına 200 küçük dosya demekti; küçük dosya sorununu büyütürdü (hesap).

**HDFS yerine nesne deposunun bedeli.**
- *Listeleme:* S3'te gerçek klasör yoktur; bir "klasörü" okumak, önekle bütün anahtarları sayfa sayfa listelemektir. Dosya sayısı arttıkça sorgu başlamadan önceki listeleme ve dosya açma yükü artar; 280 küçük dosyanın 14 dosyaya göre 2,47× yavaş taranmasının bir kısmı budur (yorum; listeleme ayrıca ölçülmedi).
- *Atomik yeniden adlandırma yok:* HDFS'te bir iş çıktısını geçici klasöre yazıp tek bir `rename` ile yayınlar. S3'te `rename` kopyala + sil demektir, atomik değildir. Bunun sonucunu ölçtük: düz Parquet'e `overwrite` sırasında süreç öldürülünce eski veri silinmiş, yeni verinin yalnız 149.997 satırı kalmıştı ve okuma **hata vermeden** eksik sonuç döndürdü (Z7, bu bölümün sonunda). Bu yüzden paylaşılan tabloları Delta ile yazıyoruz: işlem günlüğüne commit girmeyen dosya okunmaz.

## 5.3 Spark Yürütme Planı ve Optimizasyonu (Z5)
`s3a://islenmis/z4_deney/kompakt` (`3.000.000` satır) ile `s3a://tablolar/iot_t1` (`2.352` satır) birleştirilip `bolge` ve `sensor_id` bazında sapma hesabı yapılan sorguda (`207 grup / 2.990.321 eşleşen ölçüm`) `local[8]` ve `4g` heap ile üç yapılandırma ölçüldü (`kanit/z5-spark-opt-olcum.txt`, `kanit/z5-explain-planlari.txt`; Spark UI görüntüleri aynı koşudan alınmıştır):

| Yapılandırma | Join / Plan Özeti | Tekrar 1 (sn) | Tekrar 2 (sn) | Tekrar 3 (sn) | Ortalama (sn) | Medyan (sn) | Baz'a Hız (Ort. / Med.) |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| `baz_sortmerge_200` | `SortMergeJoin=1`, `Exchange=4` | 11,333 | 7,134 | 8,834 | 9,101 | 8,834 | 1,00x / 1,00x |
| `varsayilan_spark` | `BroadcastHashJoin=1`, `Exchange=2` | 4,428 | 4,275 | 3,560 | 4,088 | 4,275 | 2,23x / 2,07x |
| `optimize_rol_a` | `BroadcastHashJoin=1`, `Exchange=2`, `shuffle=16` | 3,514 | 3,408 | 3,176 | 3,366 | 3,408 | 2,70x / 2,59x |

Varsayılan `1 GiB` heap + 16 iş parçacığı ortamında `dropDuplicates` shuffle aşaması `OutOfMemoryError` ile kesildiği için bellek/paralellik `4g` ve `local[8]` olarak yapılandırıldı. Hızlanmanın ana bölümü (`SortMergeJoin → BroadcastHashJoin`, `Exchange: 4 → 2`) AQE açıkken Spark 3.5 tarafından otomatik seçilmekte olup, `optimize_rol_a` tarafındaki açık `broadcast` ve `shuffle.partitions=16` ayarı plan kararlılığını garanti ederken Spark varsayılanının üzerine ek `1,21x` ortalama (`1,25x` medyan) kazanç sağlamıştır. Spark UI görüntülerinde (`kanit/z5-spark-ui-baz-karsilastirma.png`, `kanit/z5-spark-ui-optimize.png`) `baz_sortmerge_200` aşamasındaki 608 görevlik yük ile düşük bölümlü görev dağılımı doğrudan görülmektedir.

**İşin map / shuffle / reduce yapısı** (`kanit/z5-explain-planlari.txt`; `baz_sortmerge_200` planındaki düğüm numaraları):
1. *Map:* Parquet taraması + `IsNotNull` filtresi + `saat` sütununun hesaplanması (düğüm 1–4). Her görev kendi dosya parçasında çalışır, veri taşınmaz.
2. *Shuffle 1 — tekrar ayıklama (Exchange 7):* `dropDuplicates`, aynı satırın bütün kopyalarının aynı göreve gelmesini ister; satırlar `hashpartitioning(olay_zamani, sensor_id, sicaklik, nem)` ile dağıtılır. **Kaçınılmaz:** tekrarlar farklı dosyalarda olabilir.
3. *Shuffle 2 ve 3 — birleştirme (Exchange 11 ve 16):* `SortMergeJoin`, iki tarafın da `(tarih, saat, bolge)` anahtarına göre bölünüp sıralanmasını ister; büyük taraf (2.990.321 ölçüm) ve küçük taraf (`iot_t1`, 2.352 satır) ayrı ayrı karıştırılır. **Kaçınılabilir:** küçük taraf her göreve kopyalanırsa (`BroadcastExchange`) büyük tarafın taşınması gerekmez.
4. *Reduce — toplama (Exchange 21):* `(bolge, sensor_id)` için sapma ortalaması; önce her görevde kısmi toplam (`HashAggregate` 20), sonra anahtara göre shuffle ve son toplam (22). **Kaçınılmaz:** aynı sensörün ölçümleri birçok görevdedir.

**Performans kararı:** `optimize_rol_a` planında 11 ve 16 numaralı shuffle'lar yok; yerine tek `BroadcastExchange` var (`Exchange=4 → 2`) ve kalan iki shuffle 200 yerine 16 bölümle yapılıyor. Önce 9,101 s, sonra 3,366 s (ort., 3 tekrar; 2,70×). Neden: 2.352 satırlık tabloyu her göreve kopyalamak, 3 milyon satırı ağdan taşımaktan ucuz; 3 milyon satırlık iş için 200 bölüm çok küçük görev üretir (Spark UI'da 608 görev, Şekil 7.1).

![Şekil 7.1 — Spark UI, Jobs sayfası: baz_sortmerge_200 (iş 11: 5 aşama, 608 görev, 8 s) ile varsayilan_spark işleri (7–9 görev)](../kanit/z5-spark-ui-baz-karsilastirma.png)

*Şekil 7.1 — Spark UI (Jobs): `baz_sortmerge_200` tekrar 3, 5 aşama / 608 görev / 8 s sürerken Spark varsayılanı (AQE + otomatik broadcast) aynı sorguyu 7 ve 9 görevlik işlerle 3 s ve 1 s'de bitiriyor (`kanit/z5-spark-ui-baz-karsilastirma.png`; `z5-spark-ui-optimize.png` aynı koşu).*

## 5.4 Toplu hattın tamamı: ham → temiz → zenginleştirme → tablolar
1. **Temizleme** (`is/z10_temizle.py`, 36,97 s): `s3a://ham/iot/*/*.jsonl` ham kayıtlarından tam tekrarlar (`dropDuplicates`) ve eksik/fiziksel sınır dışı kayıtlar ayrılır (bölüm 10).
2. **Zenginleştirme:** temiz 2.987.912 kayıt `sensorler.csv` boyut tablosuyla `BroadcastHashJoin` ile birleştirilir ve `tarih` bölümlü Parquet olarak `s3a://islenmis/iot/temiz` katmanına yazılır.
3. **Toplulaştırma ve tablolar** (`is/iot_esik.py`, `is/iot_t1_t2.py`, 23,83 s): `iot_esik` (504 satır = 7 bölge × 24 saat × 3 ölçü), `iot_t1` (2.352 satır = 14 gün × 24 saat × 7 bölge) ve `iot_t2` (39 satır = model × kurulum yılı) Delta Lake tabloları (`kanit/z5-iot-t1-t2-dogrulama.txt`, `kanit/z5-iot-esik-dogrulama.txt`).
