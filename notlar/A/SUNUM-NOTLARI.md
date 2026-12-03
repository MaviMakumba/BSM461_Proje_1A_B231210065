# A — Sunum Notları (Rol A · BSM461)

## 1. Veri Hacmi ve Sıkıştırma (Z2)
- K-15 kanonik verisinde `3.000.000` olay (`14` dosya) ham `jsonl` iken `410,66 MiB` yer tutuyor.
- `Parquet + Zstd` boyutu `33,13 MiB`'ye (`%91,93` tasarruf, `12,39x` küçülme) düşürdü; okuma süresi ortalamada `1,608 → 0,457 sn` (**`3,52x`**), medyanda `1,631 → 0,447 sn` (**`3,65x`**) hızlandı.
- `gzip` okumada `0,021 sn` daha hızlı ve `0,82 MiB` daha küçük olsa da, `zstd` yazmada `%15,7` daha hızlı (`4,55 sn` vs `5,40 sn`) olduğu için seçildi.

## 2. Küçük Dosya Yükü ve Compaction (Z4)
- `tarih` bölümlü `280` küçük Zstd dosyası (`ort. 131,7 KiB`) compaction ile `14` dosyaya (`ort. 2,35 MiB`, gün başına 1 dosya) indirildi (`20x` dosya azaltımı, `%8,75` ek boyut kazanımı).
- 14 günlük tam taramada soğuk ilk tekrar (`2,037 sn`) dahil ortalamada `1,346 → 0,419 sn` (**`3,21x`**), soğuk etkiden arındırılmış medyanda `1,007 → 0,408 sn` (**`2,47x`**) hızlanma sağlandı.
- `2026-11-15` tek gün sorgusu medyanda `0,317 → 0,214 sn` (`1,48x`) oldu; kompakt katmanda partition pruning `1,83x` (ort.) / `1,91x` (med.) ek hızlanma verdi.

## 3. Spark Yürütme Planı ve Optimizasyonu (Z5 — Son Koşu & Spark UI)
- `baz_sortmerge_200` (ort. `9,101 sn`, med. `8,834 sn`, `SortMergeJoin=1`, `Exchange=4`) → `varsayilan_spark` (ort. `4,088 sn`, med. `4,275 sn`, `BroadcastHashJoin=1`, `Exchange=2`) → `optimize_rol_a` (ort. `3,366 sn`, med. `3,408 sn`, `shuffle=16` + açık `broadcast`).
- Toplam hızlanma baz'a göre ortalamada **`2,70x`** (medyanda **`2,59x`**).
- **Hoca "AQE zaten Broadcast seçiyor, senin ayarın ne kattı?" derse:** (1) Varsayılan `1 GiB` heap + 16 thread'de iş `OutOfMemoryError` ile düşüyordu, `local[8]` + `4g` heap ile kararlı hale geldi; (2) açık `broadcast(t1)` plan kararlılığını garanti eder; (3) `shuffle=16` başlangıç görev yükünü azaltarak Spark varsayılanının üzerine ek **`1,21x`** (ort.) / **`1,25x`** (med.) iyileşme getirdi.

## 4. Delta Lake Dayanıklılığı ve S3 Kırılma Senaryosu (Z7 & Z11)
- Hatalı `DELETE` sonrası `versionAsOf=0` (`1,56 sn`) ve `RESTORE` (`6,22 sn`) ile `214.285` satır (`Akdeniz: 31.220`) eksiksiz kurtarıldı.
- `3.000.000` satırlık `overwrite` sırasında `SIGKILL` verildiğinde Parquet `149.997` yarım satırda kalırken (`2.850.003` sessiz kayıp), Delta `_delta_log` sayesinde `3.000.000` sağlam satırı korudu.
- `docker compose stop s3` ile konteyner durduğunda Docker iç DNS adı (`s3`) kalktığı için Spark `UnknownHostException: s3` ile fail-fast durdu; `start s3` sonrası `11,06 sn`'de `healthy` olup `214.285` satır ve ortak tablolar (`iot_esik=504`, `iot_t1=2.352`, `iot_t2=39`) sıfır kayıpla doğrulandı.