# A — Sunum Notları (Rol A · BSM461)

## 1. Veri Hacmi ve Sıkıştırma (Z2)
- K-15 kanonik verisinde `3.000.000` olay (`14` dosya) ham `jsonl` iken `410.66 MiB` yer tutuyor.
- `Parquet + Zstd` boyutu `33.13 MiB`'ye (`%91.93` tasarruf, `12.39x` küçülme) düşürdü ve 3 tekrarlı analitik okuma ortalamasını `1.608 sn`'den `0.457 sn`'ye (`3.52x`) çekti.

## 2. Küçük Dosya Yükü ve Compaction (Z4)
- `tarih` bölümlü `280` küçük Zstd dosyası (`ort. 131.7 KiB`) compaction ile `14` dosyaya (`ort. 2.35 MiB`, gün başına 1 dosya) indirildi.
- 14 günlük tam tarama ortalaması `1.346 sn -> 0.419 sn` (`3.21x`), tek gün (`2026-11-15`) sorgusu `0.323 sn -> 0.230 sn` (`1.41x`) hızlandı ve toplam boyutta `%8.75` ek azalma sağlandı.

## 3. Spark Yürütme Planı ve Optimizasyonu (Z5)
- `baz_sortmerge_200` (`9.023 sn` ort., `SortMergeJoin=1`, `Exchange=4`) yerine `local[8]` + `4g` heap, `shuffle=16` ve açık `broadcast(iot_t1)` ile `optimize_rol_a` (`3.681 sn` ort., `BroadcastHashJoin=1`, `Exchange=2`) `2.45x` hızlanma sağladı.

## 4. Delta Lake Dayanıklılığı ve S3 Kırılma Senaryosu (Z7 & Z11)
- Hatalı `DELETE` sonrası `versionAsOf=0` ve `RESTORE` ile `214.285` satır (`Akdeniz: 31.220`) eksiksiz geri döndü.
- `3.000.000` satırlık overwrite sırasında `SIGKILL` verildiğinde Parquet `149.997` yarım satırda kalırken (`2.850.003` kayıp), Delta `_delta_log` sayesinde `3.000.000` sağlam satırı korudu.
- `docker compose stop s3` ile okuma (`22.460 sn`) ve yazma (`14.868 sn`) `UnknownHostException: s3` hatasıyla durdu; `start s3` sonrası `11.06 sn`'de `healthy` olup `214.285` satır ve ortak tablolar (`iot_esik=504`, `iot_t1=2.352`, `iot_t2=39`) kayıpsız doğrulandı.