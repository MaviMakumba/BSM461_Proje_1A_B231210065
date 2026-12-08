# Bölüm 7 — Delta Lake Dayanıklılığı ve Kırılma Senaryosu (Rol A)

## 7.1 Delta Lake Time Travel ve Kesilen Yazma (`SIGKILL`) Deneyi (Z7)
`s3a://islenmis/z7_deney/delta_tt` üzerinde `2026-11-15` verisi (`v0`, `214.285` satır, `Akdeniz: 31.220`) yazıldıktan sonra hatalı `DELETE FROM ... WHERE bolge = 'Akdeniz'` (`v1`, `183.065` satır, `Akdeniz: 0`) çalıştırıldı. `versionAsOf=0` (`1,56 sn`) ile önceki sürüm doğrulandı ve `RESTORE TABLE ... TO VERSION AS OF 0` (`v2`, `6,22 sn`) ile `214.285` satır (`Akdeniz: 31.220`) eksiksiz geri yüklendi (`kanit/z7-delta-deney.txt`).

`3.000.000` satırlık `overwrite` işlemi sırasında sürece `SIGKILL` gönderildiğinde:
- **Parquet (`v2` committer):** `_SUCCESS=False` oluştu ve mevcut `v0` silinip yarım yazılan `149.997` satır kaldı (`2.850.003` satır kayıp; okuma hata vermeden eksik veri döndürdü).
- **Delta Lake:** S3'te 3 adet yetim `.parquet` dosyası kalmasına rağmen `_delta_log` içinde yeni sürüm onaylanmadığından tablo atomik olarak `v0_saglam` (`3.000.000` satır) durumunda kaldı.

## 7.2 SeaweedFS S3 Kesintisi ve Toparlanma Deneyi (Z11)
`s3a://islenmis/z11_deney/delta_kirilma` tablosu üzerinde (`v0`: `214.285` satır) `docker compose stop s3` ile nesne deposu durduruldu (`kanit/z11-kirilma-deney.txt`):
- Konteyner durdurulduğunda Docker iç DNS kaydı (`s3`) da kalktığından, fail-fast S3A ayarlarıyla yapılan Delta okuma (`22,460 sn`) ve yazma (`14,868 sn`) denemeleri bir zaman aşımı yerine doğrudan DNS ad çözümleme hatasıyla (`Py4JJavaError` / `java.net.UnknownHostException: s3`) sonlandı; yarım veya bozuk kayıt oluşmadı.
- `docker compose start s3` sonrası servis `11,06 sn`'de `healthy` oldu. Kesinti öncesi `v0` yeniden okundu (`214.285` satır, hazırlık etiketi korundu) ve yeni `v1` yazıldı (`214.285` satır, `4,048 sn`). Ortak Delta tabloları okunabildi ve beklenen satır sayılarını verdi (`iot_esik=504`, `iot_t1=2.352`, `iot_t2=39`). `DESCRIBE HISTORY` bu koşuda dört sürüm gösterdi. Temiz bir deney tablosunda beklenen sayı ikidir. Kalıcı volume ve Delta işlem günlüğüyle bu koşuda okuma ve yazma toparlandı. Tek SeaweedFS kapsayıcısı erişilebilirlik açısından tek hata noktasıdır (SPOF).
