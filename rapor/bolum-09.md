# Bölüm 9 — Bilinçli Sadeleştirmeler, Kısıtlar ve Gelecek Çalışmalar (Ortak)

1. **Tek Düğümlü Altyapı (SPOF):** Yerel geliştirme ortamında Kafka (`RF=1`), SeaweedFS S3 ve MongoDB tek konteyner olarak çalıştırılmıştır; üretim ortamında `RF=3`, `min.insync.replicas=2` ve dağıtık nesne depolama gerekir.
2. **İki Farklı Anomali Tanımı:** Toplu temizleme katmanında (`Z10`) donanım arızasını yakalamak için sabit fiziksel eşikler (`sıcaklık > 50 °C` veya `titreşim > 2,5`, panoda *"Uç Değer"*), akış katmanında (`A1`) ise mevsimsel/bölgesel sapmaları yakalamak için `bölge × saat` medyan ± `5 × dss` (`iot_esik`) kullanılmıştır.
3. **Pano Senkronizasyon Gecikmesi:** Delta tablolarına 30 sn'de bir toplu yazım yapıldığı için pano en çok `~30–50 sn` gecikmeyle güncellenir; kritik uyarılar hızlı yolda `2 sn` içinde konsola basılır.
