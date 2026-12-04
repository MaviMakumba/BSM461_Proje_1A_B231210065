# Bölüm 2 — Uçtan Uca Mimari ve Teknoloji Seçimleri (Üye C)

## 2.1 Lambda / Delta Birleşik Veri Akışı
Sistem; yüksek hacimli ham olayların kayıpsız karşılanması, hem akış (streaming) hem toplu (batch) işlerin aynı ACID tablo katmanına yazması ve düşük gecikmeli sorgulanması için 5 katmanlı kurgulanmıştır:

1. **Olay Günlüğü (`Apache Kafka 4.0`, KRaft):** Sensör telemetrisini `sensorler` konusunda (`3` bölüm, `sensor_id` anahtarıyla) toplar.
2. **Nesne Deposu (`SeaweedFS S3`):** `ham` (JSONL), `islenmis` (temiz Parquet + karantina) ve `tablolar` (Delta Lake) kovalarını barındırır.
3. **Toplu ve Akış İşleme (`Apache Spark 3.5.3`):** Toplu temizleme/analiz (`Z2–Z5`, `Z10`) ile yapısal akış işlerini (`A1`, `A2`) yürütür.
4. **ACID Tablo Katmanı (`Delta Lake`):** Eşzamanlı `MERGE` güncellemeleri, şema koruması ve zaman yolculuğu (`Time Travel`) sağlar.
5. **Servis Deposu ve Pano (`MongoDB 7.0` + Python REST API):** Ön-hesaplanmış özetleri ve canlı Delta tablolarını (`delta_scan`) milisaniye altında sunar.
