# Bölüm 10 — Sonuç ve Ekler

## 10.1 Ek: Ortam ve Ölçüm Kanıtları
- **Üye C Kanıtları:** `kanit/c_tani_olcek_kirli.txt`, `kanit/c_z10_temizleme_ozeti.txt`, `kanit/c_z3_sicak_nokta.txt`, `kanit/c_z6_servis_gecikme.txt`, `kanit/c_pano.png`
- **Rol A Kanıtları:** `kanit/z2-k15-olcum.txt`, `kanit/z4-compaction-olcum.txt`, `kanit/z5-spark-opt-olcum.txt`, `kanit/z7-delta-deney.txt`, `kanit/z11-kirilma-deney.txt`, `kanit/olcum/A.csv`
- **Rol B Kanıtları:** `kanit/b1/` (Kafka keşfi), `kanit/b2/` (bölüm sayısı, acks), `kanit/b3/`, `kanit/b4/`, `kanit/b5/`, `kanit/b6/`, `kanit/b7/`, `kanit/b8/` (Z11 kırılma: Kafka kesintisi, S3A, tepe yük), `kanit/olcum/B.csv`; karar defteri `notlar/B/B-karar-defteri.md`

## 10.2 Ek: Yapay Zekâ Kullanım Günlükleri
- `rapor/yz-gunlugu-A.md` · `rapor/yz-gunlugu-B.md` · `rapor/yz-gunlugu-C.md`

## 10.3 Veri Sözlüğü Eki (`s3://ham/iot` ve `sensorler.csv`)
| Tablo / Kaynak | Alan Adı | Veri Türü | Birim | Örnek Değer | Bilinen Kusur / Temizleme Kuralı (`Z10`) |
| :--- | :--- | :--- | :--- | :--- | :--- |
| Ham Telemetri (`jsonl`) | `olay_zamani` | `VARCHAR` (ISO-8601) | UTC Zaman | `2026-11-11T00:32:36.447Z` | Geçersiz/boş zaman damgaları karantinaya alınır |
| Ham Telemetri (`jsonl`) | `sensor_id` | `VARCHAR` | Kimlik | `sensor-097` | `1.215` boş (`null`) kayıt karantinaya alındı |
| Ham Telemetri (`jsonl`) | `bolge` | `VARCHAR` | Coğrafi Bölge | `Güneydoğu` | `1.225` boş (`null`) kayıt karantinaya alındı |
| Ham Telemetri (`jsonl`) | `sicaklik` | `DOUBLE` | `°C` | `25.28` | `1.184` boş veya `[-50, 100]` dışı değer karantinaya alınır |
| Ham Telemetri (`jsonl`) | `nem` | `DOUBLE` | `%` | `44.6` | `1.231` boş veya `[0, 100]` dışı değer karantinaya alınır |
| Ham Telemetri (`jsonl`) | `titresim` | `DOUBLE` | `mm/s` (g) | `0.139` | `1.199` boş veya `< 0` değer karantinaya alınır |
| Ham Telemetri (`jsonl`) | `tarih` | `DATE` | Gün | `2026-11-11` | Bölümleme anahtarı (`partitionBy("tarih")`) |
| Boyut (`sensorler.csv`) | `model` | `VARCHAR` | Donanım Kodu | `TX-200` | `sensor_id` üzerinden Broadcast Join ile eklenir |
| Boyut (`sensorler.csv`) | `kurulum_yili` | `BIGINT` | Yıl | `2022` | `sensor_id` üzerinden Broadcast Join ile eklenir |
