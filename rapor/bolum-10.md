# Bölüm 10 — Sonuç ve Ekler

## 10.1 Ek: Ortam ve Ölçüm Kanıtları
- **Üye C Kanıtları:** `kanit/c_tani_olcek_kirli.txt`, `kanit/c_z10_temizleme_ozeti.txt`, `kanit/c_z3_sicak_nokta.txt`, `kanit/c_z6_servis_gecikme.txt`, `kanit/c_pano.png`
- **Rol A Kanıtları:** `kanit/z2-k15-olcum.txt`, `kanit/z4-compaction-olcum.txt`, `kanit/z5-spark-opt-olcum.txt`, `kanit/z7-delta-deney.txt`, `kanit/z11-kirilma-deney.txt`, `kanit/olcum/A.csv`
- **Rol B Kanıtları:** `kanit/b1/` (Kafka keşfi), `kanit/b2/` (bölüm sayısı, acks), `kanit/b3/`, `kanit/b4/`, `kanit/b5/`, `kanit/b6/`, `kanit/b7/`, `kanit/b8/` (Z11 kırılma: Kafka kesintisi, S3A, tepe yük), `kanit/olcum/B.csv`; karar defteri `notlar/B/B-karar-defteri.md`

## 10.2 Ek: Yapay Zekâ Kullanım Günlükleri
- `rapor/yz-gunlugu-A.md` · `rapor/yz-gunlugu-B.md` · `rapor/yz-gunlugu-C.md`

## 10.3 Veri Sözlüğü Eki (`s3://ham/iot` ve `sensorler.csv`)
*Tablo Ek.1 — Veri sözlüğü. Boş sayıları ham veridedir (3.000.000 kayıt, tekrar ayıklamadan önce; `kanit/c_tani_olcek_kirli.txt`). Bu kusurlu kayıtların hepsi Z10'da karantinaya ayrıldı: tekrar ayıklamadan sonra karantina toplamı 6.038 (`kanit/c_z10_temizleme_ozeti.txt`).*

| Tablo / Kaynak | Alan Adı | Veri Türü | Birim | Örnek Değer | Bilinen Kusur / Temizleme Kuralı (`Z10`) |
| :--- | :--- | :--- | :--- | :--- | :--- |
| Ham Telemetri (`jsonl`) | `olay_zamani` | `VARCHAR` (ISO-8601) | UTC zaman (ms) | `2026-11-11T00:32:36.447Z` | Boş yok (0); geç gelebilir (%15, ≤ 2 dk; kart). Zamana çevrilemeyen kayıt karantinaya |
| Ham Telemetri (`jsonl`) | `sensor_id` | `VARCHAR` | Kimlik | `sensor-097` | `1.215` boş → karantina; 200 farklı değer |
| Ham Telemetri (`jsonl`) | `bolge` | `VARCHAR` | 7 coğrafi bölge | `Güneydoğu` | `1.225` boş → karantina |
| Ham Telemetri (`jsonl`) | `sicaklik` | `DOUBLE` | `°C` | `25.28` | `1.184` boş → karantina; `[-50, 100]` dışı → karantina |
| Ham Telemetri (`jsonl`) | `nem` | `DOUBLE` | `%` (bağıl nem) | `44.6` | `1.231` boş → karantina; `[0, 100]` dışı → karantina |
| Ham Telemetri (`jsonl`) | `titresim` | `DOUBLE` | kitte belirtilmemiş (birimsiz) | `0.139` | `1.199` boş → karantina; `< 0` → karantina |
| Ham Telemetri (`jsonl`) | `tarih` | `DATE` | gün | `2026-11-11` | Alanda değil, klasör adından (`tarih=…/`); bölüm anahtarı |
| Boyut (`sensorler.csv`) | `sensor_id` | `VARCHAR` | Kimlik | `sensor-097` | birleştirme anahtarı (`BroadcastHashJoin`) |
| Boyut (`sensorler.csv`) | `bolge` | `VARCHAR` | 7 coğrafi bölge | `Güneydoğu` | ham olayda `bolge` boşsa buradan doldurulabilirdi; Z10 bu kayıtları ayırmayı seçti (yorum) |
| Boyut (`sensorler.csv`) | `model` | `VARCHAR` | donanım kodu (5 model) | `TX-200` | birleştirmeyle eklenir |
| Boyut (`sensorler.csv`) | `kurulum_yili` | `BIGINT` | yıl (2018–2025) | `2022` | birleştirmeyle eklenir |

**Üreticinin dört kusuru ve verimizdeki örneği:** çarpık anahtar (en dolu sensör ÷ ortanca = 1,03; bölüm 6) · geç olay (%15, ≤ 2 dk; bölüm 8) · tekrar eden olay (6.050 birebir tekrar; bölüm 10) · kirli veri (boş alanlar, yukarıdaki tablo).
