# Özet ve Katkı beyanı (taslak)

> **Durum (7 Ara, taslak, B yazdı):** Yönergede rapor sırası **2. başlık "Özet"** ve **13. başlık "Katkı beyanı"**. ORTAK §10.4: özet en
> son, birlikte yazılır; katkı beyanını üç üye onaylar. Aşağıdaki sayılar ilgili bölümlerden birebir alındı (kaynak parantez içinde);
> "en önemli üç bulgu" seçimi ekibin. Boş bırakılan ad/numara alanları üyelerce doldurulacak.

## 2. Özet

**Sistem.** 200 IoT sensöründen saniyede 2.000 ölçüm (tepe 4.000) gelen bir sensör ağı için uçtan uca bir veri hattı kurduk:
Kafka 4.0 (3 bölüm, anahtar `sensor_id`) → Spark 3.5.3 Structured Streaming → Delta Lake 3.2.1 tabloları; ham veri SeaweedFS (S3)
üzerinde JSONL → temiz Parquet → Delta; toplu özetler MongoDB 7.0'da; canlı pano DuckDB `delta_scan` ile (bölüm 3, Şekil 3.1).

**Dört soru.**
- Akış A1: son 10 dakikada normal dışı davranan sensör hangisi? (bölgesinin o saatteki tabanından sapan ölçümlerin oranıyla; cevap ≤ 5 s)
- Akış A2: hangi sensör sustu (veri göndermeyi bıraktı)? (cevap ≤ 5 s)
- Toplu T1: sıcaklık, nem ve titreşim gün içinde bölgelere göre nasıl değişiyor?
- Toplu T2: anomali ve veri kaybı oranı sensör modeli ve kurulum yılına göre nasıl farklılaşıyor?

**En önemli üç bulgu** (parantez içi: raporun ilgili bölümü):
1. **Akış kartın sınırlarını tutuyor, nerede kırıldığı da ölçüldü.** A1 40/40 arıza atağında en çok 3,67 s'de uyardı (sınır 5 s);
   watermark 2,5 dk ile geç oranı %30'da bile kayıp %0; 3 × `kill -9` sonrası tabloda kayıp 0, çift 0 (etkide tam bir kez). Kafka 90 s
   kesildiğinde kitin üreticisi 53,5. s'de çöküp 100.000 mesaj kaybediyordu; geri basınç ve sorgu yeniden başlatmayla kayıp 0'a indi.
   Kartın ~2,79 katında A1'in 1 GB belleği doluyor (bölüm 8, 11).
2. **Parquet yarım yazmayı sessizce yutuyor, Delta yutmuyor.** 3.000.000 satırlık yazma ortasında süreç öldürülünce Parquet tablosu
   hata vermeden 2.850.003 satır eksik okundu; Delta tablosu atomik olarak eski sürümde kaldı (bölüm 5, Z7).
3. **Kirli verinin payı küçük ama ölçülü.** 3.000.000 kayıttan 6.050 birebir tekrar ve 6.038 karantina ayrıldı; temiz veri 2.987.912
   kayıt (%99,597). Ham JSONL'i Parquet + Zstd diskte %91,9 küçülttü (410,66 → 33,13 MiB; temiz Parquet katmanında %81,2);
   servis sorguları p99 0,47 ms (hedef 2.000 ms) (bölüm 5, 9, 10).

## 13. Katkı beyanı

Kaynak: GitHub PR'ları ve commit geçmişi (`git log`), ekip karar defterleri (`notlar/A/`, `notlar/B/`, `notlar/C/`), YZ günlükleri (`rapor/yz-gunlugu-*.md`).

| Üye | Rol | Yaptığı işler | PR'lar |
|---|---|---|---|
| Eren Kartal · B231210065 | B — akış hattı | Kafka konu tasarımı (3 bölüm, `sensor_id`; Z3), üretici ayarları (`acks=all`, idempotent); A1 normal dışı sensör ve A2 susan sensör akış işleri; Delta çıktısı (MERGE) ve tekrar ayıklama; watermark deneyi (K-13); teslim garantisi deneyi (3 × kill -9, K-14); Z11 kırılma deneyleri (Kafka kesintisi, S3A, tepe yük); ortak veri sürümü (`--son-gun`, K-15); README (sıfırdan çalıştırma bölümü ve denemesi) ve docker-compose; canlı gösterim ve ekran kaydı; rapor bölüm 6/8 (akış), Z0 ve Z11 taslakları; final raporun son düzeltmeleri (8 Ara: KVKK notu, Z1/Z3/Z4/Z5/Z6 eksik başlıkları, T1/T2 grafiklerinin A'nın tablolarından yeniden çizimi, 13 başlıklı PDF derlemesi) ve sunum dosyası | #2, #5, #7, #8, #9, #11, #13, #14, #16, #18, #19, #21 |
| Ali Selman Erkan · B231210103 | A — toplu işleme ve depolama | Kurulum kanıtları; Z2 biçim/kodek ölçümleri (JSONL ↔ Parquet Snappy/Zstd/Gzip); Z4 küçük dosya birleştirme ve bölüm budama; Z5 Spark optimizasyonu, explain ve Spark UI; eşik tablosu `iot_esik` ve T1/T2 Delta tabloları; Z7 Delta zaman yolculuğu ve `SIGKILL` deneyi; Z11 S3 kesintisi deneyi; rapor bölüm 5/7 | #1, #6, #12, #17 |
| Ali Halit Örnek · B231210385 | C — veri kalitesi, servis, pano, rapor | Faz 0 (kit, `ortam.png`, `senaryo.txt`); Z1 ölçek hesabı; Z10 kirli veri temizleme ve karantina; Z3 sıcak nokta ölçümü; Z6 MongoDB servis deposu ve gecikme ölçümü; canlı pano (`pano_api.py`, `delta_scan`); Z11 MongoDB kesinti deneyi; T1/T2 grafikleri; KVKK ve veri sözlüğü eki; rapor iskeleti ve final birleştirme (bölüm 1–10) | #3, #4, #10, #15 |

Üç üye yukarıdaki dağılımı onaylar: Eren Kartal ☑ · Ali Selman Erkan ☑ · Ali Halit Örnek ☑

