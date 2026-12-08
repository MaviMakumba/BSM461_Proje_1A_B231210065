# Bölüm 8 — Akış Dayanıklılığı, Geç Veri ve Kırılma Senaryoları (Rol B · Z8 + Z11)

> Hazırlayan: Eren (Rol B) · Şablon 3 IoT · geç veri, teslim garantisi ve kırılma deneyleri. Kararların tamamı, alternatifleri ve gerekçeleri `notlar/B/B-karar-defteri.md`'de
> (K-xx numaraları); bu bölümdeki her sayı `kanit/olcum/B.csv`'de satır olarak ve parantez içinde verilen kanıt dosyasında. Ölçülmeyen değerler
> "(hesap)", "(belgeden)", "(benzetim)", "(yorum)" ya da "(öneri)" diye etiketlidir. Makine: i5-13500H, 13,7 GB RAM, Docker'a 16 CPU / 6,6 GiB.

## 8.1 Pencere + watermark (K-13)

Watermark = görülen en yeni olay saati − W. Bunun gerisinde kalan ölçüm atılır.
- Kısa W kayıp demektir.
- Uzun W daha çok durum belleği demektir.
- A1 `update` kipinde çalıştığı için W uyarıyı geciktirmez.
- B8'den sonra (K-19) uyarı yolunda geç ölçüm ayıklama adımında değil pencere toplamında watermark'a takılır; aynı W ile geçerli
  olması beklenir (yorum), ama bu canlı uyarı yolunda ayrıca ölçülmedi. Aşağıdaki ölçümler yeniden oynatma kipinde (ayıklamalı) yapıldı.

**Deney (`is/olcum/b6_k13_deneyi.sh`).** Üretici 15 dk boyunca 2.000 msg/s yazdı; kayıt her W için A1'e **yeniden oynatıldı**. Yığın boyu
canlıdaki gibiydi ve herkes birebir aynı veriyi gördü; fark yalnız W'den geliyor. Kayıp iki yoldan ölçüldü:
- uyarı yolu: Spark'ın `numRowsDroppedByWatermark` sayacı;
- tablo yolu: Σ ölçüm, W = 60 dk referansıyla karşılaştırıldı.

**Geç oranı 0,3 (kartın iki katı, zor durum; `kanit/b6/k13-sonuc-k13a.txt`).** Kafka dökümünde 1.754.528 ölçümün %29,99'u geç; gecikme 30,0 …
120,0 s (medyan 75 s).

| W | Uyarı yolu kayıp | Tablo yolu kayıp | Durum belleği (uyarı / tablo) |
|---|---|---|---|
| 30 s | %29,31 | %14,08 | 11 / 25 MB |
| 1 dk | %19,63 | %4,80 | 20 / 38 MB |
| 90 s | %9,72 | %0,034 | 32 / 60 MB |
| 2 dk | **%0,265** (4.646 ölçüm) | %0 | 51 / 73 MB |
| **2,5 dk** | **%0** | **%0** | **60 / 74 MB** |
| 3 dk | %0 | %0 | 71 / 125 MB |

**Kart oranı 0,15 (`kanit/b6/k13-sonuc-k13b.txt`).** 1.757.369 ölçümün %14,97'si geç; gecikme 30,0 … 120,0 s (medyan 75 s).

| W | Uyarı yolu kayıp | Tablo yolu kayıp | Durum belleği (uyarı / tablo) |
|---|---|---|---|
| 90 s | %4,64 (81.539 ölçüm) | %0,001 (18) | 37 / 70 MB |
| 2 dk | **%0,003** (57 ölçüm) | %0 | 57 / 78 MB |
| **2,5 dk** | **%0** | **%0** | **65 / 81 MB** |

**İki oranın karşılaştırması (kaçırılan ölçüm):**

| W | Geç oranı 0,3 | Geç oranı 0,15 (kart) |
|---|---|---|
| 2 dk | 4.646 (%0,265) — kart sınırını aşar | 57 (%0,003) — sınırın altında |
| 2,5 dk | 0 | 0 |

Gözlemler:
- Uyarı yolu basit modele uyuyor: kayıp ≈ P(gecikme > W).
- Tablo yolu daha az kaybediyor, çünkü 30 s'de bir çalıştığı için geç ölçüm fiilen ~W + 30 s bekleyebiliyor.
- 2 dk, ölçülen en büyük gecikmenin tam kendisi; payı sıfır olduğu için sınırdaki ölçümler atılıyor. Kart oranında bu kayıp sınırın altında
  kalıyor, iki kat geç veride aşıyor.
- Tablo kaybı Spark'ın kendi sayacıyla tutuyor (593 ↔ 593).

**Seçim: W = 2,5 dk** — kartın 2 dk'sı artı 30 s pay. İki geç-veri oranında ve iki yolda da kayıp 0. Bedeli 2 dk'ya göre birkaç on MB durum belleği; yığın süreleri değişmedi.
3 dk kayıpta ek kazanç getirmedi ama tablo yolunda belleği 74 → 125 MB yaptı.

**Varsayım:** Gerçek gecikmeler kartı 30 s'den fazla aşarsa kayıp yeniden başlar.

## 8.2 Teslim garantisi ve yeniden başlatma (K-14)

Spark + Kafka **en az bir kez** verir. Bir yığın işlendikten sonra, checkpoint'e "bitti" yazılmadan önce çökülürse o yığın yeniden gelir.
Çift sayımı yazmanın kendisi önlemelidir.

**Deney (`is/olcum/b7_k14_deneyi.sh`).**
- Sabit bir kayıt (927.438 mesaj) her koşuda yeniden oynatıldı.
- A1 her koşuda üç kez `kill -9` ile öldürüldü:
  - rastgele bir anda;
  - tablo yazması sürerken;
  - yazma bittikten sonra, checkpoint işlenmeden önce (en kötü an).
- Tablo, hiç kesilmeyen koşuyla satır satır karşılaştırıldı (`kanit/b7/k14-sonuc-k14a.txt`).

| Koşu (3 × kill -9) | Kayıp satır | Çift satır | Σ ölçüm |
|---|---|---|---|
| kontrol ↔ kaynak (Kafka) | — | — | 925.222 = 925.222 |
| **MERGE (gerçek sink)** | **0** | **0** | birebir |
| append + `txnAppId/txnVersion` | 0 | 0 | birebir |
| append korumasız (karşıt deney) | 0 | **200** | **+179.577 (%19,4)** |

- MERGE çift saymıyor, çünkü sayım sorgusu her yığında pencerenin o ana kadarki **tam** sayısını verir ve MERGE onu toplamaz, **yerine koyar**.
- Öldürmelerden ikisi tablo yazmasının ortasına denk geldi; Delta commit'i atomik olduğu için yarım yazma tabloda görünmedi.
- Tekrar koşusunda (`k14c`, 457.238 ölçüm) yine kayıp 0, çift 0.

**Garanti:**

| Çıktı | Garanti | Neden / ölçüm |
|---|---|---|
| Delta tablosu | **etkide tam bir kez** | Yazma idempotent, Delta commit'i atomik |
| Konsol uyarısı | **en az bir kez** | `k14a`'da 20 tekil atak → yeniden başlatmalarla 40–50 uyarı; kayıp 0 |

A1 artık açılışta "uyarılan sensörler" listesini tablodan geri okuyor. Uyarı tabloya yazıldıktan sonraki çökmelerde tekrar sıfıra indi (`k14c`: 20 atak → 20 uyarı).
Kalan sınır: çökme uyarıdan sonraki ~30 s içinde (ilk tablo yazmasından önce) gelirse uyarı yine tekrar edebilir.

**Yeniden başlatmada ne oldu?**
- A1 ilk tablo yazmasına 28,9–47,1 s'de döndü (Spark açılışı + ilk yığın).
- A2 (`kanit/b7/a2-sonuc-k14b.txt`): kesinti 47 s sürdü. Tablodan geri okunan "son görülme" öldürme anından 17,6 s gerideydi (tavan 30 s).
- Biriken veri tek yığında işlendi; yanlış alarm 0.
- Susmakta olan sensör için ikinci alarm çıkmadı.

Ölçülmeyen sınır: kesinti içinde başlayıp yine kesinti içinde biten bir susma görülmez.

B8'de sorgular Kafka kesintisinde de düştü. Artık aynı checkpoint'ten kendiliğinden yeniden başlıyorlar ve 90 s kesintide kayıp yine 0
(§8.3, K-17).

## 8.3 Sistem nerede kırılır? (Z11 — Rol B'nin üç deneyi)

### 8.3.1 Kafka kesintisi (K-17; `is/olcum/b8_kesinti_deneyi.sh`, `kanit/b8/kesinti-k17*.txt`)
Üretici 2.000/s yazarken ve A1, A2 çalışırken Kafka `docker compose stop` ile durduruldu, 20 s ya da 90 s sonra yeniden başlatıldı.
Konu `LogAppendTime` ile kuruldu, böylece Kafka'nın damgası gerçek varış anını verdi. Kayıp = üreticinin ürettiği − Kafka'daki ayrı ölçüm.

| Koşu | Kafka'nın yazmadığı süre | Üretici | Kayıp | A1 / A2 sorgusu | A2 |
|---|---|---|---|---|---|
| **Önce** · 20 s · acks=all (k17b) | 39,1 s | bekletti | **0** | beklediler | yanlış alarm 0 |
| **Önce** · 20 s · acks=0 (k17d, tek koşu) | 41,9 s | bekletti | **1** | beklediler | 0 |
| **Önce** · 90 s (k17c) | — | **53,5. s'de `BufferError: Queue full` ile çöktü** | **100.000 mesaj** kuyrukta kayboldu | A2 67,7 s, A1 68,7 s'de **düştü, kalkmadı** | hiç alarm yok |
| **Sonra** · 20 s (k17e) | 39,3 s | teslim hatası 0 | **0** | beklediler | kesinti sırasında tek "⛔ hat sessiz" (+10 s), "✅ döndü" 35,3 s; ikincisi üretici bittikten 10 s sonra (beklenen) |
| **Sonra** · 90 s (k17f) | 111,0 s | teslim hatası 0, kapanışta kalan 0 | **0** | A1 3, A2 4 kez düştü; her seferinde **5,1 s** sonra yeniden başladı | yanlış alarm 0 |

- 20 s'lik `stop` bile üretici açısından ~40 s kesinti, çünkü Kafka'nın yeniden açılışı ~23 s sürüyor.
- Üç kırılma noktası ölçüldü:
  1. Üreticinin 100.000 mesajlık yerel kuyruğu (53,5. s).
  2. Spark'ın Kafka kaynağının ad çözümlemesi (~68. s). Docker, durdurulan konteynerin adını kaldırıyor.
  3. A2'nin sessizliği: "şimdi"yi olay saatinden aldığı için yanlış alarm vermiyor, ama hattın tamamen kesildiğini de bildirmiyordu.
- Düzeltmeler:
  - Üretici kuyruk dolunca bekliyor (geri basınç), her mesajın teslim raporunu sayıyor, kuyruğu 500.000 mesaj.
  - Düşen sorgu 5 s sonra aynı checkpoint'ten yeniden başlıyor (K-14 gereği kayıpsız ve çiftsiz).
  - A2 duvar saatine göre 10 s veri görmezse tek bir "veri hattı sessiz" uyarısı veriyor.
- k17f'de 207.045 ölçüm üreticide bekleyip geç geldi; watermark'a takılan yok (benzetim). Kesinti sırasında gerçekten susan sensor-019 Kafka
  dönünce, son ölçümünden 52,7 s sonra yakalandı: kesinti gerçek susmanın fark edilmesini de geciktiriyor.
- **Bedel ve sınır:**
  - 500.000'lik kuyruk ≈ 71 MB (hesap: k17c'de 100.000 mesaj = 14,26 MB, librdkafka'nın kendi sayımı).
  - Varsayılan 300 s'den uzun kesintide mesajlar zaman aşımına uğrar, ama artık sayılıp yazılıyor (belgeden).
  - Tek düğüm Kafka'da çözüm 3 düğüm ve `min.insync.replicas=2` (öneri; ölçülmedi).

### 8.3.2 S3 yavaşlığı (K-18; `kanit/b8/s3a-tani.txt`)
B8'in ilk koşusunda A1'in 2 s'lik yığınları 12 s sürmeye başladı. Tanı şöyle:

| A1 uyarı yığını medyan | ms |
|---|---|
| checkpoint yerel diskte (`/tmp`) | 801 |
| checkpoint S3'te, varsayılan ayar | 11.956 |
| checkpoint S3'te, deney artıkları silindikten sonra | 12.103 (değişmedi) |
| **checkpoint S3'te, `fs.s3a.directory.marker.retention=keep`** | **950** |

Spark'ın S3 bağlayıcısı her dosya yazışından sonra üst klasörlerin "dizin işareti" nesnelerini silmeye çalışıyor. 8 paralel yazmada bu silmeler
SeaweedFS'te birbirini bekletiyor: işlem başına 511 ms, ayarla 43 ms. Ayar `spark-defaults.conf`'ta ve herkesin Spark işini etkiliyor.

### 8.3.3 Tepe yük (K-19; `is/olcum/b8_tepe_deneyi.sh`, `kanit/b8/tepe-ozet.txt`)
Gerçek ayarlarla A1 ve A2 çalışırken 1, 2 ve 3 üretici (her biri `--hiz 2000`) ile ~20–28 dk koşuldu. Her koşuda 2 atak × 10 sensör enjekte edildi.
Hız, Kafka'daki mesaj sayısından ölçüldü. Tek Python üreticisi ölçümde 1.896/s verdi; bu yüzden tepe yük (4.000/s) tam tutturulamadı.

| Hız (ölçülen) | A1: ≤ 5 s / en kötü | A1: 2 s'yi aşan uyarı yığını | A2 en kötü | Spark belleği |
|---|---|---|---|---|
| 1.896/s (kart) | 20/20 · 3,84 s | %0,8 | 4,1 s | 4,46 GiB |
| 3.697/s (kartın 1,85 katı) | **10/20 · 5,74 s** | **%41,2** | 4,4 s | 4,50 GiB |
| 3.695/s + **uyarı yolunda ayıklama yok** | **20/20 · 4,30 s** | %8,4 | 4,3 s | 4,38 GiB |
| 5.575/s (kartın 2,79 katı) + aynı ayar | 10/20 (2. atakta A1 yoktu) | 109 yığın (OOM'dan önce) | 4,3 s | 4,41 GiB |

- **İlk kırılma, işlem süresi.** Bellek değişmezken A1'in uyarı yığını medyanı 1,01 s'den 1,73 s'ye çıktı. Yığın 2 s'yi aşınca sonraki
  gecikiyor ve atak böyle bir ana denk gelince tespit 5,74 s oldu.
- **Çözüm (Eren'in kararı):** uyarı yolunda tekrar ayıklamayı kaldırmak. Tekrarlar uyarı kararını değiştirmiyor (§6.6); tablo ayıklamaya
  devam ediyor.
- **Bedeli:** Kafka'ya yazabilen biri aynı anormal mesajı tekrarlayarak sahte uyarıyı biraz daha kolay tetikleyebilir. Asıl koruma
  Kafka'ya yazma yetkisi; kitte güvenlik kapalı.
- **İkinci kırılma, A1 sürecinin belleği.** 5.575/s'de 14,7 dk sonra A1'in 1 GB'lık sürücü heap'i doldu (`OutOfMemoryError`) ve A1 tümden kapandı.
  Kitin belleği değil (5,64 / 6,62 GiB), A1'e ayrılan 1 GB sınır. Sorgu içi yeniden başlatma (K-17) JVM ölünce çalışmıyor.
- Önerilen çözümler (ölçülmedi): sürücü belleği 2 GB, ya da durumu heap dışına alan RocksDB durum deposu.
- A2 her hızda kartı tuttu (≤ 4,4 s). Bir yanlış alarm görüldü (3.697/s, koşunun 6. s'si); nedeni ölçülmedi.

### 8.3.4 Kırılma tablosu (Z11 için özet)

| Ne bozuldu | Hangi koşulda | Belirti | Önlem | Kanıt |
|---|---|---|---|---|
| Üreticinin yerel kuyruğu | Kafka ≥ ~50 s yok | süreç çöker, 100.000 mesaj kaybolur | geri basınç + 500.000 kuyruk + teslim raporu | `kesinti-k17c/f.txt` |
| Spark Kafka kaynağı | Kafka ~68 s yok | sorgu düşer, kalkmaz | sorgu içi yeniden başlatma (5,1 s) | `k17c/f-deney.log` |
| A2'nin "hat" görünürlüğü | Kafka yok | 200 sensör sessiz ama alarm yok | tek "veri hattı sessiz" uyarısı | `hat-k17e/f.csv` |
| S3 dizin işaretleri | checkpoint S3'te, 8 paralel yazma | A1 yığını 12 s | `marker.retention=keep` | `s3a-tani.txt` |
| A1 uyarı süresi | ~1,85 × kart | uyarı 5,74 s | uyarı yolunda ayıklama yok | `tepe-ozet.txt` |
| A1 sürücü belleği | ~2,79 × kart | `OutOfMemoryError`, A1 kapanır | (öneri) 2 GB / RocksDB | `tepe-k19f-a1.log` |

## 8.4 Akış hattının özeti: kart şartları ve sonuçlar

| Kart şartı | Sonuç | Kanıt |
|---|---|---|
| Uyarı ≤ 5 s (A1) | 40/40 atak, en çok 3,67 s; tablo yazarken 20/20 ≤ 3,56 s | `kanit/b3/enjeksiyon-sonuc-enj2.txt`, `kanit/b5/a1-sonuc-dog1.txt` |
| Uyarı ≤ 5 s (A2) | koşu ortası susma 4,2–4,4 s | `kanit/b6/a2-sonuc-k10b1.txt` |
| Kayıp ≤ %0,1 (geç veri) | W = 2,5 dk'da %0 (geç oranı 0,3 ve 0,15) | `kanit/b6/k13-sonuc-k13a.txt`, `k13-sonuc-k13b.txt` |
| Kayıp/çift (çökme) | 3 × kill -9: kayıp 0, çift 0 | `kanit/b7/k14-sonuc-k14a.txt` |
| Tepe yük | ölçülen 3.695/s'de (kartın 1,85 katı) A1 20/20 ≤ 4,30 s, A2 ≤ 4,3 s (K-19 düzeltmesiyle; öncesi 10/20, 5,74 s). 5.575/s'de A1'in 1 GB heap'i doldu (§8.3) | `kanit/b8/tepe-ozet.txt` |

**Sınırlılıklar:**
- Tek düğüm Kafka (replika 1).
- Arıza atakları enjeksiyonla doğrulandı; atağın şekli veriden ölçüldü, zamanlaması bizim.
- A1 yalnız sıçramaları yakalar; yavaş kayan (drift) sensör ayrı yöntem ister.
- Eşik tablosu geçmişten hesaplandığı için mevsimle yeniden hesaplanmalı.
- Konsol uyarısı en az bir kez garantilidir.
