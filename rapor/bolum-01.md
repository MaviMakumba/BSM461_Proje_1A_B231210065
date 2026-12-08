# Bölüm 1 — Problem Tanımı, Senaryo Kartı ve Kapasite Planlaması (Üye C)

## 1.1 Senaryo ve İş Gereksinimleri
Bu projede Türkiye genelinde **7 coğrafi bölgeye** dağılmış **200 IoT sensöründen** (5 model: `KM-5`, `SN-10`, `SN-12`, `TX-100`, `TX-200`; `sensorler.csv`) gelen sıcaklık, nem ve titreşim telemetrisini hem gerçek zamanlı uyarı hem de geriye dönük toplu analiz için işleyen uçtan uca bir büyük veri mimarisi tasarlanmıştır.

| Parametre | Hedef / Değer | Mimari Etkisi |
| :--- | :---: | :--- |
| Ortalama olay hızı | `2.000 olay/sn` | Günlük `172.800.000` olay |
| Tepe (peak) yük | `4.000 olay/sn` (`×2`) | `~4,59 Mbit/s` tepe ağ bant genişliği (hesap) |
| Uyarı gecikme sınırı | `≤ 5 sn` | Hızlı yol (2 sn tetikleyici) zorunluluğu |
| Geç veri profili | `%15` olay, `≤ 2 dk` | Watermark ayarı ve geç veri kayıp dengesi |
| Kayıp sınırı | `≤ %0,1` | `2,5 dk` watermark ile `%0,00` kayıp |
| Saklama süresi | `30 gün` | Sıkıştırılmış sütunlu depolama (Parquet + Zstd) |
| Servis deposu gecikmesi | `p99 ≤ 2.000 ms` | İndekslenmiş MongoDB özet koleksiyonları (`p99 = 0,47 ms`) |

## 1.2 Ölçek ve Kapasite Hesabı (Z1)
K-15 kanonik veri kümesi (`3.000.000` olay, `430.604.846` bayt = `410,66 MiB`) üzerinde olay başına ortalama ham JSON boyutu **`143,53 bayt`** ölçüldü (`kanit/c_tani_olcek_kirli.txt`). Aşağıdaki satırlar bu ölçümden yapılan **hesaptır** (1 GiB = 2³⁰ bayt):

- **Günlük olay sayısı:** 2.000 olay/s × 86.400 s = **172.800.000 olay/gün**
- **Günlük ham hacim:** 172.800.000 × 143,53 bayt = **23,10 GiB/gün** (24,80 GB)
- **30 günlük ham hacim:** **692,98 GiB** tek kopya; 3 kopya ile **2.078,95 GiB** (~2,03 TiB)
- **Parquet + Zstd ile 30 gün:** ham sıkıştırmada ölçülen oranla (%91,93; Z2) **~55,9 GiB**, temiz ve zenginleştirilmiş katmanda ölçülen oranla (%81,2; Z10) **~130,2 GiB** (tek kopya)
- **Tepe ağ yükü:** 4.000 olay/s × 143,53 bayt × 8 = **4,59 Mbit/s**

## 1.3 Ortalamaya mı, tepeye mi göre?
İki kaynağı ayrı planladık:
- **İşleme kapasitesi tepeye göre.** Uyarı sınırı (5 s) tepe anda da geçerlidir; ortalamaya göre kurulan hat, tepede sınırı aşar. Bunu ölçtük: kart hızında (1.896 olay/s) A1 20/20 atağı en çok 3,84 s'de yakaladı, kartın 1,85 katında (3.697 olay/s) ilk ayarla 20 atağın 10'u 5 s'yi aştı; uyarı yolundaki ayıklama kaldırılınca 20/20 ≤ 4,30 s oldu (bölüm 11, K-19).
- **Depolama ortalamaya göre.** Disk hacmi günlerin toplamıdır; tepe saatler ortalamanın içinde kalır. 30 günlük hacim yukarıdaki ortalama hesaptır.

## 1.4 Tek makine mi, dağıtık mı? İlk ne tıkanır?
- **Hacim tek makineye sığar.** 30 günlük ham veri tek kopyada ~693 GiB, Parquet + Zstd ile ~56–130 GiB (hesap); tek bir sunucu diskine sığar. Toplu işler tek makinede saniyeler sürdü (14 gün, 3.000.000 kayıt: Z10 temizliği 36,97 s, T1/T2 tabloları 23,83 s; ölçüldü).
- **Akış da kart hızında tek makinede yetiyor** (yukarıdaki ölçüm). 3 Kafka bölümüyle 20.000 olaylık yığın 507 ms'de işlendi (≈ 39.000 olay/s; hesap, bölüm 6).
- **Yine de üretimde dağıtık ve çoğaltmalı kurarız; sebep hacim değil dayanıklılık.** Kitte her bileşen tek kopya ve tek düğüm (Tablo 3.2); bir disk ya da süreç kaybı veriyi ve hizmeti götürür.
- **Ölçtüğümüz tıkanma sırası** (bölüm 11): ① kitte tek Python üreticisi 1.896 olay/s'de doyuyor (kartın tepesi 4.000/s); ② kartın 1,85 katında A1'in uyarı yığını 2 s'yi aşmaya başlıyor; ③ kartın 2,79 katında (5.575 olay/s) A1'in 1 GB sürücü belleği doluyor (`OutOfMemoryError`). Yani gerçek ölçekte ilk tıkanan **akış işinin tek sürücüsü** (bellek ve yığın süresi) olur.

## 1.5 Veri 10 katı, 100 katı olsaydı
| | Kart (1×) | 10× | 100× |
| :--- | ---: | ---: | ---: |
| Ortalama / tepe hız (olay/s) | 2.000 / 4.000 | 20.000 / 40.000 | 200.000 / 400.000 |
| Günlük ham hacim | 23,1 GiB | 231 GiB | 2,26 TiB |
| 30 gün ham, tek kopya | 693 GiB | 6,77 TiB | 67,7 TiB |
| 30 gün Parquet + Zstd (%91,93) | 55,9 GiB | 559 GiB | 5,46 TiB |
| Tepe ağ yükü | 4,6 Mbit/s | 46 Mbit/s | 459 Mbit/s |

*(Tablonun tamamı hesap: aynı olay boyutu ve aynı sıkıştırma oranı varsayıldı.)*

- **10×:** Tepe hız (40.000 olay/s), tek makinede ölçtüğümüz akış işleme hızının (≈ 39.000 olay/s, hesap) sınırına gelir ve A1 kartın 2,79 katında zaten belleği doldurdu. Spark kümeye (YARN/Kubernetes) taşınır, durum RocksDB durum deposuna alınır; Kafka 3 düğüm ve daha çok bölüm (bölüm sayısı okuyucu sayısını sınırlar); ham veri birkaç TiB olduğu için nesne deposu çoğaltmalı ve çok düğümlü olur. (öneri; ölçülmedi)
- **100×:** Tek makine hiçbir katmanda yetmez: 30 günde ~68 TiB ham veri, saniyede 400.000 olay. Kafka bölüm sayısı onlarca olur ve sensör anahtarıyla dağılım yeniden ölçülmelidir (200 anahtarda bölüm arttıkça dengenin bozulduğunu ölçtük: 12 bölümde 1,45; bölüm 6). Ham JSONL'i 30 gün tutmak yerine kısa süre tutup Parquet'e çevirmek depolamayı ~12 kat azaltır (ölçülen %91,93). Servis tarafı (sensör başına özet, 200 belge) sensör sayısı artmadıkça büyümez; sensör sayısı artarsa MongoDB parçalama (shard) gerekir (bölüm 9). (öneri; ölçülmedi)
