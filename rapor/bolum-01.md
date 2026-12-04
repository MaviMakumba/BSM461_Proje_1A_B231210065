# Bölüm 1 — Problem Tanımı, Senaryo Kartı ve Kapasite Planlaması (Üye C)

## 1.1 Senaryo ve İş Gereksinimleri
Bu projede Türkiye genelinde **7 coğrafi bölgeye** dağılmış **200 IoT sensöründen** (`KM-5`, `TX-100`, `TX-200`) gelen sıcaklık, nem ve titreşim telemetrisini hem gerçek zamanlı uyarı hem de geriye dönük toplu analiz için işleyen uçtan uca bir büyük veri mimarisi tasarlanmıştır.

| Parametre | Hedef / Değer | Mimari Etkisi |
| :--- | :---: | :--- |
| Ortalama olay hızı | `2.000 olay/sn` | Günlük `172.800.000` olay |
| Tepe (peak) yük | `4.000 olay/sn` (`×2`) | `~4,59 Mbps` tepe ağ bant genişliği |
| Uyarı gecikme sınırı | `≤ 5 sn` | Hızlı yol (2 sn tetikleyici) zorunluluğu |
| Geç veri profili | `%15` olay, `≤ 2 dk` | Watermark ayarı ve geç veri kayıp dengesi |
| Kayıp sınırı | `≤ %0,1` | `2,5 dk` watermark ile `%0,00` kayıp |
| Saklama süresi | `30 gün` | Sıkıştırılmış sütunlu depolama (Parquet + Zstd) |
| Servis deposu gecikmesi | `p99 ≤ 2.000 ms` | İndekslenmiş MongoDB özet koleksiyonları (`p99 = 0,47 ms`) |

## 1.2 Ölçek ve Kapasite Hesabı (Z1)
K-15 kanonik veri kümesi (`3.000.000` olay, `410,66 MB`) üzerinden yapılan ölçümlerde olay başı ortalama ham JSON boyutu **`143,53 bayt`** olarak hesaplanmıştır (`kanit/c_tani_olcek_kirli.txt`):

- **Günlük olay sayısı:** $2.000 \times 86.400 = \mathbf{172.800.000\text{ olay/gün}}$
- **Günlük ham veri hacmi:** $\mathbf{23,10\text{ GB/gün}}$
- **30 günlük ham veri hacmi:** $\mathbf{692,98\text{ GB}}$ (3 kopya S3/HDFS replikasyonu ile **`2.078,95 GB`** / `~2,08 TB`)
- **Parquet + Zstd sonrası 30 günlük hacim:** `%81,2` (temiz katman) – `%91,93` (ham sıkıştırma) tasarrufla tek kopyada **`~56–130 GB`** aralığına iner.
