# Bölüm 3 — Veri Sözleşmesi, Kalite Temizliği ve Sıcak Nokta Analizi (Üye C)

## 3.1 Veri Sözleşmesi ve Kirli Veri Temizliği (Z10)
K-15 kanonik ham verisi (`2026-11-10..2026-11-23`, `3.000.000` satır) üzerinde Spark 3.5 ile uygulanan temizleme ve boyut zenginleştirme (`sensorler.csv`) sonuçları (`kanit/c_z10_temizleme_ozeti.txt`):

| Aşama | Kayıt Sayısı | Oran | Açıklama |
| :--- | :---: | :---: | :--- |
| Ham giriş (`s3://ham/iot`) | `3.000.000` | `%100,000` | 14 günlük JSONL ham telemetri |
| Silinen tam tekrar (duplicate) | `-6.050` | `%0,202` | Tüm sütunlar üzerinden birebir tekrar |
| Karantinaya alınan kayıt | `-6.038` | `%0,201` | Null `sensor_id`/ölçüm veya fiziksel sınır dışı (`s3://islenmis/iot/karantina`) |
| **Temiz + zenginleştirilmiş** | **`2.987.912`** | **`%99,597`** | `s3://islenmis/iot/temiz` (Parquet) |
| └─ Sabit eşikli uç değer işaretli | `9.235` | `%0,309` | Sıcaklık `> 50 °C` veya titreşim `> 2,5` (`TX-200` arızalı grup) |

- **Depolama Kazanımı:** `410,66 MB` ham JSONL verisi temiz Parquet biçiminde **`77,14 MB`** boyutuna inerek **`%81,2` disk tasarrufu** ve DuckDB tam taramasında **`4,8×` okuma hızlanması** (`1,05 sn → 0,22 sn`) sağlamıştır.

## 3.2 Sıcak Nokta (Data Skew) ve Tuzlama Analizi (Z3)
`200` sensör anahtarı üzerindeki olay dağılımı ölçüldüğünde (`kanit/c_z3_sicak_nokta.txt`):
- En az olay: **`10.673`**, ortanca: **`15.382`**, en çok: **`15.777`** (`sensor-163`).
- Çarpıklık oranı (`en çok / ortanca`) yalnızca **`1,03×`** çıkmıştır.
- Spark 3.5 (`AQE kapalı`, `16` shuffle bölümü) üzerinde tuzlamasız toplama **`1,97 sn`**, `N=10` iki aşamalı tuzlamalı toplama ise **`2,24 sn`** (`+0,26 sn` ek shuffle maliyeti) sürmüştür. Belirgin bir anahtar çarpıklığı olmadığı için üretim hattında tuzlama uygulanmamıştır.


