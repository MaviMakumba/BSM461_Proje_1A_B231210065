# B9 — Ekran kaydı rehberi (adım adım)

**Ne kaydediyoruz?** Akış hattı veri işlerken ~90 saniyelik bir kayıt (`gorev-dagilimi/ROL_B.md` madde 17). Sunumda canlı gösterim
aksarsa bu kaydı oynatıp üstüne konuşacağız. Sahne sırası, sunum notları §11'deki canlı gösterimle aynı:

1. 10 sensöre arıza atağı basıyorum → A1 birkaç saniyede 10 uyarı satırı basıyor (kart sınırı 5 s).
2. Kafka'yı durduruyorum → A2, 200 ayrı "sustu" yerine **tek** "⛔ veri hattı sessiz" satırı basıyor.
3. Kafka'yı açıyorum → A2 "✅ veri hattı döndü" diyor; sistem kendiliğinden toparlanıyor.

> **Benzetme:** Kayıt, maçın "yedek kalecisi". Canlı gösterim çalışırsa hiç oynamaz; çalışmazsa sahneye aynen o çıkar. Bu yüzden
> kayıttaki her şey canlı gösterimdekiyle aynı sırada ve aynı komutlarla olmalı.

**Prova (7 Ara, 20:33–20:38 UTC):** arıza → A1'de 10/10 sensör tek yığında (`yığın 1103`), "Kafka'dan 1.14 s sonra"; Kafka durdur/başlat →
A2 sorgusu düştü, 5,1 s'de yeniden başladı, `✅ veri hattı döndü · 93.3 s`; üretici kapanmadı. Prova `--uyari-kayit`'sız koştu
(tespit süresi ölçülmedi).

## ✅ Kayıt alındı (7 Ara, 21:04:46–21:06:09 UTC) — otomatik betikle

**Dosya:** `kanit/b9/b9-gosterim-kaydi.mp4` · **82,7 s** · 1920×1080 · 15 kare/s · sessiz. Git'e girmez (`.gitignore`: `kanit/b9/**/*.mp4`);
ekibin Drive klasörüne yüklenecek. Metin kanıtı `kanit/b9/cekim2/` (bölmelerin tam günlükleri, uyarı anları), özet
`kanit/b9/b9-ozet.txt` (`python -X utf8 is/olcum/b9_ozet.py` üretir; aşağıdaki her sayı oradan).

| Sahne | Kayıtta görünen (çekim 2) | Ölçülen |
|---|---|---|
| Arıza atağı (kaydın 9,4. sn'sinde başlar, 29,8 s, 3.000 ölçüm) | A1'de **10/10 sensör** tek yığında `⚠ … normal dışı` | Tespit süresi **2,43 s** (hesap: uyarı anı − atak başı; kart sınırı 5 s). Ekrandaki "Kafka'dan 0.71 s sonra" işlem süresidir. |
| Kendiliğinden | A2'de `🔇 sensor-095 SUSTU · son ölçümden 3.6 s sonra` | **Gerçek tespit, yanlış alarm değil:** son ölçümü 21:04:59, yani tam 21:05:00 sınırında sustu. B4'te akış verisinde ölçülen 3 gerçek susmayla aynı desen: her biri ~300 s, yuvarlak 5 dk sınırında başlıyor, geç veri boşluğu doldurmuyor (`kanit/b4/akis-bosluk-b4.txt`). Sağlıklı sensörde en uzun boşluk 2,04 s. |
| `docker compose stop kafka` | A2'de **tek** `⛔ veri hattı sessiz: 10.4 s'dir hiç veri yok` | 200 ayrı "SUSTU" yok. |
| `docker compose start kafka` | A2'de `✅ veri hattı döndü · 29.1 s hiç veri gelmedi` | Bu çekimde sorgu düşmedi (düşme/yeniden başlama satırı 0). |
| Üretici durdurulur | `✓ teslim: Kafka onayladı 434.627 mesaj · teslim hatası 0 · … (kayıp) 0` | Kesinti boyunca 5 `rdkafka … FAIL` satırı (üretici Kafka'nın kapandığını görüyor, ölçümleri kuyrukta tutuyor). |

**Çekim 1 (20:58:19–20:59:41 UTC, yedek):** sahneler aynı (tespit 2,32 s, `sessiz 10.1 s`, `döndü 28.1 s`, teslim hatası 0), ama bölme yerleşimi
bozuk çıktı (A2 sağ altta dar şerit) ve A1'de Parquet'in `Scaling row group sizes…` satırları göründü → ikisi düzeltilip çekim 2 alındı.
Video `kanit/b9/cekim1/b9-cekim1.mp4`, günlükler `kanit/b9/cekim1/`.

### Otomatik kayıt nasıl çalışıyor? (`is/gosterim/kayit_baslat.sh` + `otomatik_kayit.sh`)
Eren "kendin yapabiliyorsan yap" dedi (7 Ara); elle kayıtta ekran–komut zamanlaması tutmuyordu. Aynı komutları bir betik sırayla çalıştırır:
1. `bash is/gosterim/kayit_baslat.sh` → tam ekran yeni bir Windows Terminal penceresi, 4 bölme (A1 sol üst · A2 sol alt · üretici sağ üst ·
   komut sağ alt), profil "BSM461 Kayıt" (Git Bash, `closeOnExit: never`).
2. Komut bölmesi `hazirla.sh` çalıştırır → A1 ve A2 başlar → ikisi `HAZIR` deyince üretici başlar → 150 s ısınma → 10 dk kuralı denetimi.
3. Bölmeler temizlenir, `ffmpeg` masaüstünü kaydetmeye başlar (gdigrab). Komutlar ekranda harf harf yazılarak çalıştırılır:
   `ariza_simdi.sh` → atak biter → `docker compose stop kafka` → A2 `⛔` basınca `docker compose start kafka` → A2 `✅` basınca üretici
   durdurulur → teslim satırı → kayıt durur (ffmpeg'e `q`), video kayıt başı–sonu aralığına kesilir.
4. A1/A2 kapatılır. **Bölmeler açık kalır; pencereyi kayıttan sonra elle kapat.**

> ⚠ **Windows Terminal tuzağı (7 Ara):** dört bölme aynı anda kendiliğinden kapanınca (`closeOnExit: always`) Windows Terminal çöktü
> (`Windows.UI.Xaml.dll`, `0xc000027b`). Bütün Terminal pencereleri tek süreçte çalıştığı için o sırada açık Claude Code oturumu da kapandı.
> Bu yüzden bölmeler hiç kendiliğinden kapanmaz. Tek `wt` çağrısında `focus-pane` de yarışa giriyordu (çekim 1'in bozuk yerleşimi):
> dördüncü bölme artık ikinci bir `wt -w bsm461-kayit move-focus left` çağrısıyla açılıyor.

Aşağıdaki elle kayıt adımları, sunumda canlı gösterimi elle yapmak için geçerli kalıyor.

Durum işaretleri: **(prova edildi)** ya da **(provada denenecek)**. Henüz denenmemiş adımlarda beklenen çıktı koddan okundu; gerçek
süreler provadan sonra buraya yazılacak.

---

## A. Kayıttan bir gün / bir saat önce (bir kez)

| # | Yap | Neden |
|---|---|---|
| A1 | Windows Terminal'de **Git Bash profili** var mı bak (sekme okunun yanındaki `˅` menüsü). Yoksa Git Bash'i dört ayrı pencere olarak açıp `Win + ←/→/↑/↓` ile ekranın dört köşesine yerleştir. | Dört terminal tek ekranda, aynı anda görünmeli. |
| A2 | Ekran Alıntısı Aracı'nda (Snipping Tool) **video kaydı** var mı dene: `Win + Shift + R` → bölge seç → **Başlat** → 5 s kaydet → **Durdur**. Dosya `Videolar\Ekran Kayıtları` klasörüne düşer. | Xbox Game Bar (`Win + Alt + R`) yalnız tek pencereyi kaydeder; bize tüm ekran lazım. Aracı kayıt günü ilk kez denemeyelim. |
| A3 | Kayıtta mikrofon **kapalı** kalsın (araç çubuğundaki mikrofon simgesi). | Sunumda kaydın üstüne canlı konuşacaksın; kayıttaki ses çakışır. |

## B. Kayıttan ~20 dk önce: bilgisayarı hazırla

1. **Belleği boşalt** (deneylerde Docker ~6,5 GB, Windows ~4 GB tuttu; 13,7 GB'ın): NVIDIA Overlay, Omen, WhatsApp, tarayıcıdaki gereksiz
   sekmeler kapansın. Görev Yöneticisi → Bellek **%80'in altında** olsun.
2. **Docker Desktop'ı aç**, sol altta "Engine running" yazana kadar bekle.
3. **Bildirimleri sustur:** `Win + N` → **Rahatsız etmeyin** açık. (Kayıtta bir WhatsApp/Discord bildirimi çıkarsa kaydı baştan almak gerekir.)
4. **Ekranda kişisel bir şey kalmasın:** masaüstü simgeleri, açık e-posta, dosya yolu dışında ad soyad. Kayıt yalnız terminali göstermeli.
5. **Windows Terminal'i aç → sekme okunun yanındaki `˅` → "Git Bash (BSM461)"** (7 Ara'da eklendi; doğrudan repo klasöründe açılır).
   PowerShell sekmesinde bölme açma: bölmeler açılan sekmenin kopyasıdır, hepsi PowerShell olur. Sonra `F11` (tam ekran). Dört bölme
   (Eren'in kısayolları, **Ctrl değil Alt**; `Ctrl+Shift+V` yapıştırmadır):
   - `Alt + Shift + V` → ekranı dikey ikiye böler (sol | sağ).
   - Sol bölmedeyken `Alt + Shift + H` → solu yatay ikiye böler; sağa geç (`Alt + →`), orada da `Alt + Shift + H`.
   - Bölmeler arası geçiş: `Alt + ←/→/↑/↓` (ya da fareyle tıkla).
   - Yazı boyutu: her bölmede `Ctrl + Shift + ↑` büyütür, `Ctrl + Shift + ↓` küçültür. **Kayıtta yazılar rahat okunmalı**; satırlar çok
     kırılıyorsa bir kademe küçült.
   - `Ctrl + C` sende "kopyala"ya bağlı: ekranda **seçili yazı varken** kopyalar, seçim yokken işi durdurur. Üreticiyi durdururken önce
     boş bir yere tıklayıp seçimi kaldır.

   ```
   ┌───────────────────────────┬───────────────────────────┐
   │ 1 — A1 (normal dışı)      │ 2 — A2 (susan sensör)     │
   ├───────────────────────────┼───────────────────────────┤
   │ 3 — üretici (veri akışı)  │ 4 — komut (sahne)         │
   └───────────────────────────┴───────────────────────────┘
   ```
6. **Her bölmede** (dördünde de) çalıştır (profil zaten repo klasöründe açılır; `cd` emin olmak için):
   ```bash
   cd ~/Desktop/claude/buyukVeri/BSM461_Proje_1A_B231210065
   export MSYS_NO_PATHCONV=1
   ```
   İstem satırında `MINGW64` ve `…/BSM461_Proje_1A_B231210065` görmelisin. `PS C:\…>` görüyorsan bölme PowerShell'dir: kapat (`exit`), Git Bash sekmesinden yeniden böl.

## C. Kayıttan ~10 dk önce: hattı ayağa kaldır (kayıt KAPALI)

**Bölme 4'te:**
```bash
bash is/gosterim/hazirla.sh
```
Beklenen çıktı (sırasıyla):
- `kafka healthy`, `s3 healthy`, `spark healthy`, `araclar healthy`. Biri `starting` ise 30 s bekleyip betiği yeniden çalıştır.
  `unhealthy` ya da `?` ise **dur**: aşağıdaki "Sorun çıkarsa" tablosuna bak.
- `K-18 ayarı yerinde` — **bu satırı mutlaka gör.** `!! K-18 ayarı YOK` yazarsa A1 yığınları 12 s sürer, uyarı 5 s'yi aşar. Kayda başlama.
- `✓ checkpoint temizlendi …` ve `✓ A2 tablosu temizlendi …` → konu, checkpoint ve A2 hafızası sıfırlandı.

**Bölme 1'de (A1):**
```bash
docker compose exec spark spark-submit is/akis/a1_anomali.py --yazma-isareti yok --uyari-kayit kanit/b9/gosterim-uyari.csv
```
(`--yazma-isareti yok`: B7 deneyinin her 30 s'de basılan `✎ yazma …` satırları kayıtta görünmesin; uyarılar ve tablo yazımı değişmez.
`--uyari-kayit`: her uyarının basıldığı an CSV'ye yazılır → tespit süresi = uyarı anı − atak başlangıcı (`gosterim-ataklar.csv`). Ekrandaki
"Kafka'dan … s sonra" bu değildir: o, sensörün Kafka'ya ulaşan son ölçümünden uyarıya kadar geçen işlem süresidir.)
**Bölme 2'de (A2):**
```bash
docker compose exec spark spark-submit is/akis/a2_susan.py
```
İkisinde de **`HAZIR — veri bekleniyor`** satırını bekle (süresi provada ölçülecek). A1'de ondan önce
`ℹ K-19: uyarı yolunda tekrar ayıklama yok …` ve `↺ akis_iot_a1'den geri okundu …` satırları görünür; normaldir.
Spark'ın `WARN` satırları da normaldir: `SparkUI could not bind on port 4040` (A1 4040'ı tuttuğu için A2 4041'i alır),
`spark.sql.adaptive.enabled is not supported in streaming`, ilk yığında `Current batch is falling behind` (açılış yığını yavaştır).

**Bölme 3'te (üretici) — ancak A1 VE A2 "HAZIR" dedikten sonra:**
```bash
docker compose exec araclar python araclar/uretici.py --grup B231210065 --sablon iot --hiz 2000
```
Beklenen: `→ Kafka 'sensorler' · acks=all · idempotent=açık`, sonra düzenli aralıklarla `… olay gönderildi` satırları.

**2–3 dakika bekle (ısınma).** Bu sırada A2 koşu başında birkaç `🔇 … SUSTU` satırı basar (ör. `sensor-001` hiç veri göndermiyor).
Bu normaldir ama kayıtta kafa karıştırır → ısınma bitince **A1 ve A2 bölmelerinin ekranını temizle:** bölmeye tıkla →
`Ctrl + Shift + P` (komut paleti) → "clear" / "temizle" yaz → **Arabelleği temizle (Clear buffer)** (provada denenecek).

### ⚠ Önemli tuzak: 10 dakika kuralı
A1 aynı sensör için uyarıyı **10 dakikalık rapor penceresinde bir kez** basar (pencereler saatin :00, :10, :20, :30, :40, :50 sınırlarıyla
ayrılır). Arıza her seferinde aynı 10 sensöre (`sensor-050…059`) basılır. Yani:
- Prova ya da başarısız bir çekim yaptıysan, **saatin bir sonraki 10 dakika sınırı geçmeden tekrar çekme.** Örnek: prova 14:13'te yapıldıysa
  ikinci çekim en erken **14:20:05**'te başlasın. Yoksa A1 ekranında **hiç uyarı çıkmaz** (sistem hatası değil, kural gereği).
- `hazirla.sh` bunu sıfırlamaz: A1 uyarı geçmişini tablosundan (`akis_iot_a1`) geri okur.

## D. Kayıt (≈ 90 s)

**Bölme 4'e tıkla** (komutlar burada yazılacak). Sonra `Win + Shift + R` → **tüm ekranı** seç → **Başlat** (3 s geri sayım).

| Zaman | Bölme 4'te yaz | Ekranda ne görünür (beklenen) | Kontrol |
|---|---|---|---|
| 0:00 | (bekle ~3 s) | Bölme 3'te `… olay gönderildi` satırları akıyor: veri geliyor. A1/A2 sessiz (her şey normal). | |
| 0:03 | `bash is/gosterim/ariza_simdi.sh` ↵ | Bölme 4: `atak: sensor-050…059 · HH:MM:SS UTC'de başlıyor · 30 s`. Atak Enter'dan 3 s sonra başlar. | |
| ~0:06–0:12 | — | **Bölme 1 (A1): 10 satır** `⚠ yığın …: sensor-05x normal dışı · pencere HH:MM · oran %… · Kafka'dan x,xx s sonra` | **10 satır, her birinde "Kafka'dan … s sonra" 5 s'nin altında** |
| ~0:36 | — | Bölme 4: `✓ atak 1: … anormal ölçüm · 30,… s` → istem (`$`) geri geldi. | Bu satır gelmeden sonraki komutu yazma. |
| ~0:38 | `docker compose stop kafka` ↵ | Bölme 4: `Container … kafka Stopped`. Bölme 3'te `olay gönderildi` satırları durur (üretici ölçümleri kendi kuyruğunda bekletir). | |
| ~0:50 | — | **Bölme 2 (A2): tek satır** `HH:MM:SS ⛔ veri hattı sessiz: … s'dir hiç veri yok …` | **200 ayrı "SUSTU" satırı YOK** |
| ~0:50 | `⛔` satırını **görür görmez** `docker compose start kafka` ↵ (provada beklenince boşluk 93 s oldu; kayıt uzar) | Bölme 4: `Container … kafka Started`. Kafka ~25 s'de tam açılır. A1/A2'de `⛔ sorgu düştü` / `↻ sorgu yeniden başladı` görülebilir (normal; K-17). | |
| ~1:15–1:25 | — | **Bölme 2 (A2):** `HH:MM:SS ✅ veri hattı döndü · … s hiç veri gelmedi`. Bölme 3'te `olay gönderildi` yeniden akar. | |
| ~1:25 | (süre kaldıysa) bölme 3'e tıkla → `Ctrl + C` | Bölme 3: `✓ teslim: Kafka onayladı N mesaj · teslim hatası 0 · … (kayıp) 0` | **teslim hatası 0** |
| ~1:30 | Kayıt çubuğunda **Durdur** | | |

Kayıt sırasında **fareyi gereksiz oynatma**, pencereleri taşıma, başka uygulamaya geçme. Komutları **elle yaz** (kopyala-yapıştır da olur):
izleyen kişi neyin çalıştırıldığını görmeli.

## E. Kayıttan hemen sonra (5 dk)

1. **Videoyu baştan sona izle.** Kontrol listesi:
   - [ ] Yazılar okunuyor (özellikle `⚠`, `⛔`, `✅` satırları).
   - [ ] A1'de 10 uyarı satırı var; "Kafka'dan … s sonra" değerleri 5 s'nin altında.
   - [ ] A2'de tek `⛔ veri hattı sessiz` ve ardından `✅ veri hattı döndü` var.
   - [ ] Bildirim, kişisel bilgi, alakasız pencere görünmüyor.
   - [ ] Süre 60–100 s arası.
   Bir madde eksikse: **10 dakika kuralına** dikkat ederek (bölüm C) yeniden çek. A1/A2/üretici açık kalabilir; yalnız üreticiyi
   durdurduysan bölme 3'te yeniden başlat ve 1 dk bekle.
2. **Dosyayı yeniden adlandır:** `b9-gosterim-kaydi.mp4`.
3. **Terminal çıktılarını sakla (kanıt):** her bölme için sekme/bölme sağ tık → **Metni dışa aktar (Export text)** (provada denenecek) →
   `kanit/b9/gosterim-a1.txt`, `gosterim-a2.txt`, `gosterim-uretici.txt`, `gosterim-komut.txt`. Arıza betiği atağın başlangıç anını
   zaten `kanit/b9/gosterim-ataklar.csv`'ye yazdı.
4. **Videoyu Git'e koyma** (büyük ikili dosya; depo şişer). Ekibin ortak Drive klasörüne yükle; bağlantıyı ekiple paylaş, README'ye
   ekleyelim (ekiple konuş).
5. Gördüğün gerçek süreleri (uyarı süreleri, "hat sessiz" ve "döndü" anları) bana ver ya da dışa aktarılan dosyaları bırak:
   sunum notları §11'e "prova edildi" diye işleyeyim, B.csv'ye **tek koşu** etiketiyle ekleyeyim.

## F. Kapat

- Bölme 1, 2, 3'te `Ctrl + C` (A1, A2, üretici).
- Kafka açık kalsın; bir sonraki gösterimden önce yine `bash is/gosterim/hazirla.sh`.
- Not: gösterimde enjekte edilen atak, gerçek `akis_iot_a1` tablosuna da yazılır → C'nin panosunda da görünür (sunumda bunu göstermek de mümkün).

## Sorun çıkarsa

| Belirti | Büyük olasılıkla | Ne yap |
|---|---|---|
| `failed to connect to the docker API` | Docker Desktop kapalı | Docker Desktop'ı aç, "Engine running" bekle. |
| `the input device is not a TTY` | Git Bash, mintty penceresinde açıldı | Windows Terminal içindeki Git Bash'i kullan ya da komutun başına `winpty` ekle. |
| `no configuration file provided` | Repo kökünde değilsin | B.6'daki `cd` komutunu tekrar çalıştır. |
| `!! K-18 ayarı YOK` | `spark-defaults.conf`'ta S3A ayarı yok | Kayda başlama; README K-18 bölümü. |
| A1/A2'de `HAZIR` 2 dk'da gelmedi | Spark belleği / S3 | Görev Yöneticisi'nde belleğe bak; `docker compose ps`; gerekirse Docker'ı yeniden başlat. |
| Atak bitti ama A1'de uyarı yok | **10 dakika kuralı** (C) ya da A1 ayakta değil | Saate bak; sonraki :x0 sınırını bekle. A1 bölmesinde hata var mı bak. |
| Uyarılar geldi ama "Kafka'dan … s sonra" > 5 s | Bellek baskısı / K-18 | Diğer uygulamaları kapat, 10 dk kuralıyla yeniden çek. |
| `⛔ veri hattı sessiz` gelmedi | Kafka gerçekten durmadı | Bölme 4'te `docker compose ps kafka`. |
| Kafka 60 s'de açılmadı | Docker yavaş | Bekle; `docker compose ps kafka` → `healthy`. Sorgular kendiliğinden yeniden başlar (K-17, `kanit/b8/k17f-deney.log`). |
| Kayıtta bildirim çıktı | Rahatsız etmeyin kapalı | `Win + N` → aç; 10 dk kuralıyla yeniden çek. |

## Sahnede söylenen sayıların dayanakları (ölçülmüş)
- Uyarı en çok 3,67 s: `enj2`, 40/40 atak (K-09e, `kanit/b3/enjeksiyon-sonuc-enj2.txt`).
- "Hat sessiz" eşiği 10 s; 20 s'lik `stop`'ta veri boşluğu 35,3 s (`✅ veri hattı döndü · 35.3 s hiç veri gelmedi`): `k17e` (`kanit/b8/a2-k17e.log`).
- 90 s kesintide kayıp 0, sorgular 5,1 s'de yeniden başladı: `k17f` (K-17).
