# Rapor düzeni: yönergenin 13 başlığı ↔ bizim dosyalarımız

> **Neden bu dosya?** Yönerge (Bölüm 6, "Rapor Yapısı"): *"Başlıklar bu sırayla olmalıdır; her zorunlu bileşen kendi başlığı altında
> cevaplanır."* Bizim `bolum-01..10.md` dosyalarımız başka bir sırayla yazıldı (C'nin iskeleti). PDF'i derlerken (C) aşağıdaki sıra
> kullanılırsa içerik değişmeden yönergeye uyar. Rapor düzeni Z12'nin parçası (5 puan). (B, 7 Ara)

**Biçim kuralları (yönerge):** en fazla 25 sayfa (ekler hariç) · yazı en az 11 punto · her şekil ve tablonun numarası ve başlığı olsun ·
her sayının birimi yazılsın · kaynak gösterilen her yer kaynakçada olsun. Dosya adı `BSM461_Proje_1A_B231210065.pdf`; kapakta depo
bağlantısı ve **teslim commit kimliği** (`git tag teslim` → `git rev-parse teslim`).

| # | Yönergenin başlığı | Bileşen | Önerilen uzunluk | İçerik nereden | Eksik |
|---|---|---|---|---|---|
| 1 | Kapak: grup kodu, şube, üyeler, şablon, senaryo kartı, depo bağlantısı, teslim commit kimliği | — | 1 sayfa | `kanit/senaryo.txt` (kart) | kapak `derle_pdf.py`'de; teslim commit'i 11 Ara'da |
| 2 | Özet: iki akış ve iki toplu soru, ne kurdunuz, en önemli üç bulgu | — | ½ sayfa | `ozet-ve-katki.md` §2 (taslak) | — |
| 3 | Mimari: doldurulmuş omurga şeması + garanti tablosu | Z0 | 2 sayfa | `z0-mimari.md` (taslak) + `bolum-02.md` §2.1 | — (A ve C onayladı) |
| 4 | Ölçek ve eşik kararı | Z1 | 1 sayfa | `bolum-01.md` §1.1–1.2 | — |
| 5 | Depolama: biçim, nesne deposu, tablo biçimi | Z2, Z4, Z7 | 3 sayfa | `bolum-05.md` §5.1 (Z2), §5.2 (Z4) · `bolum-07.md` §7.1 (Z7) | — |
| 6 | Bölümleme, çoğaltma, tutarlılık | Z3 | 2 sayfa | `bolum-03.md` §3.2 (sıcak nokta, C) · `bolum-06.md` §6.2–6.3 (Kafka bölüm/anahtar/çoğaltma, B) | — |
| 7 | Toplu hat | Z5 | 3 sayfa | `bolum-05.md` §5.3 | — |
| 8 | Akış hattı | Z8 | 3 sayfa | `bolum-06.md` §6.1, §6.4–6.6 · `bolum-08.md` §8.1–8.2, §8.4 | — |
| 9 | Servis deposu ve arama / pano | Z6, Z9 | 2 sayfa | `bolum-04.md` §4.1–4.2 | — |
| 10 | Veri kalitesi ve bulgular: KVKK notu, kirli veri, grafikler | Z10 | 2 sayfa | `bolum-03.md` §3.1 (kirli veri) | — (8 Ara: §3.3 KVKK, §3.4 grafikler) |
| 11 | Bu sistem nerede kırılır? | Z11 | en az 2 sayfa | `z11-kirilma-tablosu.md` · `bolum-07.md` §7.2 · `bolum-08.md` §8.3 | — (C'nin Mongo deneyi satır 10) |
| 12 | Yapay zekâ kullanım beyanı | Z12 | ½ sayfa | `yz-gunlugu-A/B/C.md` · `bolum-10.md` §10.2 | — (`derle_pdf.py` içinde) |
| 13 | Katkı beyanı | — | sınırsız | `ozet-ve-katki.md` §13 (taslak) | — |
| Ek | Ortam kanıtı (`dogrula.sh --tam` çıktısı), **veri sözlüğü** (yönerge Adım 3: "veri sözlüğü (Ek)"), uzun kod parçaları, ek ölçümler | — | — | `kanit/ortam.png` · `kanit/c_tani_olcek_kirli.txt` (şema) · `bolum-09.md` (kısıtlar) · `bolum-10.md` §10.1 (kanıt listesi) | — (`bolum-10.md` §10.3) |

**Dikkat:** `bolum-09.md`'deki kısıtların bir kısmı Z0'ın "kitin sadeleştirmeleri" tablosuyla (z0 §3.3) aynı; PDF'te bir kez yazılsın.
Şu anki toplam metin yaklaşık 8.700 sözcük; 25 sayfa sınırı için tablolar ve kısaltmalarla birlikte PDF'te sayfa sayısı ölçülmeli.

**8 Ara durumu (B):** PDF `python rapor/derle_pdf.py` ile derlenir: 24 sayfa ana metin + 2 sayfa ek, gövde 11 punto. Derleyici alt başlıkları bu tablodaki sıraya göre yeniden numaralar, tablolara numara verir, Z0'ın 3.1 tablosunu (şemanın aynısı), 3.4'ü (sunum notu), `bolum-02`'yi, `bolum-08` §8.3.4 ve §8.4'ü ve `bolum-09`'un tekrar eden maddelerini PDF'e almaz (sayfa sınırı).
