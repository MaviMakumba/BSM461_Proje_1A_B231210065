# -*- coding: utf-8 -*-
"""B8 / K-17 — Spark sorgusu düşerse aynı checkpoint'ten yeniden başlat (A1 ve A2 sürücüleri kullanır).

Neden: Kafka ~60 s'den uzun yoksa Kafka kaynağı hata verip sorguyu sonlandırıyor (k17c: Docker `kafka` adını DNS'ten kaldırıyor →
"No resolvable bootstrap urls"; 68. s'de A1 ve A2 düştü) ve Kafka dönse bile sorgu kendiliğinden başlamıyor.
Nasıl: her sorgu bir "kurucu" fonksiyonla başlatılır (aynı checkpoint yolu). Bekleme döngüsü sorgunun düştüğünü görürse hatayı yazar,
--yeniden-s bekler, kurucuyu yeniden çağırır. Checkpoint S3'te → kaldığı yığından devam eder; B7 (K-14): kayıp 0 / çift 0.
Kafka hâlâ yoksa yeni sorgu da düşer → döngü yeniden dener.
"""
import time


def _kisa(hata):
    s = str(hata) if hata is not None else "hata yok"
    for satir in s.splitlines():                         # ilk anlamlı "Caused by" satırı genellikle asıl nedendir
        if "Caused by" in satir:
            return satir.strip()[:180]
    return s.splitlines()[0][:180] if s else s


class Sorgular:
    def __init__(self, yeniden_s=5.0):
        self.kurucu, self.etkin, self.dusen = [], [], []   # dusen: (kurucu sırası, eski sorgu) — ilerleme kaydı için
        self.dustu_an = {}
        self.yeniden_s = yeniden_s
        self.yeniden_sayisi = 0

    def baslat(self, kurucu):
        self.kurucu.append(kurucu)
        self.etkin.append(kurucu())

    def __iter__(self):
        return iter(self.etkin)

    def __getitem__(self, i):
        return self.etkin[i]

    def hepsi(self):
        """bütün sorgular (düşenler + şimdikiler) — ilerleme kaydı için."""
        return [q for _, q in self.dusen] + self.etkin

    def tum(self, i):
        """i. kurucunun bütün sorguları (düşenler + şimdiki), eskiden yeniye."""
        return [q for j, q in self.dusen if j == i] + [self.etkin[i]]

    def denetle(self):
        for i, q in enumerate(self.etkin):
            if q.isActive:
                continue
            simdi = time.time()
            if i not in self.dustu_an:
                self.dustu_an[i] = simdi
                print(f"{time.strftime('%H:%M:%S')} ⛔ sorgu düştü ({q.name or i}): {_kisa(q.exception())} "
                      f"→ {self.yeniden_s:.0f} s sonra aynı checkpoint'ten yeniden", flush=True)
                continue
            if simdi - self.dustu_an[i] < self.yeniden_s:
                continue
            try:
                yeni = self.kurucu[i]()
            except Exception as e:                       # başlatılamadı → bir sonraki turda yeniden dene
                print(f"{time.strftime('%H:%M:%S')}   yeniden başlatılamadı: {_kisa(e)}", flush=True)
                self.dustu_an[i] = simdi
                continue
            self.dusen.append((i, q))
            self.etkin[i] = yeni
            self.yeniden_sayisi += 1
            print(f"{time.strftime('%H:%M:%S')} ↻ sorgu yeniden başladı ({yeni.name or i}) · ilk düşüşten "
                  f"{simdi - self.dustu_an.pop(i):.1f} s sonra · toplam {self.yeniden_sayisi}. yeniden başlatma", flush=True)

    def bekle(self, bitis=None, dur=lambda: False, her_tur=None):
        """bitis (epoch s) dolana ya da dur() doğru olana kadar: düşen sorguyu yeniden başlat, her_tur() kancasını çağır."""
        while (bitis is None or time.time() < bitis) and not dur():
            self.denetle()
            if her_tur:
                her_tur()
            time.sleep(0.5)
