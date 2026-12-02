# -*- coding: utf-8 -*-
"""B6 / K-10b — A2 susma gecikmesi benzetimi, yığın ızgarasının FAZI taranarak.

Neden yeni betik: b4_esik_benzetim.py yığın ızgarasını koşunun ilk mesajına sabitliyordu. Üretici susmaları tam saniyeye
(…:59,9) koyduğu için her susma yığının hep AYNI anına denk geldi → 2,5 / 3 / 4 s eşik aynı gecikmeyi verdi (yapay).
Canlı Spark'ta tetik saati ile susma anı arasındaki faz rastgele (dog1: 4,2 / 4,2 / 5,25 s). Burada her (yığın T, eşik E)
için ızgara başlangıcı 0 … T arasında --faz-sayisi adımla kaydırılır → gecikmenin DAĞILIMI ve en kötüsü görülür.

Model (A2 tablo kipi, K-10): her yığın sınırı t'de (Kafka varış saatine göre):
  son[s]  = sensörün varışı ≤ t olan ölçümlerindeki en büyük olay_zamani
  şimdi   = bütün sensörlerdeki en büyük son[s]
  susuyor = şimdi − son[s] > E → susmaya geçtiği ilk yığında 1 alarm
Gerçek susma = olay saatinde > 30 s boşluk. Gecikme (benzetim) = alarm yığını t − gerçek son ölçüm. Canlıda buna işleme payı eklenir
(yığının sürmesi; dog1'de 1,04–1,16 s, T = 2 s'de ölçüldü) → "tahmini canlı" sütunu = benzetim + --islem-s.
Sağlam pay = susmayan sensörlerde görülen en büyük (şimdi − son); E bundan küçükse yanlış alarm çıkar.

Çalıştırma: docker compose exec -T araclar python -X utf8 is/olcum/b6_k10b_benzetim.py --etiketler b4,yaris1,dog1 > kanit/b6/k10b-benzetim.txt
"""
import argparse

import numpy as np
import pandas as pd

ap = argparse.ArgumentParser()
ap.add_argument("--etiketler", default="b4,yaris1,dog1")
ap.add_argument("--yiginlar", default="2,1,0.5")
ap.add_argument("--esikler", default="2.5,3,3.5,4")
ap.add_argument("--faz-sayisi", type=int, default=20)
ap.add_argument("--islem-s", type=float, default=1.1, help="canlı işleme payı (dog1 ölçümü 1,04–1,16 s)")
a = ap.parse_args()
YIGIN = [float(x) for x in a.yiginlar.split(",")]
ESIK = [float(x) for x in a.esikler.split(",")]
ISINMA, SON_PAY, SUSMA_MS = 120_000, 30_000, 30_000

print(f"# B6 / K-10b — A2 gecikme benzetimi (faz taramalı) · faz sayısı {a.faz_sayisi} · işleme payı varsayımı {a.islem_s} s")
print("# gecikme = son gerçek ölçüm → alarm yığını (benzetim); canlı ≈ + işleme payı. Tüm sayılar saniye.")
ozet = {}
for et in a.etiketler.split(","):
    df = pd.read_csv(f"kanit/b4/akis-{et}-ham.csv", usecols=["sensor_id", "varis_ms", "olay_ms"]).dropna()
    df = df[df["sensor_id"] != ""]
    df["varis_ms"] = df["varis_ms"].astype("int64")
    df["olay_ms"] = df["olay_ms"].astype("int64")
    t0, tson = int(df["varis_ms"].min()), int(df["varis_ms"].max())
    sensorler = sorted(df["sensor_id"].unique())
    # gerçek susmalar (olay saatinde > 30 s boşluk)
    susma, tum_susma = [], []          # susma: gecikmesi ölçülen (koşu içinde başlayan) · tum_susma: maskeye girenler (baştan susan dahil)
    for s, g in df.groupby("sensor_id"):
        o = np.sort(g["olay_ms"].to_numpy())
        aralik = [(int(o[i]), int(o[i + 1])) for i in np.nonzero(np.diff(o) > SUSMA_MS)[0]]
        if o[-1] < tson - SUSMA_MS:            # koşu sonunda susup dönmeyen (yaris1: sensor-171 'sonda')
            aralik.append((int(o[-1]), 2**62))
        for x, y in aralik:
            tum_susma.append((s, x, y))
            if x >= t0:
                susma.append((s, x, y))
    # sensör başına varışa göre sıralı birikimli en büyük olay saati
    kum = {}
    for s, g in df.sort_values("varis_ms").groupby("sensor_id"):
        kum[s] = (g["varis_ms"].to_numpy(), np.maximum.accumulate(g["olay_ms"].to_numpy()))
    print(f"\n## {et} · {len(df):,} ölçüm · {(tson - t0) / 1000:.0f} s · {len(sensorler)} sensör · gerçek susma {len(susma)}: "
          + ", ".join(f"{s} {(y - x) / 1000:.0f} s" if y < 2**62 else f"{s} sonda" for s, x, y in susma))
    print("T_s | E_s | yakalanan | yanlis | gecikme min / medyan / maks (benzetim) | tahmini canlı maks | ≤5 s oranı (canlı tahmini) | sağlam pay maks")
    for T in YIGIN:
        Tm = int(T * 1000)
        sonuc = {E: {"gec": [], "yanlis": 0, "yak": 0} for E in ESIK}
        saglam_max = 0.0
        for k in range(a.faz_sayisi):
            faz = int(Tm * k / a.faz_sayisi)
            tb = np.arange(t0 + faz + Tm, tson + Tm + 1, Tm, dtype=np.int64)
            S = np.full((len(sensorler), len(tb)), np.nan)
            for i, s in enumerate(sensorler):
                v, cm = kum[s]
                j = np.searchsorted(v, tb, side="right") - 1
                ok = j >= 0
                S[i, ok] = cm[j[ok]]
            simdi = np.nanmax(S, axis=0)
            bosluk = simdi[None, :] - S                                    # şimdi − son (ms), NaN = henüz görülmedi
            # susma aralıkları maskesi (gerçek susmadaki sensör-yığınları sağlam paya katılmaz)
            maske = np.zeros_like(S, dtype=bool)
            for s, x, y in tum_susma:        # sensörün son ölçümü hâlâ susma başında (dönüş mesajı henüz varmadı) olan yığınlar
                i = sensorler.index(s)
                maske[i, (tb >= x) & ~(S[i] > x)] = True
            gecerli = (tb - t0 >= ISINMA) & (tb <= tson - SON_PAY)
            b = np.where(maske | ~gecerli[None, :] | np.isnan(bosluk), -np.inf, bosluk)
            saglam_max = max(saglam_max, float(b.max()) / 1000)
            for E in ESIK:
                sus = np.nan_to_num(bosluk, nan=-1) > E * 1000
                yukselen = sus & ~np.concatenate([np.zeros((len(sensorler), 1), bool), sus[:, :-1]], axis=1)
                bulunan = set()
                for i, n in zip(*np.nonzero(yukselen)):
                    s, t = sensorler[i], tb[n]
                    eslesen = [(x, y) for ss, x, y in susma if ss == s and x <= t and not S[i, n] > x]
                    if eslesen:
                        if (s, eslesen[0][0]) not in bulunan:
                            bulunan.add((s, eslesen[0][0]))
                            sonuc[E]["gec"].append((t - eslesen[0][0]) / 1000)
                    elif gecerli[n] and not maske[i, n]:
                        sonuc[E]["yanlis"] += 1
                sonuc[E]["yak"] += len(bulunan)
        for E in ESIK:
            g = np.array(sonuc[E]["gec"])
            canli = g + a.islem_s
            print(f"{T:g} | {E:g} | {sonuc[E]['yak']}/{len(susma) * a.faz_sayisi} | {sonuc[E]['yanlis']} | "
                  f"{g.min():.2f} / {np.median(g):.2f} / {g.max():.2f} | {canli.max():.2f} | "
                  f"%{100 * (canli <= 5).mean():.0f} | {saglam_max:.2f}")
            o = ozet.setdefault((T, E), {"gec": [], "yanlis": 0, "yak": 0, "top": 0, "pay": 0.0})
            o["gec"] += list(g); o["yanlis"] += sonuc[E]["yanlis"]; o["yak"] += sonuc[E]["yak"]
            o["top"] += len(susma) * a.faz_sayisi; o["pay"] = max(o["pay"], saglam_max)

print("\n## Üç koşu birlikte")
print("T_s | E_s | yakalanan | yanlis | gecikme min / medyan / maks (benzetim) | tahmini canlı maks | ≤5 s oranı | sağlam pay maks | E − pay")
for (T, E), o in ozet.items():
    g = np.array(o["gec"]); c = g + a.islem_s
    print(f"{T:g} | {E:g} | {o['yak']}/{o['top']} | {o['yanlis']} | {g.min():.2f} / {np.median(g):.2f} / {g.max():.2f} | "
          f"{c.max():.2f} | %{100 * (c <= 5).mean():.0f} | {o['pay']:.2f} | {E - o['pay']:+.2f}")
