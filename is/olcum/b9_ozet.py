"""B9 — ekran kaydı çekimlerinin özeti (7 Ara). Sayılar yalnız kanıt dosyalarından okunur / hesaplanır.

Kullanım (repo kökü):  python -X utf8 is/olcum/b9_ozet.py > kanit/b9/b9-ozet.txt

Her çekim klasörü (kanit/b9/cekimN/) şunları içerir (is/gosterim/otomatik_kayit.sh üretir):
  kayit-bas, kayit-bit      kaydın başladığı / bittiği an (Unix s, Windows saati)
  gosterim-uyari.csv        A1'in her uyarıyı bastığı an (t_bitti) — a1_anomali.py --uyari-kayit
  kayit-a1/a2/uretici.log   bölmelerin tam günlükleri (ekranda WARN/ERROR süzülür, burada tam)
Atak başlangıcı kanit/b9/gosterim-ataklar.csv'den (b3_ariza_enjeksiyonu.py --kayit) okunur.

Tespit süresi (hesap) = A1 uyarı anı (t_bitti) − atak başlangıcı (atak_bas). İkisi de aynı makinenin saatiyle yazılır
(ataklar araclar konteynerinde, uyarı spark konteynerinde; Docker Desktop konteynerleri aynı VM saatini kullanır).
"""
import csv, glob, os, re, subprocess

KOK = "kanit/b9"

def oku(p):
    return open(p, encoding="utf-8", errors="replace").read()

ataklar = list(csv.DictReader(open(f"{KOK}/gosterim-ataklar.csv", encoding="utf-8")))

def video_suresi(p):
    try:
        c = subprocess.run(["ffprobe", "-v", "error", "-show_entries", "format=duration", "-of", "csv=p=0", p],
                           capture_output=True, text=True, timeout=30)
        return float(c.stdout.strip())
    except Exception:
        return None

for d in sorted(glob.glob(f"{KOK}/cekim*")):
    ad = os.path.basename(d)
    bas = float(oku(f"{d}/kayit-bas").strip()); bit = float(oku(f"{d}/kayit-bit").strip())
    print(f"=== {ad}")
    print(f"kayıt süresi (duvar saati, kayit-bit − kayit-bas): {bit - bas:.1f} s")
    for v in sorted(glob.glob(f"{d}/*.mp4")) + ([f"{KOK}/b9-gosterim-kaydi.mp4"] if ad == "cekim2" else []):
        s = video_suresi(v)
        if s is not None:
            print(f"video {v.replace(os.sep, '/')}: {s:.1f} s")
    at = [r for r in ataklar if bas <= float(r["atak_bas"]) <= bit]
    assert len(at) == 1, f"{ad}: kayıt aralığında {len(at)} atak"
    at = at[0]; atak_bas = float(at["atak_bas"])
    print(f"atak: etiket {at['etiket']} · sensörler {at['sensorler']} · gönderilen {at['gonderilen']} · "
          f"süre {float(at['atak_bit']) - atak_bas:.1f} s · kayıt başından {atak_bas - bas:.1f} s sonra başladı")
    uy = list(csv.DictReader(open(f"{d}/gosterim-uyari.csv", encoding="utf-8")))
    uy = [r for r in uy if float(r["t_bitti"]) >= atak_bas]
    sens = sorted({r["anahtar"] for r in uy})
    sureler = [float(r["t_bitti"]) - atak_bas for r in uy]
    print(f"A1 uyarı: {len(uy)} satır · {len(sens)} ayrı sensör ({sens[0]}…{sens[-1]}) · yığınlar {sorted({r['yigin'] for r in uy})}")
    print(f"A1 tespit süresi (hesap: t_bitti − atak_bas): en az {min(sureler):.2f} s · en çok {max(sureler):.2f} s · kart sınırı 5 s")
    a1 = oku(f"{d}/kayit-a1.log")
    kd = sorted(set(re.findall(r"Kafka'dan ([0-9.]+) s sonra", a1)))
    print(f"A1 ekranındaki 'Kafka'dan … s sonra' (işlem süresi, tespit süresi değil): {', '.join(kd)} s")
    print(f"A1 sorgu düşme / yeniden başlama satırı: {a1.count('sorgu düştü')} / {a1.count('sorgu yeniden başladı')}")
    a2 = oku(f"{d}/kayit-a2.log")
    for anahtar in ("veri hattı sessiz", "veri hattı döndü"):
        for sat in a2.splitlines():
            if anahtar in sat:
                print(f"A2: {sat.strip()}")
    hazir_sonra = a2.split("HAZIR — veri bekleniyor", 1)[-1]
    sustu = [s.strip() for s in hazir_sonra.splitlines() if "SUSTU" in s]
    print(f"A2 'SUSTU' satırı (HAZIR'dan sonra, ısınma dahil): {len(sustu)}")
    for s in sustu:
        print(f"   {s}")
    print(f"A2 sorgu düşme / yeniden başlama satırı: {a2.count('sorgu düştü')} / {a2.count('sorgu yeniden başladı')}")
    ur = oku(f"{d}/kayit-uretici.log")
    for sat in ur.splitlines():
        if sat.startswith("✓"):
            print(f"üretici: {sat.strip()}")
    n_fail = len(re.findall(r"\|FAIL\|", ur))
    print(f"üretici rdkafka bağlantı satırı (Kafka kapalıyken): {n_fail}")
    print()
