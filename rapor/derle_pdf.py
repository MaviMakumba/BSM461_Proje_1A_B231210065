# -*- coding: utf-8 -*-
"""Final raporu yönergenin 13 başlığına göre derler (rapor/RAPOR-DUZENI.md eşlemesi).

Çalıştırma:  python rapor/derle_pdf.py      (gerekenler: pip install markdown pypdf · Microsoft Edge)
Çıktı:       rapor/BSM461_Proje_1A_B231210065.pdf  (+ aynı adla .html ve _FINAL.md ara dosyaları)

Ne yapar (8 Ara, B; C'nin ilk sürümünün düzeltilmiş hâli):
- kaynak .md dosyalarındaki BOM'u, "# Bölüm …" başlıklarını ve "> Durum" notlarını atar;
- her alt başlığı içinde bulunduğu yönerge başlığına göre yeniden numaralar (## 5.1 → ## 7.1 …) ve metindeki
  "§8.3" gibi göndermeleri yeni numaraya çevirir;
- her tabloya "Tablo N.k — …" numarası ve başlığı verir (yönerge: her şekil ve tablonun numarası ve başlığı olsun);
- listelerin önüne boş satır koyar (yoksa markdown listeyi paragrafa yapıştırıyor);
- Şekil 3.1'i ASCII yerine rapor/sekil-omurga.svg olarak basar;
- gövde yazısını 11 punto tutar ve derleme sonunda ana raporun 25 sayfa sınırını denetler.
"""
import argparse
import re
import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory

import markdown
from pypdf import PdfReader

KOK = Path(__file__).resolve().parent.parent
RAPOR = KOK / "rapor"
KANIT = KOK / "kanit"
AD = "BSM461_Proje_1A_B231210065"


def oku(ad: str) -> str:
    return (RAPOR / ad).read_text(encoding="utf-8-sig").strip()


def git_bilgi(teslim: bool) -> str:
    def git(*args: str) -> str:
        return subprocess.check_output(["git", *args], cwd=KOK, text=True, stderr=subprocess.PIPE).strip()

    head = git("rev-parse", "--verify", "HEAD^{commit}")
    if not teslim:
        return f"<code>{head[:7]}</code> (taslak)"
    try:
        commit = git("rev-parse", "--verify", "refs/tags/teslim^{commit}")
    except subprocess.CalledProcessError as exc:
        raise ValueError("Yerel teslim etiketi bulunamadı veya bir commit göstermiyor.") from exc
    if head != commit or git("status", "--porcelain", "--untracked-files=no"):
        raise ValueError("Teslim PDF’si için etiketli commit’i temiz bir checkout’ta açın.")
    return f"<code>{commit}</code> (<code>teslim</code> etiketi)"


def bolumler(metin: str, onekler: list[str], haric: tuple[str, ...] = ()) -> str:
    """'## x.y' başlıklarından öneki eşleşenleri (alt başlıklarıyla) seçer; 'haric' önekli ### alt başlıkları atar."""
    secilen, aktif, atla = [], False, False
    for s in metin.splitlines():
        if s.startswith("## "):
            aktif = any(s.startswith("## " + p) for p in onekler)
            atla = False
        elif s.startswith("### "):
            atla = any(s.startswith("### " + p) for p in haric)
        if aktif and not atla:
            secilen.append(s)
    return "\n".join(secilen).strip()


def temizle(md: str) -> str:
    """H1 başlıkları ve '>' durum notlarını atar, listelerin önüne boş satır koyar."""
    cikti, onceki = [], ""
    for s in md.splitlines():
        if s.startswith("# ") or s.lstrip().startswith(">"):
            continue
        liste = re.match(r"^\s*([-*]|\d+\.)\s", s) is not None
        onceki_liste = re.match(r"^\s*([-*]|\d+\.)\s", onceki) is not None
        if liste and onceki.strip() and not onceki_liste and not onceki.startswith("|"):
            cikti.append("")
        # yalnız sayı/birim taşıyan kod parçaları düz metne döner (`3.000.000` → 3.000.000): tabloda bölünmesin
        s = re.sub(r"`([%+\-−]?[0-9][0-9.,%×x/ +\-–:]*(?: ?(?:sn|s|ms|MB|MiB|GB|GiB|KiB|TiB))?)`", r"\1", s)
        cikti.append(s)
        onceki = s
    return "\n".join(cikti)


# Yönerge başlığı → parçalar. Her parça: (kaynak etiketi, markdown)
def parcalar_kur() -> list[tuple[int, str, list[tuple[str, str]]]]:
    ozet_katki = oku("ozet-ve-katki.md")
    z0 = oku("z0-mimari.md")
    b = {i: oku(f"bolum-{i:02d}.md") for i in range(1, 11)}
    z11 = oku("z11-kirilma-tablosu.md")

    ozet = re.sub(r"^## 2\. Özet\s*", "", bolumler(ozet_katki, ["2. Özet"]))
    katki = re.sub(r"^## 13\. Katkı beyanı\s*", "", bolumler(ozet_katki, ["13. Katkı"]))

    # Z0: ASCII şema yerine SVG; sunum hazırlık notu (3.4) rapora girmez
    z0_md = bolumler(z0, ["3.1", "3.2", "3.3"])
    z0_md = re.sub(r"```.*?```",
                   "![Şekil 3.1 — Doldurulmuş omurga şeması](sekil-omurga.svg)\n\n"
                   "*Şekil 3.1 — Doldurulmuş omurga şeması: her kutuda ürün ve sürümü, oklar 1–8 garanti tablosundaki oklar.*",
                   z0_md, count=1, flags=re.S)
    # Tablo 3.1 ("her kutuda ne var") şemanın aynısı: PDF'te şema yeterli
    z0_md = re.sub(r"\*\*Tablo 3\.1 .*?\n\n(\|.*\n)+", "", z0_md + "\n", count=1)

    # Bölüm 9 (kısıtlar): 1. madde Z0 Tablo 3.2'de, 3–7. maddeler bölüm 8 ve 11'de zaten var.
    # Yalnız 2. madde (iki farklı anomali tanımı) T2 grafiğini okumak için gerekli → bölüm 10'a not olarak girer.
    iki_tanim = next(s for s in b[9].splitlines() if "İki Farklı Anomali" in s)
    iki_tanim = ("**Not — iki anomali tanımı:** "
                 + re.sub(r"^\d+\. \*\*İki Farklı Anomali Tanımı:\*\*\s*", "", iki_tanim)
                 + " Şekil 10.2 akıştaki tanımı (K-09a) kullanır; Tablo 10.1'deki 9.235 uç değer sabit eşiklidir.")

    yz = """Ekip, ortam sorunlarının teşhisi, ölçüm/deney betiklerinin iskeleti, kod ve tutarlılık incelemesi ve rapor düzenlemesinde üretken yapay zekâ araçları (**Claude Code**, **Gemini** ve **OpenAI Codex**) kullandı. Her üyenin tarih–araç–adım dökümü `rapor/yz-gunlugu-A.md`, `yz-gunlugu-B.md`, `yz-gunlugu-C.md` dosyalarındadır.

- **Rol A (Ali Selman Erkan):** `Z2` biçim/kodek, `Z4` birleştirme, `Z5` Spark optimizasyonu ve `Z7/Z11` Delta dayanıklılık deneylerinin betik taslakları ile bölüm 5 ve 7'nin düzenlenmesinde YZ desteği kullandı; deneylerin hepsini yerel kümede çalıştırıp Spark UI görüntüleri ve `kanit/olcum/A.csv` ölçümleriyle doğruladı. Codex, yönerge incelemesi, tekrar çalıştırma, Z11 betiği ve teslim kapağı kontrolüne destek verdi.
- **Rol B (Eren Kartal):** Kafka konu/üretici ayarları (K-04…K-07), A1/A2 akış işleri (K-08…K-14), Z11 kesinti ve tepe yük deneyleri (K-17…K-19), ekran kaydı otomasyonu ve final raporun son düzeltmeleri ile sunum dosyasında Claude Code kullandı. Eşik ve ayar seçimlerini ölçüm sonuçlarına göre kendisi yaptı; YZ çıktılarında bulunan hesap ve etiket hatalarını kanıt dosyalarından düzeltti.
- **Rol C (Ali Halit Örnek):** `docker-compose.yml` S3 sağlık denetimi düzeltmesi, `Z1` ölçek hesabı, `Z10` temizleme/karantina hattı, `Z3` sıcak nokta ölçümü, `Z6` MongoDB servis deposu, `pano_api.py` canlı Delta arayüzü ve rapor birleştirmesinde Gemini kullandı; sayısal çıktıları `kanit/c_*.txt` dosyalarıyla doğruladı.

Kod, kararlar ve bulgular ekip üyelerince çalıştırılarak doğrulandı; sorumluluk ekibindir. Raporda ölçülmemiş her ifade "(hesap)", "(belgeden)", "(yorum)" ya da "(öneri; ölçülmedi)" diye etiketlidir."""

    return [
        (2, "Özet", [("ozet", ozet)]),
        (3, "Mimari: Doldurulmuş Omurga Şeması ve Garanti Tablosu (Z0)", [("z0", z0_md)]),
        (4, "Ölçek ve Eşik Kararı (Z1)", [("b01", bolumler(b[1], ["1.2", "1.3", "1.4", "1.5"]))]),
        (5, "Depolama: Biçim, Nesne Deposu ve Tablo Biçimi (Z2, Z4, Z7)",
         [("b05", bolumler(b[5], ["5.1", "5.2"])), ("b07", bolumler(b[7], ["7.1"]))]),
        (6, "Bölümleme, Çoğaltma ve Tutarlılık (Z3)",
         [("b03", bolumler(b[3], ["3.2"])), ("b06", bolumler(b[6], ["6.2", "6.3", "6.7"]))]),
        (7, "Toplu Hat (Z5)", [("b05", bolumler(b[5], ["5.3", "5.4"]))]),
        (8, "Akış Hattı (Z8)",
         [("b06", bolumler(b[6], ["6.1", "6.4", "6.5", "6.6"])), ("b08", bolumler(b[8], ["8.1", "8.2"]))]),
        (9, "Servis Deposu ve Pano (Z6, Z9)",
         [("b04", bolumler(b[4], ["4."])),
          ("pano", "![Şekil 9.1 — Canlı izleme panosu](../kanit/c_pano.png)\n\n"
                   "*Şekil 9.1 — `servis/pano_api.py` (`http://localhost:8000`): MongoDB toplu özetleri ve canlı A1/A2 Delta akış rozetleri (`kanit/c_pano.png`).*")]),
        (10, "Veri Kalitesi ve Bulgular: KVKK Notu, Kirli Veri, Grafikler (Z10)",
         [("b03", bolumler(b[3], ["3.1", "3.3", "3.4"])), ("not", iki_tanim)]),
        (11, "Bu Sistem Nerede Kırılır? (Z11)",
         [("z11", "## 0.1 Kırılma tablosu\n\n" + "\n".join(s for s in z11.splitlines() if not s.startswith("# ")).strip()),
          ("b07", bolumler(b[7], ["7.2"])),
          ("b08", bolumler(b[8], ["8.3"], haric=("8.3.4",)))]),
        (12, "Yapay Zekâ Kullanım Beyanı (Z12)", [("yz", yz)]),
        (13, "Katkı Beyanı", [("katki", katki)]),
    ]


def numarala(bolum_no: int, parcalar: list[tuple[str, str]], harita: dict) -> str:
    """Alt başlıkları N.k / N.k.m olarak numaralar; eski→yeni eşlemesini (kaynak, eski) anahtarıyla 'harita'ya yazar."""
    k, m, cikti = 0, 0, []
    for kaynak, md in parcalar:
        satirlar = []
        for s in md.splitlines():
            h2 = re.match(r"^## (\d+(?:\.\d+)*)\.?\s+(.*)$", s)
            h3 = re.match(r"^### (\d+(?:\.\d+)*)\.?\s+(.*)$", s)
            if h2:
                k, m = k + 1, 0
                harita[(kaynak, h2.group(1))] = f"{bolum_no}.{k}"
                s = f"## {bolum_no}.{k} {re.sub(r'\s*\((Tablo|Şekil) [0-9.]+\)', '', h2.group(2))}"
            elif h3:
                m += 1
                harita[(kaynak, h3.group(1))] = f"{bolum_no}.{k}.{m}"
                s = f"### {bolum_no}.{k}.{m} {h3.group(2)}"
            satirlar.append(s)
        cikti.append((kaynak, "\n".join(satirlar)))
    return cikti


def gondermeleri_cevir(kaynak: str, md: str, harita: dict) -> str:
    """'§8.3' → yeni numara. Önce aynı kaynak dosyada, sonra B'nin akış dosyalarında (b06, b08) arar."""
    def cevir(e):
        eski = e.group(1)
        for k in (kaynak, "b06", "b08"):
            if (k, eski) in harita:
                return "§" + harita[(k, eski)]
        return e.group(0)
    return re.sub(r"§(\d+(?:\.\d+)+)", cevir, md)


def tablolari_numarala(bolum_no, md: str, varsayilan: str = "Tablo") -> str:
    """Her tablonun önüne 'Tablo N.k — başlık' koyar; var olan 'Tablo x.y' etiketini yeni numarayla değiştirir."""
    satirlar, cikti, sayac, baslik = md.splitlines(), [], 0, ""
    for i, s in enumerate(satirlar):
        hb = re.match(r"^#{2,3} [\d.]+ (.*)$", s)
        if hb:
            baslik = hb.group(1).strip()
        tablo_basi = s.startswith("|") and (i == 0 or not satirlar[i - 1].startswith("|")) \
            and i + 1 < len(satirlar) and re.match(r"^\|[\s:|-]+\|?\s*$", satirlar[i + 1])
        if tablo_basi:
            sayac += 1
            etiket = f"Tablo {bolum_no}.{sayac}"
            j = len(cikti) - 1
            while j >= 0 and not cikti[j].strip():
                j -= 1
            if j >= 0 and re.search(r"Tablo [A-Za-zÇ]*\.?[\d.]+", cikti[j]) and re.match(r"^\s*[*_]", cikti[j]):
                cikti[j] = re.sub(r"Tablo [A-Za-z]*\.?[\d.]+", etiket, cikti[j], count=1)
            else:
                temiz = re.sub(r"\s*\((K-|Z|B|Tablo)[^)]*\)\s*$", "", baslik) or varsayilan
                # tablodan önceki paragraf kalın bir cümleyle başlıyorsa ("**Anahtar = `sensor_id`.**") başlık odur:
                # aynı alt bölümdeki iki tablo aynı başlığı almaz
                k = j
                while k >= 0 and cikti[k].strip() and not cikti[k].startswith(("#", "|")):
                    k -= 1
                ilk = cikti[k + 1] if 0 <= k + 1 <= j else ""
                kalin = re.match(r"^(?:\d+\.\s+)?\*\*([^*]{3,200}?)\*\*", ilk)
                if kalin:
                    k_metin = re.sub(r"\s*\([^)]*\)", "", kalin.group(1)).strip().rstrip(".:").strip()
                    temiz = k_metin if len(k_metin) >= 12 else f"{temiz}: {k_metin}"
                cikti += ["", f"*{etiket} — {temiz}*", ""]
        cikti.append(s)
    return "\n".join(cikti)


def markdown_kur() -> str:
    harita: dict = {}
    bolum_md = []
    yapilar = parcalar_kur()
    numarali = [(no, ad, numarala(no, p, harita)) for no, ad, p in yapilar]
    for no, ad, parcalar in numarali:
        govde = "\n\n".join(gondermeleri_cevir(k, temizle(md), harita) for k, md in parcalar)
        govde = tablolari_numarala(no, govde, ad)
        bolum_md.append(f"# {no}. {ad}\n\n{govde}")
    return "\n\n".join(bolum_md)


def ekler_kur() -> str:
    b10 = oku("bolum-10.md")
    kanit = re.sub(r"^## 10\.1 .*", "## Ek.1 Ortam ve ölçüm kanıtları", bolumler(b10, ["10.1"]))
    kanit = kanit.replace("`kanit/c_pano.png`", "`kanit/c_pano.png`, `kanit/c_t1_t2_grafik_veri.txt`, `kanit/c_z11_mongo_deney.txt`")
    sozluk = re.sub(r"^## 10\.3 .*", "## Ek.2 Veri sözlüğü (`s3://ham/iot` ve `sensorler.csv`)", bolumler(b10, ["10.3"]))
    ortam = ""
    if (KANIT / "ortam.png").exists():
        ortam = ("\n![Şekil Ek.1 — Ortam doğrulama](../kanit/ortam.png)\n\n"
                 "*Şekil Ek.1 — Yerel Docker ortamı ve bileşen doğrulama çıktısı (`kanit/ortam.png`).*\n")
    kaynakca = """## Ek.3 Kaynakça
1. Apache Kafka 4.0 Documentation — KRaft, konu bölümleri, üretici `acks` ve idempotence. https://kafka.apache.org/documentation/
2. Apache Spark 3.5.3 Documentation — Structured Streaming Programming Guide (watermark, durum deposu) ve SQL Performance Tuning. https://spark.apache.org/docs/3.5.3/
3. Delta Lake 3.2.1 Documentation — ACID işlemler, `MERGE INTO`, zaman yolculuğu ve `RESTORE`. https://docs.delta.io/3.2.1/
4. MongoDB 7.0 Manual — bileşik indeksler, okuma/yazma onayı (write concern), replica set, parçalama anahtarı. https://www.mongodb.com/docs/v7.0/
5. SeaweedFS Wiki — S3 uyumlu nesne deposu ve çoğaltma ayarı. https://github.com/seaweedfs/seaweedfs/wiki
6. DuckDB 1.1 Documentation — `httpfs` ve `delta` (`delta_scan`) eklentileri. https://duckdb.org/docs/
7. 6698 Sayılı Kişisel Verilerin Korunması Kanunu, Resmî Gazete 29677, 7 Nisan 2016 (md. 3: kişisel veri tanımı).
8. BSM 461 Büyük Veriye Giriş, Dönem Projesi Ödev Yönergesi ve başlangıç kiti (Şablon 3 `iot`), 2026–2027 Güz."""
    md = "\n\n".join([kanit, ortam, tablolari_numarala("Ek", temizle(sozluk)), kaynakca])
    return "# Ekler (sayfa sınırı dışı)\n\n" + md


def kapak(commit_bilgisi: str) -> str:
    # Senaryo kartı: kart satırları ("Ad   değer") tabloya, kartın kendi uyarı paragrafı altına (metin birebir aynı)
    ham = (KANIT / "senaryo.txt").read_text(encoding="utf-8-sig").replace("\r", "").strip().splitlines()
    satir, alt = [], []
    for s in ham[1:]:
        if s.startswith("─"):
            continue
        parca = re.split(r"\s{2,}", s.strip(), maxsplit=1)
        (satir if len(parca) == 2 and not alt else alt).append(parca if len(parca) == 2 and not alt else s.strip())
    senaryo = (f"<p><strong>{ham[0]}</strong></p><table class='kart'>"
               + "".join(f"<tr><th>{a}</th><td>{d}</td></tr>" for a, d in satir)
               + f"</table><p class='kart-not'>{' '.join(alt)}</p>")
    return f"""<div class="kapak">
<h1>BSM 461 — Büyük Veriye Giriş<br>Dönem Projesi Raporu</h1>
<p class="alt-baslik">IoT sensör ağı: gerçek zamanlı anomali ve susan sensör tespiti, toplu analiz ve servis</p>
<table class="kapak-tablo">
  <tr><th>Grup kodu · şube</th><td><strong>B231210065</strong> · 1A</td></tr>
  <tr><th>Şablon</th><td>Şablon 3 — IoT sensör ağı (<code>iot</code>)</td></tr>
  <tr><th>Üyeler</th><td>
    Eren Kartal (B231210065) — Rol B: akış hattı<br>
    Ali Selman Erkan (B231210103) — Rol A: toplu işleme ve depolama<br>
    Ali Halit Örnek (B231210385) — Rol C: veri kalitesi, servis, pano</td></tr>
  <tr><th>Depo</th><td>https://github.com/MaviMakumba/BSM461_Proje_1A_B231210065</td></tr>
  <tr><th>Teslim commit kimliği</th><td>{commit_bilgisi}</td></tr>
</table>
<h3>Senaryo kartı (<code>kanit/senaryo.txt</code>)</h3>
<div class="senaryo-kutu">{senaryo}</div>
</div>
<div class="sayfa-sonu"></div>
"""


CSS = """
@page { size: A4; margin: 13mm 13mm 13mm 13mm; }
body { font-family: 'Segoe UI', Arial, sans-serif; font-size: 11pt; line-height: 1.22; color: #111827; margin: 0; }
h1 { font-size: 15pt; color: #0f172a; border-bottom: 2px solid #0284c7; padding-bottom: 3px; margin: 16px 0 7px; page-break-after: avoid; }
h2 { font-size: 12.5pt; color: #1e3a8a; margin: 12px 0 5px; page-break-after: avoid; }
h3 { font-size: 11.5pt; color: #1e293b; margin: 9px 0 4px; page-break-after: avoid; }
p, li { margin: 3px 0 4px; }
ul, ol { padding-left: 20px; margin: 3px 0 6px; }
table { width: 100%; border-collapse: collapse; margin: 4px 0 9px; font-size: 11pt; line-height: 1.25; }
th, td { border: 1px solid #cbd5e1; padding: 2px 4px; text-align: left; vertical-align: top; overflow-wrap: break-word; hyphens: manual; }
td code, th code { overflow-wrap: anywhere; }
td:first-child { min-width: 62px; }
th { background: #f1f5f9; font-weight: 700; }
code { font-family: Consolas, 'Courier New', monospace; font-size: 11pt; background: #f1f5f9; padding: 0 2px; border-radius: 3px; }
pre { font-family: Consolas, monospace; font-size: 11pt; background: #f8fafc; border: 1px solid #cbd5e1; border-radius: 4px;
      padding: 6px 8px; white-space: pre-wrap; overflow-wrap: anywhere; page-break-inside: avoid; }
img { display: block; max-width: 100%; max-height: 330px; margin: 8px auto 2px; }
img[src$=".svg"] { width: 100%; max-height: none; }
p:has(> em:only-child) { break-after: avoid; page-break-after: avoid; }
p > em:only-child { display: block; text-align: center; color: #334155; margin-bottom: 8px; }
.kapak h1 { text-align: center; font-size: 18pt; border-bottom: none; margin-top: 30px; }
.alt-baslik { text-align: center; font-size: 12.5pt; color: #334155; margin-bottom: 18px; }
.kapak-tablo th { width: 26%; }
.senaryo-kutu { background: #f0f9ff; border: 1px solid #7dd3fc; border-radius: 4px; padding: 6px 10px; }
.kart th { width: 26%; background: #e0f2fe; }
.kart-not { font-style: italic; color: #334155; }
.sayfa-sonu { page-break-after: always; }
"""


def derle(teslim: bool, cikti_dizini: Path):
    commit_bilgisi = git_bilgi(teslim)
    md = markdown_kur()
    ekler = ekler_kur()
    ext = ["tables", "fenced_code", "sane_lists"]
    govde = (kapak(commit_bilgisi) + markdown.markdown(md, extensions=ext) +
             '<div class="sayfa-sonu"></div>' + markdown.markdown(ekler, extensions=ext))
    govde = govde.replace("<h1>13. Katkı Beyanı</h1>", '<h1 style="break-before: page">13. Katkı Beyanı</h1>', 1)
    edge = Path(r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe")
    if not edge.is_file():
        edge = Path(r"C:\Program Files\Microsoft\Edge\Application\msedge.exe")
    if not edge.is_file():
        raise FileNotFoundError("Microsoft Edge bulunamadı.")

    cikti_dizini.mkdir(parents=True, exist_ok=True)
    pdf_yol = cikti_dizini / f"{AD}.pdf"
    with TemporaryDirectory(dir=cikti_dizini, ignore_cleanup_errors=True) as gecici:
        gecici_dizin = Path(gecici)
        html_yol = gecici_dizin / f"{AD}.html"
        gecici_pdf = gecici_dizin / pdf_yol.name
        html_yol.write_text(f'<!DOCTYPE html><html lang="tr"><head><meta charset="utf-8"><title>{AD}</title>'
                            f'<base href="{RAPOR.as_uri()}/"><style>{CSS}</style></head><body>{govde}</body></html>',
                            encoding="utf-8")
        subprocess.run([str(edge), "--headless=new", "--disable-gpu", "--no-pdf-header-footer",
                        f"--user-data-dir={gecici_dizin / 'edge'}", f"--print-to-pdf={gecici_pdf}",
                        html_yol.as_uri()], check=True, capture_output=True, timeout=90)

        with gecici_pdf.open("rb") as dosya:
            sayfalar = PdfReader(dosya).pages
            toplam = len(sayfalar)
            ek = next((i for i, sayfa in enumerate(sayfalar, 1)
                       if "Ekler (sayfa sınırı dışı)" in (sayfa.extract_text() or "")), None)
        if ek is None or not 1 <= ek - 1 <= 25:
            raise ValueError("Eklerin başlangıcı bulunamadı veya ana rapor 25 sayfa sınırını aşıyor.")
        ana = ek - 1
        gecici_pdf.replace(pdf_yol)
        html_yol.replace(cikti_dizini / html_yol.name)
    (cikti_dizini / f"{AD}_FINAL.md").write_text(md + "\n\n" + ekler + "\n", encoding="utf-8")
    print(f"PDF: {pdf_yol}")
    print(f"Ana rapor (kapak + 13 başlık): {ana} sayfa (sınır 25) · ekler {ek}. sayfadan · toplam {toplam}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="BSM 461 dönem projesi raporunu derler.")
    parser.add_argument("--teslim", action="store_true", help="Kapağı yerel teslim etiketinin commit kimliğiyle derler.")
    parser.add_argument("--cikti-dizini", type=Path, default=Path("rapor"), help="PDF ve taslak dosyalarının hedef dizini.")
    args = parser.parse_args()
    cikti_dizini = args.cikti_dizini.resolve()
    if args.teslim and cikti_dizini.is_relative_to(KOK):
        parser.error("Teslim PDF’si için repo dışında bir --cikti-dizini verin.")
    try:
        derle(args.teslim, cikti_dizini)
    except (OSError, ValueError, subprocess.SubprocessError) as exc:
        parser.exit(1, f"Rapor derlenemedi. {exc}\n")
