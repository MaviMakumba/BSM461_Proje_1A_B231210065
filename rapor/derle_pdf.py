# -*- coding: utf-8 -*-
import os
import re
import subprocess
import sys
from pathlib import Path
import markdown
from pypdf import PdfReader

KOK = Path(__file__).resolve().parent.parent
RAPOR_DIR = KOK / "rapor"
KANIT_DIR = KOK / "kanit"


def oku(yol: Path) -> str:
    return yol.read_text(encoding="utf-8").strip()


def git_bilgi():
    try:
        tag_hash = subprocess.check_output(
            ["git", "rev-parse", "--short", "teslim"], cwd=KOK, stderr=subprocess.DEVNULL
        ).decode().strip()
        etiket_durumu = f"`{tag_hash}` (`teslim` etiketi)"
    except Exception:
        head_hash = subprocess.check_output(
            ["git", "rev-parse", "--short", "HEAD"], cwd=KOK
        ).decode().strip()
        etiket_durumu = f"`{head_hash}` (güncel `main` — 11 Ara'da `git tag teslim` ile güncellenecek)"
    return etiket_durumu


def alt_bolumleri_al(metin: str, baslik_onekleri: list[str]) -> str:
    satirlar = metin.splitlines()
    secilen = []
    aktif = False
    for s in satirlar:
        if s.startswith("## "):
            aktif = any(s.startswith(p) for p in baslik_onekleri)
        if aktif:
            secilen.append(s)
    return "\n".join(secilen).strip()


def markdown_olustur() -> str:
    senaryo = oku(KANIT_DIR / "senaryo.txt")
    ozet_katki = oku(RAPOR_DIR / "ozet-ve-katki.md")
    z0 = oku(RAPOR_DIR / "z0-mimari.md")
    b01 = oku(RAPOR_DIR / "bolum-01.md")
    b02 = oku(RAPOR_DIR / "bolum-02.md")
    b03 = oku(RAPOR_DIR / "bolum-03.md")
    b04 = oku(RAPOR_DIR / "bolum-04.md")
    b05 = oku(RAPOR_DIR / "bolum-05.md")
    b06 = oku(RAPOR_DIR / "bolum-06.md")
    b07 = oku(RAPOR_DIR / "bolum-07.md")
    b08 = oku(RAPOR_DIR / "bolum-08.md")
    b09 = oku(RAPOR_DIR / "bolum-09.md")
    b10 = oku(RAPOR_DIR / "bolum-10.md")
    z11 = oku(RAPOR_DIR / "z11-kirilma-tablosu.md")

    commit_bilgi = git_bilgi()

    # Parça ayıklama (RAPOR-DUZENI.md eşlemesi)
    ozet_bolumu = alt_bolumleri_al(ozet_katki, ["## 2. Özet"])
    ozet_bolumu = re.sub(r"^## 2\. Özet\s*", "", ozet_bolumu).strip()

    katki_bolumu = alt_bolumleri_al(ozet_katki, ["## 13. Katkı beyanı"])
    katki_bolumu = re.sub(r"^## 13\. Katkı beyanı\s*", "", katki_bolumu).strip()

    z0_govde = "\n".join(
        s for s in z0.splitlines()
        if not s.startswith("# ") and not s.startswith(">")
    ).strip()
    b02_govde = re.sub(r"^# .*?\n", "", b02).strip()

    b01_govde = re.sub(r"^# .*?\n", "", b01).strip()

    b05_z2_z4 = alt_bolumleri_al(b05, ["## 5.1", "## 5.2"])
    b05_z5 = alt_bolumleri_al(b05, ["## 5.3"])
    b07_z7 = alt_bolumleri_al(b07, ["## 7.1"])
    b07_z11 = alt_bolumleri_al(b07, ["## 7.2"])

    b03_z10 = alt_bolumleri_al(b03, ["## 3.1"])
    b03_z3 = alt_bolumleri_al(b03, ["## 3.2"])
    b03_kvkk_grafik = alt_bolumleri_al(b03, ["## 3.3"])

    b06_z3 = alt_bolumleri_al(b06, ["## 6.2", "## 6.3"])
    b06_z8 = alt_bolumleri_al(b06, ["## 6.1", "## 6.4", "## 6.5", "## 6.6"])

    b08_z8 = alt_bolumleri_al(b08, ["## 8.1", "## 8.2", "## 8.4"])
    b08_z11 = alt_bolumleri_al(b08, ["## 8.3"])

    b04_govde = re.sub(r"^# .*?\n", "", b04).strip()

    z11_govde = "\n".join(
        s for s in z11.splitlines()
        if not s.startswith("# ") and not s.startswith(">")
    ).strip()

    # Z0 Tablo 3.3 ile çakışmayan ek kısıtlar (bölüm 9 madde 2-7)
    b09_ek_kisitlar = "\n".join(
        s for s in b09.splitlines()
        if not s.startswith("# ") and not s.startswith("1. **Tek Düğümlü")
    ).strip()

    b10_kanit = alt_bolumleri_al(b10, ["## 10.1"])
    b10_sozluk = alt_bolumleri_al(b10, ["## 10.3"])

    ortam_gorsel_md = ""
    if (KANIT_DIR / "ortam.png").exists():
        ortam_gorsel_md = "\n![Şekil Ek.1 — Çalışma Ortamı Doğrulama Çıktısı](../kanit/ortam.png)\n\n*Şekil Ek.1 — Yerel Docker ve bileşen doğrulama çıktısı (`kanit/ortam.png`).*\n"

    parcalar = [
        # 1. KAPAK
        f"""<div class="kapak">
<h1>BSM 461 — BÜYÜK VERİ SİSTEMLERİ<br>DÖNEM PROJESİ FİNAL RAPORU</h1>
<p class="alt-baslik">Uçtan Uca IoT Sensör Ağı Telemetri, Anomali Tespiti ve Servis Mimarisi</p>

<table class="kapak-tablo">
  <tr><th>Grup Kodu / Şube</th><td><strong>B231210065</strong> · Şube 1A (2026–2027 Güz)</td></tr>
  <tr><th>Proje Şablonu</th><td>Şablon 3 — IoT Sensör Ağı (<code>iot</code>)</td></tr>
  <tr><th>Ekip Üyeleri ve Roller</th><td>
    • <strong>Eren Kartal</strong> (<code>B231210065</code>) — Rol B: Akış Hattı (Kafka, Spark Streaming A1/A2, Z8)<br>
    • <strong>Ali Selman Erkan</strong> (<code>B231210103</code>) — Rol A: Toplu İşleme ve Depolama (Parquet, Delta, Z2/Z4/Z5/Z7)<br>
    • <strong>Ali Halit Örnek</strong> (<code>B231210385</code>) — Rol C: Veri Kalitesi, Servis Deposu, Pano ve Rapor (Z1/Z3/Z6/Z9/Z10)
  </td></tr>
  <tr><th>GitHub Deposu</th><td><code>https://github.com/MaviMakumba/BSM461_Proje_1A_B231210065</code></td></tr>
  <tr><th>Teslim Commit Kimliği</th><td>{commit_bilgi}</td></tr>
</table>

<h3>Senaryo Kartı (<code>kanit/senaryo.txt</code>)</h3>
<pre class="senaryo-kutu">{senaryo}</pre>
</div>
<div class="sayfa-sonu"></div>
""",
        # 2. ÖZET
        f"""# 2. Özet

{ozet_bolumu}
""",
        # 3. MİMARİ (Z0)
        f"""# 3. Mimari: Doldurulmuş Omurga Şeması ve Garanti Tablosu (Z0)

{b02_govde}

{z0_govde}
""",
        # 4. ÖLÇEK VE EŞİK KARARI (Z1)
        f"""# 4. Ölçek ve Eşik Kararı (Z1)

{b01_govde}
""",
        # 5. DEPOLAMA (Z2, Z4, Z7)
        f"""# 5. Depolama: Biçim, Nesne Deposu ve Tablo Biçimi (Z2, Z4, Z7)

{b05_z2_z4}

{b07_z7}
""",
        # 6. BÖLÜMLEME, ÇOĞALTMA, TUTARLILIK (Z3)
        f"""# 6. Bölümleme, Çoğaltma ve Tutarlılık (Z3)

{b03_z3}

{b06_z3}
""",
        # 7. TOPLU HAT (Z5)
        f"""# 7. Toplu Hat (Z5)

{b05_z5}

### 7.2 Toplu Temizleme ve Boyut Zenginleştirme Akışı (Bronz → Gümüş → Altın)
Toplu işleme hattı üç aşamada yürütülür: (1) `s3a://ham/iot/*/*.jsonl` ham günlüklerinden tam tekrarların (`dropDuplicates`) ve fiziksel sınır dışı kayıtların ayrıştırılması (`is/z10_temizle.py`, `36,97 sn`), (2) temiz `2.987.912` kaydın `sensorler.csv` boyut tablosuyla `BroadcastHashJoin` üzerinden zenginleştirilerek `tarih` bölümlemeli Parquet biçiminde `s3a://islenmis/iot/temiz` katmanına yazılması ve (3) `iot_esik` (`504` satır), `iot_t1` (`168` bölge×saat özeti) ve `iot_t2` (`39` model×yıl özeti) analitik tablolarının Delta Lake biçiminde üretilerek servis katmanına aktarılması.
""",
        # 8. AKIŞ HATTI (Z8)
        f"""# 8. Akış Hattı (Z8)

{b06_z8}

{b08_z8}
""",
        # 9. SERVİS DEPOSU VE ARAMA / PANO (Z6, Z9)
        f"""# 9. Servis Deposu ve Arama / Pano (Z6, Z9)

{b04_govde}

![Şekil 9.1 — Canlı İzleme Panosu Arayüzü](../kanit/c_pano.png)

*Şekil 9.1 — `servis/pano_api.py` (`http://localhost:8000`) üzerinde MongoDB toplu özetleri ile canlı A1/A2 Delta akış rozetlerinin görünümü (`kanit/c_pano.png`).*
""",
        # 10. VERİ KALİTESİ VE BULGULAR (Z10)
        f"""# 10. Veri Kalitesi ve Bulgular: KVKK Notu, Kirli Veri ve Grafikler (Z10)

{b03_z10}

{b03_kvkk_grafik}

![Şekil 10.1 — T1 Gün İçinde Bölgelere Göre Ortalama Sıcaklık Değişimi](../kanit/c_t1_grafik.png)

*Şekil 10.1 — T1 analizi: Yedi bölgede gün içi ortalama sıcaklık eğrisi gece 00:00–01:00 UTC'de en düşük (Doğu Anadolu 7,1 °C), öğle 12:00–13:00 UTC'de en yüksek (Akdeniz 33,4 °C) seviyeye ulaşmaktadır.*

![Şekil 10.2 — T2 Sensör Modeli ve Kurulum Yılına Göre Anomali Dağılımı](../kanit/c_t2_grafik.png)

*Şekil 10.2 — T2 analizi: `TX-200` modelinin 2020 (%1,45) ve 2022 (%1,21) kurulum serilerinde anomali oranı yoğunlaşırken diğer modeller %0,17–%0,32 bandında kalmaktadır.*
""",
        # 11. BU SİSTEM NEREDE KIRILIR? (Z11)
        f"""# 11. Bu Sistem Nerede Kırılır? (Z11)

{z11_govde}

{b07_z11}

{b08_z11}

### 11.4 Ek Mimari Kısıtlar ve Bilinçli Sadeleştirmeler
{b09_ek_kisitlar}
""",
        # 12. YAPAY ZEKÂ KULLANIM BEYANI (Z12)
        f"""# 12. Yapay Zekâ Kullanım Beyanı (Z12)

Bu projede ekip üyeleri; ortam yapılandırma sorunlarının teşhisi, ölçüm/deney betiklerinin iskelet oluşturulması, otomatik kod/tutarlılık incelemesi ve rapor düzenlemesi aşamalarında üretken yapay zekâ araçlarından (**Claude Code / Opus** ve **Gemini**) yararlanmıştır.

- **Rol A (Ali Selman Erkan):** `Z2` format/kodek, `Z4` compaction, `Z5` Spark optimizasyonu ve `Z7/Z11` Delta dayanıklılık deneylerinin betik taslakları ile rapor bölüm 5–7 düzenlemelerinde YZ desteği kullanmış; tüm deneyleri yerel kümede çalıştırıp Spark UI görüntüleri ve `kanit/olcum/A.csv` ölçümleriyle doğrulamıştır.
- **Rol B (Eren Kartal):** Kafka konu/üretici ayarları (`K-04..K-07`), `A1`/`A2` akış işleri (`K-08..K-14`), `Z11` kesinti/tepe yük deneyleri (`K-17..K-19`) ve ekran kaydı otomasyonunda Claude Code kullanmış; mimari eşik seçimlerini ölçüm sonuçlarına göre bizzat belirlemiş ve yardımcı çıktılarda saptanan hesaplama hatalarını kanıt dosyaları üzerinden düzeltmiştir.
- **Rol C (Ali Halit Örnek):** `docker-compose.yml` S3 sağlık kontrolü düzeltmesi, `Z1` ölçek hesabı, `Z10` Spark temizleme/karantina hattı, `Z3` sıcak nokta ölçümü, `Z6` MongoDB servis deposu, `pano_api.py` canlı Delta arayüzü ve rapor birleştirmesinde Gemini kullanmış; tüm sayısal çıktıları `kanit/c_*.txt` dosyalarıyla doğrulamıştır.

Üretilen tüm kodlar, mimari kararlar ve deneysel bulgular ekip üyeleri tarafından çalıştırılarak doğrulanmış olup nihai bilimsel ve teknik sorumluluk ekibe aittir. Ayrıntılı tarih-araç-adım dökümleri `rapor/yz-gunlugu-A.md`, `rapor/yz-gunlugu-B.md` ve `rapor/yz-gunlugu-C.md` dosyalarında yer almaktadır.
""",
        # 13. KATKI BEYANI VE KAYNAKÇA
        f"""# 13. Katkı Beyanı

{katki_bolumu}

## Kaynakça
1. **Apache Kafka 4.0 Documentation:** *KRaft Mode, Topic Partitions, Producer `acks=all` & Idempotence*, `https://kafka.apache.org/documentation/`
2. **Apache Spark 3.5.3 Documentation:** *Structured Streaming Programming Guide, Watermarking, State Store & SQL Performance Tuning*, `https://spark.apache.org/docs/3.5.3/`
3. **Delta Lake 3.2.1 Documentation:** *ACID Transactions, `MERGE INTO`, Time Travel & `RESTORE`*, `https://docs.delta.io/3.2.1/`
4. **MongoDB 7.0 Manual:** *Compound Indexes, Read/Write Concerns & Replica Set Architecture*, `https://www.mongodb.com/docs/v7.0/`
5. **SeaweedFS Documentation:** *S3 Compatible Object Storage & Replication Configuration*, `https://github.com/seaweedfs/seaweedfs/wiki`
6. **DuckDB 1.1.3 Documentation:** *`httpfs` and `delta` (`delta_scan`) Extensions*, `https://duckdb.org/docs/`
7. **6698 Sayılı Kişisel Verilerin Korunması Kanunu (KVKK):** *Resmî Gazete, Sayı: 29677, 7 Nisan 2016.*
8. **BSM 461 Proje Kiti ve Senaryo Kartı:** *Sakarya Üniversitesi Bilgisayar Mühendisliği Bölümü, Şablon 3 (`iot`), Grup `B231210065`.*
<div class="sayfa-sonu"></div>
""",
        # EKLER (25 SAYFA SINIRI DIŞI)
        f"""# Ekler (Sayfa Sınırı Dışı)

{b10_kanit}
{ortam_gorsel_md}
{b10_sozluk}
"""
    ]
    return "\n\n".join(parcalar)


def derle():
    md_metin = markdown_olustur()
    md_yol = RAPOR_DIR / "BSM461_Proje_1A_B231210065_FINAL.md"
    html_yol = RAPOR_DIR / "BSM461_Proje_1A_B231210065.html"
    pdf_rapor_yol = RAPOR_DIR / "BSM461_Proje_1A_B231210065.pdf"
    pdf_kok_yol = KOK / "BSM461_Proje_1A_B231210065.pdf"

    md_yol.write_text(md_metin, encoding="utf-8")

    govde_html = markdown.markdown(
        md_metin,
        extensions=["tables", "fenced_code", "sane_lists"]
    )

    tam_html = f"""<!DOCTYPE html>
<html lang="tr">
<head>
<meta charset="utf-8">
<title>BSM 461 Proje Final Raporu — B231210065</title>
<style>
  @page {{
    size: A4;
    margin: 14mm 14mm 15mm 14mm;
  }}
  body {{
    font-family: 'Segoe UI', Arial, sans-serif;
    font-size: 11pt;
    line-height: 1.36;
    color: #111827;
    margin: 0;
    padding: 0;
  }}
  h1 {{
    font-size: 15pt;
    color: #0f172a;
    border-bottom: 2px solid #0284c7;
    padding-bottom: 3px;
    margin-top: 14px;
    margin-bottom: 7px;
    page-break-after: avoid;
  }}
  h2 {{
    font-size: 12.5pt;
    color: #1e3a8a;
    margin-top: 11px;
    margin-bottom: 5px;
    page-break-after: avoid;
  }}
  h3 {{
    font-size: 11.2pt;
    color: #1e293b;
    margin-top: 9px;
    margin-bottom: 4px;
    page-break-after: avoid;
  }}
  p, li {{
    margin-top: 3px;
    margin-bottom: 4px;
  }}
  ul, ol {{
    padding-left: 20px;
    margin-top: 3px;
    margin-bottom: 6px;
  }}
  table {{
    width: 100%;
    border-collapse: collapse;
    margin: 7px 0 9px 0;
    font-size: 9.2pt;
    line-height: 1.25;
  }}
  th, td {{
    border: 1px solid #cbd5e1;
    padding: 4px 6px;
    text-align: left;
    vertical-align: top;
  }}
  th {{
    background-color: #f1f5f9;
    font-weight: 700;
    color: #0f172a;
  }}
  tr:nth-child(even) td {{
    background-color: #f8fafc;
  }}
  code {{
    font-family: Consolas, 'Courier New', monospace;
    font-size: 9.2pt;
    background-color: #f1f5f9;
    padding: 1px 3px;
    border-radius: 3px;
  }}
  pre {{
    font-family: Consolas, 'Courier New', monospace;
    font-size: 8.4pt;
    line-height: 1.24;
    background-color: #f8fafc;
    border: 1px solid #cbd5e1;
    border-radius: 4px;
    padding: 7px 9px;
    white-space: pre-wrap;
    page-break-inside: avoid;
  }}
  img {{
    max-width: 94%;
    max-height: 250px;
    display: block;
    margin: 7px auto 3px auto;
    border: 1px solid #cbd5e1;
    border-radius: 4px;
  }}
  img + p em, p > em:only-child {{
    display: block;
    text-align: center;
    font-size: 9.5pt;
    color: #334155;
    margin-bottom: 8px;
  }}
  .kapak h1 {{
    text-align: center;
    font-size: 17pt;
    border-bottom: none;
    margin-top: 18px;
  }}
  .alt-baslik {{
    text-align: center;
    font-size: 12pt;
    color: #334155;
    margin-bottom: 16px;
  }}
  .kapak-tablo {{
    font-size: 10.5pt;
    margin-bottom: 14px;
  }}
  .kapak-tablo th {{
    width: 28%;
  }}
  .senaryo-kutu {{
    font-size: 8.8pt;
    background-color: #f0f9ff;
    border-color: #7dd3fc;
  }}
  .sayfa-sonu {{
    page-break-after: always;
  }}
</style>
</head>
<body>
{govde_html}
</body>
</html>
"""
    html_yol.write_text(tam_html, encoding="utf-8")

    edge = r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe"
    if not os.path.exists(edge):
        edge = r"C:\Program Files\Microsoft\Edge\Application\msedge.exe"

    subprocess.run(
        [
            edge,
            "--headless=new",
            "--disable-gpu",
            "--no-pdf-header-footer",
            f"--print-to-pdf={pdf_rapor_yol}",
            html_yol.as_uri(),
        ],
        check=True,
    )
    pdf_kok_yol.write_bytes(pdf_rapor_yol.read_bytes())

    okuyucu = PdfReader(str(pdf_rapor_yol))
    toplam_sayfa = len(okuyucu.pages)
    ek_baslangic = None
    for idx, sayfa in enumerate(okuyucu.pages, start=1):
        metin = sayfa.extract_text() or ""
        if "Ekler (Sayfa Sınırı Dışı)" in metin:
            ek_baslangic = idx
            break

    ana_govde_sayfa = (ek_baslangic - 1) if ek_baslangic else toplam_sayfa
    print(f"PDF derlendi: {pdf_kok_yol}")
    print(f"Ana rapor sayfa sayısı (Kapak + 13 Başlık, sınır <= 25): {ana_govde_sayfa} sayfa")
    print(f"Ekler başlangıcı: Sayfa {ek_baslangic} · Toplam PDF sayfası: {toplam_sayfa}")


if __name__ == "__main__":
    derle()
