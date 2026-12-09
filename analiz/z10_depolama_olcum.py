"""Z10 ham/temiz katman karşılaştırması. Docker Compose araclar servisinde çalıştırılır."""
import sys
import time
from pathlib import Path
from urllib.parse import urlsplit

import duckdb

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "araclar"))
from ortak import S3_ADRES, S3_ANAHTAR, S3_GIZLI, s3


def nesne_boyutlari(sayfalayici, kova: str, onek: str, uzanti: str) -> tuple[int, int]:
    boyut = dosya_sayisi = 0
    for sayfa in sayfalayici.paginate(Bucket=kova, Prefix=onek):
        for nesne in sayfa.get("Contents", []):
            if nesne["Key"].endswith(uzanti):
                boyut += nesne["Size"]
                dosya_sayisi += 1
    if not boyut:
        raise ValueError(f"s3://{kova}/{onek} altında ölçülebilir {uzanti} dosyası bulunamadı.")
    return boyut, dosya_sayisi


def sayim_olc(baglanti, sorgu: str) -> tuple[int, float]:
    baslangic = time.perf_counter()
    satir = baglanti.execute(sorgu).fetchone()
    return satir[0], time.perf_counter() - baslangic


def main() -> None:
    sayfalayici = s3().get_paginator("list_objects_v2")
    ham_bayt, ham_dosya = nesne_boyutlari(sayfalayici, "ham", "iot/", ".jsonl")
    temiz_bayt, temiz_dosya = nesne_boyutlari(sayfalayici, "islenmis", "iot/temiz/", ".parquet")
    adres = urlsplit(S3_ADRES)
    with duckdb.connect() as baglanti:
        baglanti.execute("LOAD httpfs")
        baglanti.execute("SET s3_endpoint = ?", [adres.netloc])
        baglanti.execute("SET s3_access_key_id = ?", [S3_ANAHTAR])
        baglanti.execute("SET s3_secret_access_key = ?", [S3_GIZLI])
        baglanti.execute("SET s3_url_style = 'path'")
        baglanti.execute("SET s3_use_ssl = ?", [adres.scheme == "https"])
        ham_satir, ham_sure = sayim_olc(baglanti, "SELECT COUNT(*) FROM read_json_auto('s3://ham/iot/*/*.jsonl')")
        temiz_satir, temiz_sure = sayim_olc(baglanti, "SELECT COUNT(*) FROM read_parquet('s3://islenmis/iot/temiz/*/*.parquet')")

    print("Z10 — Ham JSONL ve temiz/zenginleştirilmiş Parquet katmanları")
    print(f"Ham JSONL: {ham_dosya} dosya, {ham_bayt / 2**20:.2f} MiB, {ham_satir:,} satır, DuckDB COUNT(*) {ham_sure:.2f} s")
    print(f"Temiz Parquet: {temiz_dosya} dosya, {temiz_bayt / 2**20:.2f} MiB, {temiz_satir:,} satır, DuckDB COUNT(*) {temiz_sure:.2f} s")
    print(f"Katmanlar arası boyut azalması: %{100 * (1 - temiz_bayt / ham_bayt):.1f}")


if __name__ == "__main__":
    main()
