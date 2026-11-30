# -*- coding: utf-8 -*-
"""B5 yardımcı — S3'te bir klasörü say (dosya sayısı, bayt, Delta günlük sürümü) ya da sil.

Çalıştırma: docker compose exec araclar python -X utf8 is/olcum/b5_s3_klasor.py say|sil <kova> <önek/> [etiket]
"""
import sys

sys.path.insert(0, "araclar")
from ortak import s3  # noqa: E402

islem, kova, onek = sys.argv[1], sys.argv[2], sys.argv[3]
etiket = sys.argv[4] if len(sys.argv) > 4 else onek
istemci = s3()
nesneler = []
for sayfa in istemci.get_paginator("list_objects_v2").paginate(Bucket=kova, Prefix=onek):
    nesneler += sayfa.get("Contents", [])
if islem == "sil":
    for i in range(0, len(nesneler), 1000):
        istemci.delete_objects(Bucket=kova, Delete={"Objects": [{"Key": o["Key"]} for o in nesneler[i:i + 1000]]})
    print(f"silindi: s3://{kova}/{onek} · {len(nesneler)} nesne")
else:
    veri = [o for o in nesneler if o["Key"].endswith(".parquet")]
    gunluk = [o for o in nesneler if "/_delta_log/" in o["Key"] and o["Key"].endswith(".json")]
    print(f"{etiket} | parquet_dosya {len(veri)} | parquet_bayt {sum(o['Size'] for o in veri)} | "
          f"ort_dosya_bayt {sum(o['Size'] for o in veri) // max(len(veri), 1)} | delta_surum {len(gunluk)} | "
          f"toplam_nesne {len(nesneler)}")
