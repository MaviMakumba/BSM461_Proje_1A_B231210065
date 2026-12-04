# -*- coding: utf-8 -*-
"""B8 tanı — Spark içinden S3A dosya işlemlerinin süresi (durum deposunun her yığında yaptığı işlemler: oluştur+yaz, yeniden adlandır,
var mı, listele, sil). Çalıştırma: docker compose exec -T spark spark-submit [--conf spark.hadoop.fs.s3a.directory.marker.retention=keep]
is/olcum/b8_s3a_tani.py <etiket>"""
import sys
import time

from pyspark.sql import SparkSession

sp = SparkSession.builder.getOrCreate()
jvm = sp._jvm
conf = sp._jsc.hadoopConfiguration()
kok = jvm.org.apache.hadoop.fs.Path(f"s3a://islenmis/_checkpoint/_b8/s3a-tani-{sys.argv[1]}/a/b/c")
fs = kok.getFileSystem(conf)
fs.mkdirs(kok)
sure = {}


def olc(ad, f):
    t = time.time()
    f()
    sure.setdefault(ad, []).append((time.time() - t) * 1000)


for i in range(10):
    p = jvm.org.apache.hadoop.fs.Path(kok, f"{i}.tmp")
    q = jvm.org.apache.hadoop.fs.Path(kok, f"{i}.delta")
    def yaz():
        o = fs.create(p, True)
        o.write(bytearray(b"x" * 2000))
        o.close()
    olc("create+write+close", yaz)
    olc("rename", lambda: fs.rename(p, q))
    olc("exists", lambda: fs.exists(q))
    olc("listStatus", lambda: fs.listStatus(kok))
    olc("delete", lambda: fs.delete(q, False))
from concurrent.futures import ThreadPoolExecutor  # noqa: E402


def paralel(j):                      # durum deposu gibi: 8 bölüm aynı anda, kardeş klasörlerde (ortak üst klasörler)
    d = jvm.org.apache.hadoop.fs.Path(kok, f"bolum{j}")
    t0 = time.time()
    for i in range(5):
        p = jvm.org.apache.hadoop.fs.Path(d, f"{i}.tmp")
        o = fs.create(p, True)
        o.write(bytearray(b"x" * 2000))
        o.close()
        fs.rename(p, jvm.org.apache.hadoop.fs.Path(d, f"{i}.delta"))
    return (time.time() - t0) * 1000 / 5


t = time.time()
with ThreadPoolExecutor(8) as h:
    her = list(h.map(paralel, range(8)))
print(f"paralel 8 × 5 (create+rename): duvar {(time.time() - t) * 1000:.0f} ms · iş başına ort {sum(her) / 8:.0f} ms · en kötü {max(her):.0f} ms")
print(f"## {sys.argv[1]} · marker.retention={conf.get('fs.s3a.directory.marker.retention')}")
for ad, v in sure.items():
    v = sorted(v)
    print(f"{ad:20s} medyan {v[len(v) // 2]:7.0f} ms · en çok {v[-1]:7.0f} ms")
fs.delete(jvm.org.apache.hadoop.fs.Path(f"s3a://islenmis/_checkpoint/_b8/s3a-tani-{sys.argv[1]}"), True)
