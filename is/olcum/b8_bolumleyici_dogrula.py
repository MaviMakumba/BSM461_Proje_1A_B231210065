# -*- coding: utf-8 -*-
"""B8 — K-06 notu doğrulaması: aynı anahtar Python (librdkafka) ve Java istemcisinde neden farklı bölüme düşüyor?
Kafka'daki gerçek mesajlardan (anahtar → bölüm) örnek okunur; iki bölümleyicinin formülüyle karşılaştırılır:
  librdkafka varsayılanı 'consistent_random' : crc32(anahtar) % bölüm  (anahtarlı mesajda)
  Java varsayılanı (DefaultPartitioner)       : (murmur2(anahtar) & 0x7fffffff) % bölüm
Çalıştırma: docker compose exec -T araclar python -X utf8 is/olcum/b8_bolumleyici_dogrula.py > kanit/b8/bolumleyici-dogrulama.txt
"""
import sys
import zlib
from datetime import datetime

from confluent_kafka import Consumer, TopicPartition

sys.path.insert(0, "araclar")
from ortak import KAFKA  # noqa: E402


def murmur2(data: bytes) -> int:      # Kafka Java istemcisindeki Utils.murmur2'nin birebir karşılığı
    length = len(data)
    seed, m, r = 0x9747B28C, 0x5BD1E995, 24
    h = (seed ^ length) & 0xFFFFFFFF
    for i in range(length // 4):
        k = int.from_bytes(data[i * 4:i * 4 + 4], "little")
        k = (k * m) & 0xFFFFFFFF
        k ^= k >> r
        k = (k * m) & 0xFFFFFFFF
        h = (h * m) & 0xFFFFFFFF
        h ^= k
    kalan = length % 4
    son = data[length - kalan:]
    if kalan == 3:
        h ^= son[2] << 16
    if kalan >= 2:
        h ^= son[1] << 8
    if kalan >= 1:
        h ^= son[0]
        h = (h * m) & 0xFFFFFFFF
    h ^= h >> 13
    h = (h * m) & 0xFFFFFFFF
    h ^= h >> 15
    return h


konu = "sensorler"
c = Consumer({"bootstrap.servers": KAFKA, "group.id": f"b8-bolum-{datetime.now().timestamp()}", "enable.auto.commit": False})
bolumler = c.list_topics(konu, timeout=10).topics[konu].partitions
n = len(bolumler)
c.assign([TopicPartition(konu, p, 0) for p in bolumler])
esle = {}
for _ in range(60):
    for msg in c.consume(2000, timeout=2):
        if msg.error() or not msg.key():
            continue
        esle.setdefault(msg.key(), set()).add(msg.partition())
    if len(esle) >= 200:
        break
c.close()
crc = sum(1 for k, p in esle.items() if p == {zlib.crc32(k) % n})
mur = sum(1 for k, p in esle.items() if p == {(murmur2(k) & 0x7FFFFFFF) % n})
coklu = sum(1 for p in esle.values() if len(p) > 1)
print(f"# B8 — bölümleyici doğrulaması · konu {konu} · {n} bölüm · {len(esle)} ayrı anahtar (Python üreticisinin yazdığı mesajlar)")
print(f"birden çok bölüme düşen anahtar: {coklu}")
print(f"crc32 % {n} (librdkafka consistent_random) ile uyan: {crc} / {len(esle)}")
print(f"murmur2 % {n} (Java DefaultPartitioner) ile uyan  : {mur} / {len(esle)}")
print(f"iki formülün aynı bölümü verdiği anahtar: {sum(1 for k in esle if zlib.crc32(k) % n == (murmur2(k) & 0x7FFFFFFF) % n)} / {len(esle)}")
