# -*- coding: utf-8 -*-
"""Kafka konusunu kararlarımıza göre (yeniden) kurar — K-05 (3 bölüm), yönerge Adım 11.1.

Çalıştırma:  docker compose exec araclar python is/akis/konu_hazirla.py
             docker compose exec araclar python is/akis/konu_hazirla.py --sil-checkpoint   (deney öncesi, K-04)

- Konu varsa SİLER ve yeniden oluşturur → içindeki bütün mesajlar gider (deneylerin temiz başlaması için; K-04 earliest).
- Bölüm: 3 (K-05) · replika: 1 (kitte tek Kafka düğümü; üretimde 3 olmalı — Z0 garanti tablosu).
- --sil-checkpoint: akış işlerinin S3'teki checkpoint klasörünü de siler (s3a://islenmis/_checkpoint/iot/) ve A2'nin hafızası olan
  s3a://tablolar/akis_iot_a2 tablosunu da siler (B7: konu sıfırlanınca eski son_gorulme kalırsa ilk yığında toplu yanlış alarm çıkar).
  akis_iot_a1 (geçmiş) silinmez.
- --zaman-tipi LogAppendTime (B8): mesajın Kafka zaman damgasını Kafka yazınca basar (gerçek varış anı). Varsayılan CreateTime'da damgayı
  üretici produce() anında basar → üreticinin yerel kuyruğunda bekleyen mesaj (Kafka kesintisi) "zamanında gelmiş" görünür.
"""
import argparse
import sys
import time

from confluent_kafka.admin import AdminClient, NewTopic

sys.path.insert(0, "araclar")
from ortak import KAFKA, s3  # noqa: E402  (kitin ortak ayarları: Kafka adresi, S3 istemcisi)

ap = argparse.ArgumentParser()
ap.add_argument("--konu", default="sensorler")
ap.add_argument("--bolum", type=int, default=3, help="K-05")
ap.add_argument("--replika", type=int, default=1)
ap.add_argument("--sil-checkpoint", action="store_true")
ap.add_argument("--zaman-tipi", default="CreateTime", choices=["CreateTime", "LogAppendTime"], help="B8: mesaj zaman damgası türü")
a = ap.parse_args()

yonetici = AdminClient({"bootstrap.servers": KAFKA})

if a.konu in yonetici.list_topics(timeout=10).topics:
    yonetici.delete_topics([a.konu])[a.konu].result()
    for _ in range(30):  # silme eşzamansız; konu listeden düşene kadar bekle
        if a.konu not in yonetici.list_topics(timeout=10).topics:
            break
        time.sleep(1)
    print(f"✓ '{a.konu}' silindi")

yonetici.create_topics([NewTopic(a.konu, num_partitions=a.bolum, replication_factor=a.replika,
                                 config={"message.timestamp.type": a.zaman_tipi})])[a.konu].result()
for _ in range(30):  # oluşturma da eşzamansız; bölüm bilgisi gelene kadar bekle
    bilgi = yonetici.list_topics(a.konu, timeout=10).topics[a.konu]
    if len(bilgi.partitions) == a.bolum:
        break
    time.sleep(1)
print(f"✓ '{a.konu}' oluşturuldu · bölüm={len(bilgi.partitions)} · replika={len(bilgi.partitions[0].replicas)} · zaman={a.zaman_tipi}")

if a.sil_checkpoint:
    istemci = s3()
    silinen = 0
    for sayfa in istemci.get_paginator("list_objects_v2").paginate(Bucket="islenmis", Prefix="_checkpoint/iot/"):
        anahtarlar = [{"Key": o["Key"]} for o in sayfa.get("Contents", [])]
        if anahtarlar:
            istemci.delete_objects(Bucket="islenmis", Delete={"Objects": anahtarlar})
            silinen += len(anahtarlar)
    print(f"✓ checkpoint temizlendi (s3://islenmis/_checkpoint/iot/, {silinen} nesne)")
    silinen = 0                      # A2'nin hafızası: konu yeni başlıyorsa eski son_gorulme anlamsız
    for sayfa in istemci.get_paginator("list_objects_v2").paginate(Bucket="tablolar", Prefix="akis_iot_a2/"):
        anahtarlar = [{"Key": o["Key"]} for o in sayfa.get("Contents", [])]
        if anahtarlar:
            istemci.delete_objects(Bucket="tablolar", Delete={"Objects": anahtarlar})
            silinen += len(anahtarlar)
    print(f"✓ A2 tablosu temizlendi (s3://tablolar/akis_iot_a2/, {silinen} nesne)")
