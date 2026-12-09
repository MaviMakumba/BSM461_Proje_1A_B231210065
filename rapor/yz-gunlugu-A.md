# YZ kullanım günlüğü — A (Ali Selman Erkan)

Biçim: `tarih · araç · adım/bileşen · ne için · çıktının ne kadarı kullanıldı`

| Tarih | Araç | Adım / bileşen | Ne için | Ne kadarı kullanıldı |
|---|---|---|---|---|
| 2026-11-23 / 24 | YZ Asistanı | Faz 0 / K-15 / Z2 | Ortam doğrulama, K-15 veri kontrolü ve ilk format/satır ölçümleri | Betik ve kanıt çıktıları üretilip doğrulandı |
| 2026-11-28 | YZ Asistanı | Z5 Ortak Tablolar | `iot_esik`, `iot_t1`, `iot_t2` Delta tablolarının üretimi ve doğrulama kanıtları | Kod ve doğrulama kanıtları üretilip `rol-a` dalına alındı |
| 2026-12-02 | YZ Asistanı | Z2 / Z4 | K-15 3 tekrarlı codec ölçümü (`is/z2_olcum.py`) ve `280 -> 14` compaction ölçümü (`is/z4_compaction.py`) | Betikler ve `kanit/olcum/A.csv` güncellemeleri doğrudan kullanıldı |
| 2026-12-02 | YZ Asistanı | Z5 Optimizasyon | `local[8]`/`4g` heap ile `baz_sortmerge_200`, `varsayilan_spark`, `optimize_rol_a` ölçümleri ve `explain` planları | Ölçümler, planlar ve `111205`/`111226` Spark UI görselleri kanıta eklendi |
| 2026-12-02 / 03 | YZ Asistanı | Z7 / Z11 / Doküman | Delta Time Travel & `SIGKILL` kesilen yazma, SeaweedFS S3 kesinti/toparlanma deneyi ve Rol A dokümanları | Deney kodları, kanıtlar ve not/rapor taslakları oluşturuldu |
| 2026-12-07 | YZ Asistanı | Rapor İskeleti | Bölüm 5 ve 7 taslağının `rapor/bolum-05.md` ve `rapor/bolum-07.md` dosyalarına aktarılması ve başlık hizalaması | Birebir aktarıldı ve doğrulandı |
| 2026-12-08 | OpenAI Codex | Z11, kanıt ve teslim kontrolü | Yönerge ile depo karşılaştırması, Z11 tekrar betiği, README ve kapak derleyicisi | İnceleme ve düzeltmeler ayrı patch olarak hazırlandı |
