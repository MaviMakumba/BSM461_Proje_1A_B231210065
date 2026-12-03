#!/usr/bin/env bash
# B7 / K-14 — Teslim garantisi: A1 koşu ortasında kill -9 ile öldürülüp AYNI checkpoint'ten yeniden başlatılınca tabloda kayıp / çift sayım
# var mı? Kesintisiz kontrol koşusu ile satır satır karşılaştırılır.
# Kullanım (Git Bash, repo kökünde):  bash is/olcum/b7_k14_deneyi.sh <etiket> [kosular="merge-kontrol,merge-oldur,append-kontrol,append-oldur,appendyok-oldur"]
#                                      KAYIT_VAR=1 → konu sıfırlanmaz, Kafka'daki kayıt yeniden kullanılır (aynı etiketle ikinci deneme)
# Düzen (Eren, 3 Ara):
#   1. Kayıt: konu sıfırlanır → üretici --hiz 2000 (~12 dk) + 2 atak × 10 sensör (B3 enjeksiyonu) → Kafka'da SABİT bir kayıt.
#   2. Her koşu bu kaydı YENİDEN OYNATIR (--oynat-hiz 2000 → yığın = 60.000 mesaj, canlıdaki 30 s'lik tablo yığını): üç sorgu birlikte
#      (alarm = konsol uyarısı, alarm_tablo + sayim = tabloya yazan). Yığın sınırları her koşuda aynı → tablolar birebir karşılaştırılabilir.
#      Checkpoint S3'te (gerçek işteki gibi), koşu başına ayrı; tablo s3a://tablolar/_b7_<etiket>_<koşu>.
#   3. "-oldur" koşularında 3 × kill -9 (JVM + Python sürücüsü):
#        ö1 rastgele an (ilk 2 tablo yazmasından sonra 0–15 s) · ö2 tablo yazması SÜRERKEN ("✎ yazma başladı"dan 0,3 s sonra) ·
#        ö3 tablo yazması BİTTİ, checkpoint işlenmeden (--oldur-yazinca kancası; en kötü an: yığın yeniden gelir)
#      her öldürmeden sonra aynı komutla yeniden başlatılır; son başlatma kayıt bitene kadar koşar.
#   Koşular: merge-* (gerçek sink) · append-* (txnAppId/txnVersion korumalı append) · appendyok-* (korumasız append = karşıt deney).
# Analiz: is/olcum/b7_k14_analiz.py → kanit/b7/k14-sonuc-<etiket>.txt
# Not (k14a): öldürme işaretleri a1 günlüğüne değil deney günlüğüne yazılır — Windows'ta docker exec aynı dosyada bash'in satırını eziyor.
set -u
cd "$(dirname "$0")/../.."
ET=$1; KOSULAR=${2:-"merge-kontrol,merge-oldur,append-kontrol,append-oldur,appendyok-oldur"}
export MSYS_NO_PATHCONV=1
mkdir -p kanit/b7
LOG="kanit/b7/k14-$ET-deney.log"
RANDOM=461                                         # rastgele öldürme anları tekrarlanabilir olsun
not() { echo "[$ET] $(date -u +%H:%M:%S) $*" | tee -a "$LOG"; }

# ── 1. Kayıt ─────────────────────────────────────────────────────────────────────────────────────────────────
if [ "${KAYIT_VAR:-0}" != 1 ]; then
  not "konu sıfırlanıyor (checkpoint'lere dokunulmaz; B7 kendi checkpoint'lerini kullanır)"
  docker compose exec -T araclar python is/akis/konu_hazirla.py > /dev/null
  SIMDI=$(date +%s); P0=$(( SIMDI / 600 * 600 )); OFS=$(( SIMDI - P0 ))
  if [ $(( OFS + 90 )) -lt 560 ]; then ILK=$P0; K1=$(( OFS + 60 )); else ILK=$(( P0 + 600 )); K1=$(( OFS + 60 - 600 )); [ $K1 -lt 5 ] && K1=5; fi
  KONUM="$K1,5"                                    # atak 1: ILK + K1 · atak 2: bir sonraki 10 dk penceresinin 5. saniyesi
  BITIS=$(( ILK + 600 + 5 + 30 + 60 ))
  not "kayıt başlıyor · atak pencereleri $(date -u -d @$ILK +%H:%M) (+$K1 s) ve $(date -u -d @$((ILK+600)) +%H:%M) (+5 s) · bitiş $(date -u -d @$BITIS +%H:%M:%S)"
  docker compose exec -T araclar python araclar/uretici.py --grup B231210065 --sablon iot --hiz 2000 --sure $(( BITIS - SIMDI )) \
    > "kanit/b7/uretici-$ET.log" 2>&1 &
  UP=$!
  docker compose exec -T araclar python -X utf8 is/olcum/b3_ariza_enjeksiyonu.py --ilk-pencere "$ILK" --konumlar "$KONUM" \
    --atak-sure 30 --etiket "$ET" --kayit kanit/b7/enjeksiyon-ataklar.csv > "kanit/b7/enjeksiyon-$ET.log" 2>&1
  wait "$UP"
  not "kayıt bitti · $(grep -o 'toplam [0-9.]*' "kanit/b7/uretici-$ET.log") · $(grep -c '✓ atak' "kanit/b7/enjeksiyon-$ET.log") atak"
fi

# ── 2. Koşular ───────────────────────────────────────────────────────────────────────────────────────────────
oldur() {   # kill -9: a1_anomali.py'yi taşıyan bütün süreçler (JVM + Python). [i] → bu komutun kendisi eşleşmez.
  docker compose exec -T spark bash -c 'for p in /proc/[0-9]*; do
      if tr "\0" " " < $p/cmdline 2>/dev/null | grep -q "a1_anomal[i].py"; then kill -9 ${p#/proc/} 2>/dev/null; fi; done'
}
kac() { grep -c "$1" "$2" 2>/dev/null || true; }

kos() {   # $1 = koşu adı (merge-kontrol, append-oldur, appendyok-oldur …)
  local ad=$1 sink=${1%%-*} tur=${1#*-}
  local tablo="s3a://tablolar/_b7_${ET}_${ad//-/_}" chk="s3a://islenmis/_checkpoint/_b7/$ET-$ad/a1"
  local alog="kanit/b7/a1-$ET-$ad.log" isaret="kanit/b7/.oldu-$ET-$ad"
  local ek=(--sink merge)
  [ "$sink" = append ] && ek=(--sink append)
  [ "$sink" = appendyok ] && ek=(--sink append --append-koruma yok)
  docker compose exec -T araclar python -X utf8 is/olcum/b5_s3_klasor.py sil tablolar "_b7_${ET}_${ad//-/_}/" > /dev/null
  docker compose exec -T araclar python -X utf8 is/olcum/b5_s3_klasor.py sil islenmis "_checkpoint/_b7/$ET-$ad/" > /dev/null
  rm -f "$alog" "$isaret"
  baslat() {   # $@ = ek argümanlar
    echo "↻ başlatma t=$(date +%s.%N | cut -c1-14) $*" >> "$alog"
    docker compose exec -T spark spark-submit is/akis/a1_anomali.py --mod oran --oynat-hiz 2000 --oynat-sorgu hepsi "${ek[@]}" \
      --tablo "$tablo" --checkpoint "$chk" --etiket "$ET-$ad" --uyari-kayit kanit/b7/uyarilar.csv "$@" >> "$alog" 2>&1 &
    AP=$!
  }
  bekle_satir() {   # $1 = desen, $2 = en az kaç satır; süreç ölürse dön
    while [ "$(kac "$1" "$alog")" -lt "$2" ]; do kill -0 "$AP" 2>/dev/null || return 1; sleep 0.2; done
  }
  local t0; t0=$(date +%s)
  if [ "$tur" = kontrol ]; then
    baslat; wait "$AP"
  else
    # ö1 — rastgele an
    baslat; bekle_satir "✎ yazma bitti" 2
    local r=$(( RANDOM % 16 )); sleep "$r"
    not "$ad: ☠ kill -9 (ö1 rastgele, +$r s) t=$(date +%s.%N | cut -c1-14)"; oldur; wait "$AP"
    not "$ad: ö1 rastgele öldürüldü"
    # ö2 — tablo yazması sürerken
    baslat; local n; n=$(kac "✎ yazma başladı" "$alog"); bekle_satir "✎ yazma başladı" $(( n + 1 ))
    sleep 0.3
    not "$ad: ☠ kill -9 (ö2 yazma sürerken) t=$(date +%s.%N | cut -c1-14)"; oldur; wait "$AP"
    not "$ad: ö2 yazma sürerken öldürüldü"
    # ö3 — yazma bitti, checkpoint işlenmedi: sayım sorgusunun sıradaki 2. yığını
    local son; son=$(grep -o "✎ yazma bitti sayim yığın [0-9]*" "$alog" | tail -1 | grep -o "[0-9]*$"); son=${son:-0}
    baslat --oldur-yazinca "sayim:$(( son + 2 ))" --oldur-isaret "$isaret"; wait "$AP"
    if [ -f "$isaret" ]; then not "$ad: ö3 yazma bitti/checkpoint öncesi öldürüldü (sayim yığın $(( son + 2 )))"
    else not "$ad: ö3 tetiklenmedi (kayıt yığın $(( son + 2 ))'den önce bitti)"; fi
    # son başlatma: kayıt bitene kadar
    [ -f "$isaret" ] && { baslat; wait "$AP"; }
  fi
  not "$ad bitti · $(( $(date +%s) - t0 )) s · $(( $(kac '^↻' "$alog") - 1 )) yeniden başlatma · $(kac '⚠ yığın' "$alog") uyarı satırı"
}

IFS=',' read -ra KS <<< "$KOSULAR"
for k in "${KS[@]}"; do kos "$k"; done

# ── 3. Analiz ─────────────────────────────────────────────────────────────────────────────────────────────────
docker compose exec -T spark spark-submit is/olcum/b7_k14_analiz.py --etiket "$ET" --kosular "$KOSULAR" \
  > "kanit/b7/k14-analiz-$ET.log" 2>&1
not "analiz bitti → kanit/b7/k14-sonuc-$ET.txt"
