#!/usr/bin/env bash
# B9 — otomatik ekran kaydını başlatır: tam ekran yeni bir Windows Terminal penceresi, 4 bölme (otomatik_kayit.sh).
# Kullanım (Git Bash, repo kökü): bash is/gosterim/kayit_baslat.sh [deneme]   · Profil: Windows Terminal'de "BSM461 Kayıt".
set -eu
cd "$(dirname "$0")/../.."
export MSYS_NO_PATHCONV=1
D=$(pwd -W); B='C:\Program Files\Git\bin\bash.exe'; P="BSM461 Kayıt"; S=is/gosterim/otomatik_kayit.sh
if [ "${1:-}" = deneme ]; then a1=deneme; a2=deneme; ur=deneme; sa=deneme
else rm -rf kanit/b9/.kayit; a1=a1; a2=a2; ur=uretici; sa=sahne; fi
# Yerleşim: A1 sol üst · A2 sol alt · üretici sağ üst · sahne sağ alt.
# 1. çağrı yalnız odaktaki bölmeyi böler (odak değiştirmez): A1 → sağına üretici → onun altına sahne.
# 2. çağrı, pencere oturduktan sonra odağı sola (A1) alıp altına A2'yi açar. Tek çağrıda "focus-pane" yarışa giriyor:
#    7 Ara çekim 1'de yok sayıldı, A2 sahnenin altına düştü.
W=bsm461-kayit
wt.exe -w "$W" -F -p "$P" -d "$D" "$B" -l "$S" $a1 \; \
  split-pane -V -s 0.4 -p "$P" -d "$D" "$B" -l "$S" $ur \; \
  split-pane -H -s 0.5 -p "$P" -d "$D" "$B" -l "$S" $sa
sleep 4
wt.exe -w "$W" move-focus left \; split-pane -H -s 0.5 -p "$P" -d "$D" "$B" -l "$S" $a2
