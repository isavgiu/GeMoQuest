#!/bin/bash
# Campagna di misura, da lanciare sulla macchina del client:
#
#   bash bench/campagna.sh                    usa le impostazioni di ~/campagna/campagna.conf
#   bash bench/campagna.sh <modelli> N1 N2 ...  per esempio "ab 100 500" (solo A e B, N 100 e 500)
#
# Una campagna è una serie di esecuzioni numerate. In ogni esecuzione si prova ogni N con ogni
# modello: A e B con le varianti di VARIANTI_AB, C con quelle di VARIANTI_C. Una prova consiste in:
#   1. avvio sulla macchina dei server del server del modello e del generatore (banco.sh avvia);
#   2. prova nel browser con prova_browser.py, che salva il CSV con i dati ricevuti;
#   3. arresto dei server (banco.sh ferma), con il conteggio del generatore e la CPU del server.
# Ogni prova, riuscita o no, finisce in una riga del registro (registro.csv). Ogni ANALISI_OGNI
# esecuzioni e alla fine, analizza_misure.py rifà tabelle e grafici con i dati raccolti.
#
# La campagna si può interrompere e riprendere: le prove di cui esiste già il CSV vengono
# saltate. Si ferma da sola alla data FINO, dopo MAX_ESECUZIONI esecuzioni, con poco spazio
# sul disco o quando trova il file STOP nella sua cartella.
set -u

# Argomenti originali, che servono per rilanciare la copia dello script (vedi sotto).
ORIGINAL_ARGS=("$@")
# Cartella del repository: quella che contiene bench/, o REPO_CAMPAGNA quando gira la copia.
REPO="${REPO_CAMPAGNA:-$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)}"
CONFIG="${CONFIG:-$HOME/campagna/campagna.conf}"
# Impostazioni che si possono dare nel file di configurazione o come variabili d'ambiente.
# Una variabile d'ambiente vale più del file: prima di leggere il file si salvano quelle
# presenti e dopo averlo letto si rimettono.
SETTINGS=(SERVER_SSH MOQ_HOST SERVER_DIR SSH_CHIAVE MODELLI VARIANTI_AB VARIANTI_C VALORI_N RAMPA_BOT_S WARMUP_S MISURA_S FINO MAX_ESECUZIONI PRIMA CARTELLA OFFSET_MAX_MS TENTATIVI ANALISI_OGNI SPAZIO_MIN_MB PYTHON USA_XVFB URL_INTERFACCIA WEB_DIST CHROME)
OVERRIDES=()
for setting in "${SETTINGS[@]}"; do
  if [ -n "${!setting+x}" ]; then
    OVERRIDES+=("$setting=${!setting}")
  fi
done
if [ -f "$CONFIG" ]; then
  source "$CONFIG"
fi
for override in "${OVERRIDES[@]}"; do
  printf -v "${override%%=*}" '%s' "${override#*=}"
done

# Valori predefiniti delle impostazioni non date.
# Macchina dei server per SSH (utente@macchina), oppure "locale" se è questa stessa macchina.
SERVER_SSH="${SERVER_SSH:-}"
# Indirizzo dei server per il browser; se manca è la parte di SERVER_SSH dopo la @.
MOQ_HOST="${MOQ_HOST:-${SERVER_SSH#*@}}"
# Cartella di moq-game sulla macchina dei server, a partire dalla home.
SERVER_DIR="${SERVER_DIR:-moq-game}"
SSH_CHIAVE="${SSH_CHIAVE:-$HOME/.ssh/campagna}"
MODELLI="${MODELLI:-abc}"
# Varianti da provare: per A e B to_send (vicini nel raggio) e griglia (celle esagonali), per C
# celle quadrate ed esagonali.
VARIANTI_AB="${VARIANTI_AB:-to_send griglia}"
VARIANTI_C="${VARIANTI_C:-quadrati esagoni}"
VALORI_N="${VALORI_N:-25 100 200 300 400 500 600 700 800 900 1000}"
# Bot avviati al secondo dal generatore, secondi di warm-up e di misura di ogni prova.
RAMPA_BOT_S="${RAMPA_BOT_S:-100}"
WARMUP_S="${WARMUP_S:-30}"
MISURA_S="${MISURA_S:-120}"
# Condizioni di fine: data e ora (2026-10-26 08:00) e numero di esecuzioni di questa sessione.
FINO="${FINO:-}"
MAX_ESECUZIONI="${MAX_ESECUZIONI:-}"
# Numero da cui cominciare le esecuzioni; se manca si riprende dall'ultima trovata.
PRIMA="${PRIMA:-}"
CARTELLA="${CARTELLA:-$REPO/results}"
# Scarto massimo degli orologi (ms) e quanti minuti aspettare che rientrino prima di proseguire.
OFFSET_MAX_MS="${OFFSET_MAX_MS:-1}"
# Tentativi per ogni prova, ogni quante esecuzioni rifare l'analisi, spazio libero minimo (MB).
TENTATIVI="${TENTATIVI:-3}"
ANALISI_OGNI="${ANALISI_OGNI:-10}"
SPAZIO_MIN_MB="${SPAZIO_MIN_MB:-2000}"
PYTHON="${PYTHON:-python3}"
# 1 = browser in uno schermo virtuale (xvfb-run), utile su una macchina senza schermo.
USA_XVFB="${USA_XVFB:-1}"
# Indirizzo dell'interfaccia web locale e cartella con i file compilati, servita da Python.
URL_INTERFACCIA="${URL_INTERFACCIA:-http://localhost:5173/}"
WEB_DIST="${WEB_DIST:-$REPO/client/dist}"
if [ -z "${CHROME:-}" ]; then
  CHROME=/usr/bin/google-chrome
  [ -x /opt/google/chrome/chrome ] && CHROME=/opt/google/chrome/chrome
fi
# Variabili lette da prova_browser.py.
export CHROME URL_INTERFACCIA WARMUP_S MISURA_S MOQ_HOST

# Con gli argomenti, modelli e valori di N vengono dalla riga di comando invece che dal file.
if [ $# -ge 2 ]; then
  MODELLI="$1"
  shift
  VALORI_N="$*"
elif [ $# -eq 1 ]; then
  echo "Uso: bash bench/campagna.sh [<modelli> N1 N2 ...]   (senza argomenti usa $CONFIG)"
  exit 1
fi

# Cartelle e file della campagna: CSV delle prove, risultati dell'analisi, registro, log e
# file che, se creato, ferma la campagna alla fine della prova in corso.
DATI="$CARTELLA/dati"
RISULTATI="$CARTELLA/risultati"
REGISTRO="$CARTELLA/registro.csv"
LOG="$CARTELLA/campagna.log"
STOP="$CARTELLA/STOP"
mkdir -p "$DATI" "$RISULTATI"

# Una campagna alla volta per cartella, grazie al lucchetto su .lock. Bash legge lo script
# mentre lo esegue: se il file cambiasse durante una campagna lunga (per esempio con un
# git pull) potrebbe eseguire righe a metà. Per questo la campagna gira su una copia nella
# sua cartella; la variabile CAMPAGNA_COPIA dice che si è già nella copia.
if [ "${CAMPAGNA_COPIA:-}" != "1" ]; then
  exec 9> "$CARTELLA/.lock"
  if ! flock -n 9; then
    echo "Un'altra campagna e' gia' in corso su $CARTELLA."
    exit 1
  fi
  cp "${BASH_SOURCE[0]}" "$CARTELLA/.campagna_in_uso.sh"
  CAMPAGNA_COPIA=1 REPO_CAMPAGNA="$REPO" exec bash "$CARTELLA/.campagna_in_uso.sh" "${ORIGINAL_ARGS[@]}"
fi
# Tutto quello che lo script stampa va anche nel log. tee ignora Ctrl+C, così resta attivo e
# scrive anche i messaggi della chiusura.
exec > >(trap '' INT TERM HUP; exec tee -a "$LOG") 2>&1

# Stampa un messaggio con data e ora.
log() {
  echo "$(date '+%Y-%m-%d %H:%M:%S') $*"
}

# Errore nelle impostazioni: lo scrive e termina.
fail_config() {
  log "ERRORE: $*"
  exit 1
}

# Controllo delle impostazioni e dei programmi necessari, prima di cominciare.
[ -n "$SERVER_SSH" ] || fail_config "manca SERVER_SSH (utente@macchina dei server, oppure locale) in $CONFIG"
[ -n "$MOQ_HOST" ] && [ "$MOQ_HOST" != "locale" ] || fail_config "manca MOQ_HOST (indirizzo della macchina dei server) in $CONFIG"
[[ "$MODELLI" =~ ^[abc]+$ ]] || fail_config "MODELLI non valido: $MODELLI"
[ -n "$VARIANTI_AB" ] || fail_config "VARIANTI_AB vuoto: indica to_send e/o griglia"
for VARIANT in $VARIANTI_AB; do
  [[ "$VARIANT" =~ ^(to_send|griglia)$ ]] || fail_config "variante di A e B non valida: $VARIANT (usa to_send, griglia)"
done
[ -n "$VARIANTI_C" ] || fail_config "VARIANTI_C vuoto: indica quadrati e/o esagoni"
for VARIANT in $VARIANTI_C; do
  [[ "$VARIANT" =~ ^(quadrati|esagoni)$ ]] || fail_config "variante di C non valida: $VARIANT (usa quadrati, esagoni)"
done
for N in $VALORI_N; do
  [[ "$N" =~ ^[0-9]+$ ]] || fail_config "valore di N non valido: $N"
done
[[ "$RAMPA_BOT_S" =~ ^[1-9][0-9]*$ ]] || fail_config "RAMPA_BOT_S non valido: $RAMPA_BOT_S (bot avviati al secondo)"
[[ "$WARMUP_S" =~ ^[1-9][0-9]*$ ]] || fail_config "WARMUP_S non valido: $WARMUP_S (secondi)"
[[ "$MISURA_S" =~ ^[1-9][0-9]*$ ]] || fail_config "MISURA_S non valido: $MISURA_S (secondi)"
if [ -n "$FINO" ]; then
  [[ "$FINO" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}( [0-9]{2}:[0-9]{2})?$ ]] || fail_config "FINO non valido: $FINO (formato: 2026-10-26 08:00)"
  FINO_S=$(date -d "$FINO" +%s 2> /dev/null) || fail_config "FINO non valido: $FINO (formato: 2026-10-26 08:00)"
fi
if [ -n "$MAX_ESECUZIONI" ] && [[ ! "$MAX_ESECUZIONI" =~ ^[1-9][0-9]*$ ]]; then
  fail_config "MAX_ESECUZIONI non valido: $MAX_ESECUZIONI"
fi
[ -x "$CHROME" ] || fail_config "browser non trovato: $CHROME"
"$PYTHON" -c "import playwright" 2> /dev/null || fail_config "manca playwright per $PYTHON (vedi istruzioni)"
if [ "$USA_XVFB" = "1" ] && ! command -v xvfb-run > /dev/null 2>&1; then
  fail_config "manca xvfb-run (sudo apt install xvfb)"
fi
command -v curl > /dev/null 2>&1 || fail_config "manca curl (sudo apt install curl)"
command -v chronyc > /dev/null 2>&1 || fail_config "manca chrony su questa macchina (sudo apt install chrony)"
if [ "$SERVER_SSH" != "locale" ] && [ ! -r "$SSH_CHIAVE" ]; then
  fail_config "manca la chiave SSH $SSH_CHIAVE (vedi istruzioni)"
fi
# Senza le librerie di Python per l'analisi la campagna raccoglie comunque i dati.
ANALISI=1
"$PYTHON" -c "import numpy, scipy, matplotlib" 2> /dev/null || ANALISI=0

# Il registro ha una riga per ogni tentativo di prova. Le ultime quattro colonne sono lo scarto
# tra gli orologi misurato direttamente prima e dopo la prova e il relativo andata e ritorno.
# In un registro delle campagne precedenti si aggiorna solo l'intestazione: le righe già
# scritte restano senza la misura diretta.
REGISTRO_HEADER="data,esecuzione,N,modello,esito,file,pubblicati,aggiornamenti_s,orologio_client_ms,orologio_server_ms,durata_s,scarto_host_prima_ms,scarto_host_dopo_ms,andata_ritorno_prima_ms,andata_ritorno_dopo_ms"
if [ ! -f "$REGISTRO" ]; then
  echo "$REGISTRO_HEADER" > "$REGISTRO"
elif [ "$(head -1 "$REGISTRO")" = "data,esecuzione,N,modello,esito,file,pubblicati,aggiornamenti_s,orologio_client_ms,orologio_server_ms,durata_s" ]; then
  sed -i "1s/.*/$REGISTRO_HEADER/" "$REGISTRO"
fi

# Parte del nome dei CSV che indica il modello (bench_ws_..., bench_aoi_moq_..., bench_cellsub_...).
prefix_of() {
  case "$1" in
    a) echo ws ;;
    b) echo aoi_moq ;;
    c) echo cellsub ;;
  esac
}

# Inizio del nome dei CSV di un modello in una variante: C con i quadrati tiene il nome di
# sempre (bench_cellsub_...), le altre hanno la variante subito dopo il modello
# (bench_ws_to_send_..., bench_ws_griglia_..., bench_cellsub_esagoni_...). Per le varianti già
# provate sono i nomi delle campagne fatte, così i dati raccolti restano validi.
file_prefix() {
  if [ "$2" = quadrati ]; then
    echo "bench_$(prefix_of "$1")"
  else
    echo "bench_$(prefix_of "$1")_$2"
  fi
}

# Nome breve per log e registro: a_to_send, a_griglia, b_to_send, b_griglia, c_quadrati, c_esagoni.
label_of() {
  echo "$1_$2"
}

# Varianti da provare: A e B quelle di VARIANTI_AB, C quelle di VARIANTI_C.
variants_of() {
  if [ "$1" = c ]; then
    echo "$VARIANTI_C"
  else
    echo "$VARIANTI_AB"
  fi
}

# Esegue un comando di banco.sh sulla macchina dei server e ne stampa l'uscita. Con
# SERVER_SSH=locale lo esegue qui, altrimenti attraverso SSH con la sola chiave della
# campagna. Il comando ha al massimo 7 minuti. Se fallisce la connessione SSH (codice 255)
# riprova fino a tre volte, a 30 s di distanza; gli altri errori sono di banco.sh e si
# restituiscono subito.
remote() {
  local attempt out rc
  for attempt in 1 2 3; do
    if [ "$SERVER_SSH" = "locale" ]; then
      out=$(cd "$HOME" && cd "$SERVER_DIR" && timeout -k 10 420 bash bench/banco.sh "$@" 2>&1)
    else
      out=$(env -u SSH_AUTH_SOCK timeout -k 10 420 ssh -n -i "$SSH_CHIAVE" -o IdentitiesOnly=yes -o BatchMode=yes -o ConnectTimeout=20 -o ServerAliveInterval=15 -o ServerAliveCountMax=4 "$SERVER_SSH" "cd $SERVER_DIR && MOQ_HOST=$MOQ_HOST bash bench/banco.sh $*" 2>&1)
    fi
    rc=$?
    if [ "$rc" -ne 255 ]; then
      echo "$out"
      return "$rc"
    fi
    log "Connessione SSH non riuscita (tentativo $attempt): $(echo "$out" | tail -1)" >&2
    sleep 30
  done
  echo "$out"
  return 255
}

# Salva in DATI il registro dei tick dell'ultima prova di A o B (tick_<nome del CSV>.gz),
# letto dalla macchina dei server con banco.sh registro. Il file si scrive con un nome
# temporaneo e si rinomina solo se è un gzip completo. Restituisce un errore se il registro
# manca o non arriva.
fetch_tick_log() {
  local target="$DATI/tick_$1.gz" rc
  if [ "$SERVER_SSH" = "locale" ]; then
    (cd "$HOME" && cd "$SERVER_DIR" && timeout -k 10 300 bash bench/banco.sh registro) > "$target.tmp" 2> /dev/null
    rc=$?
  else
    env -u SSH_AUTH_SOCK timeout -k 10 300 ssh -n -i "$SSH_CHIAVE" -o IdentitiesOnly=yes -o BatchMode=yes -o ConnectTimeout=20 -o ServerAliveInterval=15 -o ServerAliveCountMax=4 "$SERVER_SSH" "cd $SERVER_DIR && bash bench/banco.sh registro" > "$target.tmp" 2> /dev/null
    rc=$?
  fi
  if [ "$rc" -eq 0 ] && gzip -t "$target.tmp" 2> /dev/null; then
    mv "$target.tmp" "$target"
    return 0
  fi
  rm -f "$target.tmp"
  return 1
}

# Scarto dell'orologio di questa macchina rispetto a NTP in millisecondi, come in banco.sh.
local_offset() {
  timeout 10 chronyc tracking 2> /dev/null | LC_ALL=C awk '/^System time/ { v = $4 * 1000; if ($6 == "slow") v = -v; printf "%.3f\n", v; found = 1 } END { if (!found) print "sconosciuto" }'
}

# Vero se lo scarto è un numero e in valore assoluto non supera OFFSET_MAX_MS.
offset_ok() {
  [[ "$1" =~ ^-?[0-9]+(\.[0-9]+)?$ ]] || return 1
  LC_ALL=C awk -v v="$1" -v m="$OFFSET_MAX_MS" 'BEGIN { if (v < 0) v = -v; exit !(v <= m) }'
}

# Aspetta che gli orologi del client e del server siano entrambi entro OFFSET_MAX_MS da NTP,
# controllando una volta al minuto, senza limite di tempo. La latenza si calcola con istanti
# presi su due macchine diverse, per cui un orologio fuori sincronia la falserebbe.
CLIENT_OFFSET=""
SERVER_OFFSET=""
wait_clocks() {
  local waited=0
  while true; do
    CLIENT_OFFSET=$(local_offset)
    SERVER_OFFSET=$(remote orologio | LC_ALL=C awk '/^OROLOGIO/ { print $2 }')
    SERVER_OFFSET="${SERVER_OFFSET:-sconosciuto}"
    if offset_ok "$CLIENT_OFFSET" && offset_ok "$SERVER_OFFSET"; then
      return 0
    fi
    # Un messaggio all'inizio dell'attesa e poi uno ogni mezz'ora.
    if [ $((waited % 30)) -eq 0 ]; then
      log "Orologi non ancora allineati (client $CLIENT_OFFSET ms, server $SERVER_OFFSET ms): attendo da $waited minuti."
    fi
    sleep 60
    waited=$((waited + 1))
  done
}

# Scarto tra l'orologio della macchina dei server e quello del client, misurato direttamente
# da scarto_orologi.py attraverso SSH: stampa lo scarto e l'andata e ritorno in ms, oppure
# "sconosciuto sconosciuto". Gli scarti da NTP letti con chrony non bastano, perché non
# vedono l'errore dei server NTP delle due macchine.
direct_offset() {
  local out
  if [ "$SERVER_SSH" = "locale" ]; then
    out=$(timeout -k 5 60 "$PYTHON" "$REPO/bench/scarto_orologi.py" locale 2>&1)
  else
    out=$(env -u SSH_AUTH_SOCK timeout -k 5 60 "$PYTHON" "$REPO/bench/scarto_orologi.py" "$SERVER_SSH" "$SSH_CHIAVE" 2>&1)
  fi
  echo "$out" | LC_ALL=C awk '/^SCARTO / { print $2, $3; found = 1 } END { if (!found) print "sconosciuto sconosciuto" }'
}
HOST_OFFSET_BEFORE=""
HOST_OFFSET_AFTER=""
RTT_BEFORE=""
RTT_AFTER=""

# Controlla che l'interfaccia web risponda e, se non risponde, avvia in sottofondo il server
# HTTP di Python sulla cartella dist (porta 5173, solo indirizzo locale) e aspetta fino a 20 s
# che sia pronto. Basta un server di file statici: la pagina poi si collega da sola all'host.
ensure_web() {
  if curl -fsS -o /dev/null --max-time 5 "$URL_INTERFACCIA" 2> /dev/null; then
    return 0
  fi
  log "Avvio l'interfaccia di gioco ($WEB_DIST)."
  (cd "$WEB_DIST" && exec nohup "$PYTHON" -m http.server 5173 --bind 127.0.0.1 > "$CARTELLA/interfaccia.log" 2>&1 &) 9>&- > /dev/null 2>&1
  for _ in $(seq 1 20); do
    sleep 1
    if curl -fsS -o /dev/null --max-time 5 "$URL_INTERFACCIA" 2> /dev/null; then
      return 0
    fi
  done
  log "ERRORE: l'interfaccia di gioco non risponde su $URL_INTERFACCIA."
  return 1
}

# Nome del CSV già salvato per un modello, una variante, un N e un'esecuzione (vuoto se non
# c'è). Serve per saltare le prove già fatte quando la campagna riprende.
existing_file() {
  local model=$1 variant=$2 n=$3 run=$4 prefix
  prefix=$(file_prefix "$model" "$variant")
  # Con il prefisso dei quadrati (bench_cellsub_*) verrebbero fuori anche i file degli
  # esagoni: si ammettono solo nomi con la data subito dopo il prefisso.
  find "$DATI" -maxdepth 1 -name "${prefix}_*" -printf '%f\n' 2> /dev/null | grep -E "^${prefix}_[0-9]{4}-" | grep -E "[_ ]N${n}_run${run}\.csv(\.gz)?$" | head -1
}

# Numero più alto di esecuzione tra i CSV salvati (vuoto se non ce ne sono).
last_run() {
  find "$DATI" -maxdepth 1 -name 'bench_*' -printf '%f\n' 2> /dev/null | grep -oE '_run[0-9]+\.csv' | grep -oE '[0-9]+' | sort -n | tail -1
}

# Aggiunge una riga al registro: esecuzione, N, modello, esito, file, bot pubblicati,
# aggiornamenti al secondo del generatore, durata. Data e scarti degli orologi li aggiunge da sé.
record() {
  echo "$(date '+%Y-%m-%d %H:%M:%S'),$1,$2,$3,$4,$5,$6,$7,$CLIENT_OFFSET,$SERVER_OFFSET,$8,$HOST_OFFSET_BEFORE,$HOST_OFFSET_AFTER,$RTT_BEFORE,$RTT_AFTER" >> "$REGISTRO"
}

# Con Ctrl+C (o se il processo viene chiuso) si fermano anche server e generatore sulla
# macchina dei server, per non lasciarli accesi.
STOPPING=0
cleanup() {
  STOPPING=1
  log "Interruzione richiesta: fermo server/relay e generatore."
  remote ferma > /dev/null 2>&1 || true
  exit 130
}
trap cleanup INT TERM HUP

# Una prova (modello, variante, N, esecuzione), con al massimo TENTATIVI tentativi.
# Restituisce 0 se il CSV è stato salvato, 1 se nessun tentativo è riuscito.
run_test() {
  local model=$1 variant=$2 n=$3 run=$4 attempt out published rate rc start file stopped label
  label=$(label_of "$model" "$variant")
  for ((attempt = 1; attempt <= TENTATIVI; attempt++)); do
    if [ -n "$(existing_file "$model" "$variant" "$n" "$run")" ]; then
      return 0
    fi
    start=$(date +%s)
    ensure_web || return 1
    wait_clocks
    read -r HOST_OFFSET_BEFORE RTT_BEFORE <<< "$(direct_offset)"
    HOST_OFFSET_AFTER=""
    RTT_AFTER=""
    log "Esecuzione $run, N=$n, modello $model, variante $variant (tentativo $attempt): avvio server/relay e generatore (orologio dei server meno quello del client: $HOST_OFFSET_BEFORE ms, andata e ritorno $RTT_BEFORE ms)."
    out=$(remote avvia "$model" "$n" "$RAMPA_BOT_S" "$variant")
    rc=$?
    # La prova vale solo se il generatore ha avviato tutti gli N bot.
    published=$(echo "$out" | grep -o 'pubblicati=[0-9]*' | cut -d= -f2)
    if [ "$rc" -ne 0 ] || [ "${published:-0}" != "$n" ]; then
      log "Avvio non riuscito: $(echo "$out" | tail -3 | tr '\n' ' ')"
      remote ferma > /dev/null 2>&1
      record "$run" "$n" "$label" "avvio_fallito" "" "${published:-0}" "" "$(($(date +%s) - start))"
      sleep 20
      continue
    fi
    # Prova nel browser, con un limite di tempo di warm-up più misura più 8 minuti.
    if [ "$USA_XVFB" = "1" ]; then
      out=$(timeout -k 30 $((WARMUP_S + MISURA_S + 480)) xvfb-run -a -s "-screen 0 1920x1080x24" "$PYTHON" "$REPO/bench/prova_browser.py" "$model" "$n" "$run" "$DATI" "$variant" 2>&1)
    else
      out=$(timeout -k 30 $((WARMUP_S + MISURA_S + 480)) "$PYTHON" "$REPO/bench/prova_browser.py" "$model" "$n" "$run" "$DATI" "$variant" 2>&1)
    fi
    rc=$?
    stopped=$(remote ferma)
    read -r HOST_OFFSET_AFTER RTT_AFTER <<< "$(direct_offset)"
    rate=$(echo "$stopped" | LC_ALL=C awk '/^AGGIORNAMENTI/ { print $2 }')
    log "Browser: $(echo "$out" | tail -1) - generatore: ${rate:-?} aggiornamenti/s (attesi $((n * 20)))"
    if [ "$rc" -eq 0 ]; then
      # prova_browser.py scrive "OK <nome del CSV>". Ai campioni di CPU e memoria del client
      # si aggiungono quelli del server, ognuno con il numero di core della macchina dei server
      # (riga CORE di banco.sh ferma); per A e B si salva il registro dei tick; poi il CSV si
      # comprime.
      file=$(echo "$out" | LC_ALL=C awk '/^OK / { print $2 }' | tail -1)
      if [ -n "$file" ] && [ -f "$DATI/cpu_$file" ]; then
        echo "$stopped" | LC_ALL=C awk '/^CORE / { core = $2 } /^CPU / { row[n] = $2 "," $3; ram[n++] = $4 } END { for (i = 0; i < n; i++) print "server," row[i] "," core "," ram[i] }' >> "$DATI/cpu_$file"
      fi
      if [ -n "$file" ] && [ "$model" != c ] && ! fetch_tick_log "$file"; then
        log "Attenzione: registro dei tick non ricevuto per $file."
      fi
      if [ -n "$file" ] && [ -f "$DATI/$file" ]; then
        gzip -n -c "$DATI/$file" > "$DATI/$file.gz.tmp" && mv "$DATI/$file.gz.tmp" "$DATI/$file.gz" && rm "$DATI/$file" && file="$file.gz"
      fi
      record "$run" "$n" "$label" "ok" "$file" "$published" "${rate:-}" "$(($(date +%s) - start))"
      return 0
    fi
    # Il browser ha dato errore ma il CSV c'è (per esempio è fallita solo la chiusura): la
    # prova vale lo stesso.
    file=$(existing_file "$model" "$variant" "$n" "$run")
    if [ -n "$file" ]; then
      if [ "$model" != c ] && ! fetch_tick_log "${file%.gz}"; then
        log "Attenzione: registro dei tick non ricevuto per ${file%.gz}."
      fi
      record "$run" "$n" "$label" "ok" "$file" "$published" "${rate:-}" "$(($(date +%s) - start))"
      return 0
    fi
    record "$run" "$n" "$label" "prova_fallita" "" "$published" "${rate:-}" "$(($(date +%s) - start))"
    [ "$STOPPING" -eq 1 ] && return 1
    sleep 20
  done
  log "Esecuzione $run, N=$n, modello $model, variante $variant: nessun tentativo riuscito, passo alla successiva."
  return 1
}

# Analisi dei CSV raccolti finora, con i risultati nella cartella RISULTATI. Gli avvisi
# dell'analisi (per esempio posizioni fuori dal raggio) finiscono anche nel log.
analyze() {
  if [ "$ANALISI" -eq 0 ]; then
    log "Analisi saltata: mancano numpy, scipy o matplotlib per $PYTHON."
    return
  fi
  log "Analisi dei dati raccolti finora."
  if PLOTS_DIR="$REPO/plot" "$PYTHON" "$REPO/bench/analizza_misure.py" "$DATI" "$RISULTATI" "$MISURA_S" "$WARMUP_S" > "$CARTELLA/analisi.log" 2>&1; then
    log "Analisi completata: $RISULTATI"
    grep '^Attenzione' "$CARTELLA/analisi.log" | sort -u | head -5 | while read -r line; do log "$line"; done
  else
    log "Analisi non riuscita, vedi $CARTELLA/analisi.log"
  fi
}

# Vero se la campagna deve finire: file STOP presente, data FINO raggiunta o spazio libero
# sotto SPAZIO_MIN_MB.
should_stop() {
  if [ -e "$STOP" ]; then
    log "Trovato il file $STOP: termino."
    return 0
  fi
  if [ -n "$FINO" ] && [ "$(date +%s)" -ge "$FINO_S" ]; then
    log "Raggiunta la data di fine ($FINO): termino."
    return 0
  fi
  local free
  free=$(df -Pm "$CARTELLA" | LC_ALL=C awk 'NR == 2 { print $4 }')
  if [ "${free:-0}" -lt "$SPAZIO_MIN_MB" ]; then
    log "Spazio libero insufficiente ($free MB < $SPAZIO_MIN_MB MB): termino."
    return 0
  fi
  return 1
}

log "=========================================="
log "Campagna: modelli $MODELLI, varianti di A e B $VARIANTI_AB, varianti di C $VARIANTI_C, N = $VALORI_N, server $SERVER_SSH, dati in $DATI"
log "Rampa $RAMPA_BOT_S bot/s, warm-up $WARMUP_S s, misura $MISURA_S s"
[ -n "$FINO" ] && log "Fine prevista: $(date -d "@$FINO_S" '+%d/%m/%Y alle %H:%M')"
[ -n "$MAX_ESECUZIONI" ] && log "Numero massimo di esecuzioni in questa sessione: $MAX_ESECUZIONI"

# Si aspetta che la macchina dei server sia pronta (banco.sh controlla risponde OK),
# riprovando ogni minuto e scrivendo nel log una volta ogni mezz'ora.
waited=0
until out=$(remote controlla) && echo "$out" | grep -q '^OK'; do
  if [ $((waited % 30)) -eq 0 ]; then
    log "Macchina dei server non pronta: $(echo "$out" | tail -2 | tr '\n' ' ')"
  fi
  if should_stop; then
    exit 0
  fi
  sleep 60
  waited=$((waited + 1))
done
if echo "$out" | grep -q '^OROLOGIO assente'; then
  fail_config "manca chrony sulla macchina dei server (sudo apt install chrony)"
fi
log "Macchina dei server pronta ($(echo "$out" | grep OROLOGIO))."

# Si riparte dall'ultima esecuzione trovata, così le prove che mancano vengono completate.
if [ -n "$PRIMA" ]; then
  RUN="$PRIMA"
else
  RUN=$(last_run)
  RUN="${RUN:-1}"
fi
FIRST="$RUN"
DONE=0
FAILURES=0
NEW_SINCE_ANALYSIS=0

# Ciclo delle esecuzioni: in ognuna tutti gli N, per ogni N tutti i modelli e per C tutte le
# varianti.
while ! should_stop; do
  if [ -n "$MAX_ESECUZIONI" ] && [ "$DONE" -ge "$MAX_ESECUZIONI" ]; then
    log "Completate $DONE esecuzioni: termino."
    break
  fi
  log "------ Esecuzione $RUN ------"
  ran=0
  for N in $VALORI_N; do
    for ((k = 0; k < ${#MODELLI}; k++)); do
      MODEL="${MODELLI:k:1}"
      # Una prova per ogni variante del modello.
      for VARIANT in $(variants_of "$MODEL"); do
        should_stop && break 4
        if [ -n "$(existing_file "$MODEL" "$VARIANT" "$N" "$RUN")" ]; then
          continue
        fi
        ran=1
        if run_test "$MODEL" "$VARIANT" "$N" "$RUN"; then
          FAILURES=0
          NEW_SINCE_ANALYSIS=1
        else
          # Molte prove fallite di fila di solito vogliono dire un problema di rete o della
          # macchina dei server: si lascia un po' di tempo prima di riprovare.
          FAILURES=$((FAILURES + 1))
          if [ "$FAILURES" -ge 5 ]; then
            log "Cinque prove consecutive non riuscite: attendo 10 minuti prima di continuare."
            sleep 600
            FAILURES=0
          fi
        fi
      done
    done
  done
  # Un'esecuzione conta solo se è stata fatta almeno una prova (non erano già tutte salvate).
  if [ "$ran" -eq 1 ]; then
    DONE=$((DONE + 1))
    if [ $(((RUN - FIRST + 1) % ANALISI_OGNI)) -eq 0 ] && [ "$NEW_SINCE_ANALYSIS" -eq 1 ]; then
      analyze
      NEW_SINCE_ANALYSIS=0
    fi
  fi
  RUN=$((RUN + 1))
done

# Fine: si spegne tutto e si rifà l'analisi se ci sono dati nuovi.
remote ferma > /dev/null 2>&1
if [ "$NEW_SINCE_ANALYSIS" -eq 1 ]; then
  analyze
fi
log "Campagna terminata."
