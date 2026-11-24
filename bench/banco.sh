#!/bin/bash
# Comandi per la macchina dei server. Li usa campagna.sh attraverso SSH, oppure direttamente
# se la campagna gira sulla stessa macchina.
#
#   bash bench/banco.sh controlla
#   bash bench/banco.sh avvia <a|b|c> N R [variante]
#   bash bench/banco.sh ferma
#   bash bench/banco.sh registro
#   bash bench/banco.sh orologio
#
# Server, relay e generatore girano in container Docker creati dall'immagine del Dockerfile
# nella cartella server/. Ogni comando stampa alla fine una riga che campagna.sh legge
# (OK, PRONTO, AGGIORNAMENTI, CPU e CORE, FERMATO, OROLOGIO).
set -u

# Immagine Docker con i programmi, indirizzo della macchina e cartella del certificato TLS.
IMAGE="${IMAGE:-moq-game-bench}"
HOST="${MOQ_HOST:-}"
CERT_DIR="${CERT_DIR:-/etc/letsencrypt/live/$HOST}"
# Nomi dei due container di una prova: il server (o il relay) del modello e il generatore dei bot.
SERVER="bench-server"
GEN="bench-gen"
# File in cui il campionatore scrive ogni secondo il tempo di CPU e la memoria usati dal server.
CPU_FILE="/tmp/banco_cpu_server.txt"
# Cartella del registro dei tick di A e B (vedi TickLog in server/src/aoi.rs), montata nel
# container del server come /registro. Si svuota a ogni avvio.
TICK_DIR="/tmp/banco_tick"
# Varianti ammesse per ogni modello, passate con la variabile VARIANTE. A e B scelgono i vicini
# con il raggio (to_send) o con le celle esagonali (griglia), e la variabile va al server (vedi
# Variant in server/src/aoi.rs); C ha le celle quadrate o esagonali, e la variabile va al
# generatore (vedi Geometry in server/src/spatial.rs).
VARIANTI_AB="to_send griglia"
VARIANTI_C="quadrati esagoni"

# Stampa l'elenco dei comandi.
usage() {
  echo "Uso: bash bench/banco.sh <comando>"
  echo "  controlla        verifica immagine Docker, orologio e porte"
  echo "  avvia <a|b|c> N R [variante]  avvia server o relay del modello e generatore con N bot, avviati a R bot al secondo"
  echo "                     A e B: to_send (predefinita) o griglia; C: quadrati (predefinita) o esagoni"
  echo "  ferma              riporta aggiornamenti al secondo del generatore, CPU e memoria del server, poi ferma tutto"
  echo "  registro           manda sull'uscita il registro dei tick dell'ultima prova di A o B, compresso con gzip"
  echo "  orologio         scarto dell'orologio rispetto a NTP, in millisecondi"
}

# Docker si usa direttamente se l'utente è nel gruppo docker, altrimenti con sudo senza
# password. Se non funziona nessuno dei due la campagna non può andare avanti.
if timeout 60 docker info > /dev/null 2>&1; then
  DOCKER_SUDO=()
elif timeout 60 sudo -n docker info > /dev/null 2>&1; then
  DOCKER_SUDO=(sudo -n)
else
  echo "ERRORE: docker non utilizzabile senza password."
  echo "Esegui una volta: sudo usermod -aG docker \$USER, poi esci e rientra."
  exit 1
fi

# Esegue un comando docker (con sudo se serve) e lo interrompe se dopo 60 s è ancora bloccato.
# 8>&- chiude il descrittore del lucchetto, così docker non lo eredita e non lo tiene aperto.
dk() {
  timeout 60 "${DOCKER_SUDO[@]}" docker "$@" 8>&-
}

# Un solo comando di banco.sh alla volta. Il lucchetto sul file /tmp/banco.lock evita che due
# comandi avviino o fermino i container nello stesso momento; si aspetta al massimo 10 minuti.
exec 8> /tmp/banco.lock
if ! flock -w 600 8; then
  echo "ERRORE: un altro comando di banco.sh e' in corso da oltre 10 minuti."
  exit 1
fi

# Scarto dell'orologio di questa macchina rispetto a NTP in millisecondi, letto da chrony.
# chrony scrive "fast" se l'orologio è avanti e "slow" se è indietro: indietro diventa negativo.
clock_offset_ms() {
  if command -v chronyc > /dev/null 2>&1; then
    timeout 10 chronyc tracking 2> /dev/null | LC_ALL=C awk '/^System time/ { v = $4 * 1000; if ($6 == "slow") v = -v; printf "%.3f\n", v; found = 1 } END { if (!found) print "sconosciuto" }'
  else
    echo "assente"
  fi
}

# Dice se la porta del modello è già occupata: 80/tcp per A, 4443/udp (QUIC) per B e C.
port_busy() {
  case "$1" in
    a) ss -Hltn 'sport = :80' 2> /dev/null | grep -q . ;;
    *) ss -Hlun 'sport = :4443' 2> /dev/null | grep -q . ;;
  esac
}

# Ferma e cancella i due container e aspetta che le porte si liberino. Dopo 5 s chiude il
# processo che le tiene ancora occupate; dopo 10 s rinuncia con un errore.
stop_all() {
  dk stop -t 3 "$GEN" "$SERVER" > /dev/null 2>&1 || true
  dk rm -f "$GEN" "$SERVER" > /dev/null 2>&1 || true
  local waited=0
  while port_busy a || port_busy b; do
    if [ "$waited" -eq 5 ]; then
      sudo -n fuser -k -INT 80/tcp 4443/udp > /dev/null 2>&1 || true
    fi
    if [ "$waited" -ge 10 ]; then
      echo "ERRORE: la porta 80/tcp o 4443/udp resta occupata da un altro processo."
      return 1
    fi
    sleep 1
    waited=$((waited + 1))
  done
  return 0
}

# Aspetta che nel log del container compaia una riga con il testo indicato. Se il container
# si ferma, o se dopo il limite di secondi la riga non c'è ancora, stampa le ultime righe del
# log e restituisce un errore.
wait_log() {
  local container=$1 pattern=$2 limit=$3 what=$4 waited=0
  until dk logs "$container" 2>&1 | grep -q "$pattern"; do
    if [ -z "$(dk ps -q -f "name=^${container}$")" ] || [ "$waited" -ge "$limit" ]; then
      echo "ERRORE: $what non e' partito:"
      dk logs "$container" 2>&1 | tail -20
      return 1
    fi
    sleep 1
    waited=$((waited + 1))
  done
  return 0
}

# Avvia il container del server del modello: ws-server per A, il relay con il modulo AoI per
# B, il relay senza modifiche per C. Tutti usano la rete della macchina (--network host) e il
# certificato di Let's Encrypt, montato in sola lettura.
start_server() {
  local model=$1 variant=$2
  local common=(-d --name "$SERVER" --network host -v /etc/letsencrypt:/etc/letsencrypt:ro -e "MOQ_HOST=$HOST" -e "CERT_DIR=$CERT_DIR")
  # Registro dei tick di A e B in una cartella nuova, scrivibile dal container (che gira come
  # root): il file è di root, ma la cartella è dell'utente, che può cancellarlo.
  rm -rf "$TICK_DIR"
  mkdir -m 777 "$TICK_DIR" || return 1
  local tick_log=(-v "$TICK_DIR:/registro" -e "REGISTRO_TICK=/registro/tick.csv")
  # Opzioni del relay (B e C): porta QUIC 4443, certificato e accesso libero ai percorsi anon/.
  local relay=(--listen 0.0.0.0:4443 --connect-bind 0.0.0.0:0 --listen-tls-cert "$CERT_DIR/fullchain.pem" --listen-tls-key "$CERT_DIR/privkey.pem" --auth-public 'anon/**')
  case "$model" in
    a)
      dk run "${common[@]}" "${tick_log[@]}" -e "VARIANTE=$variant" "$IMAGE" ws-server > /dev/null || return 1
      wait_log "$SERVER" "in ascolto" 30 "Il server WebSocket" || return 1
      # Se l'immagine e' vecchia il server non stampa la riga della variante o quella del
      # registro: meglio fermarsi subito che misurare il server sbagliato.
      wait_log "$SERVER" "Variante: $variant" 10 "Il server WebSocket con la variante $variant (immagine aggiornata?)" || return 1
      wait_log "$SERVER" "Registro dei tick" 10 "Il server WebSocket con il registro dei tick (immagine aggiornata?)"
      ;;
    b)
      dk run "${common[@]}" "${tick_log[@]}" -e "VARIANTE=$variant" "$IMAGE" moq-relay-aoi "${relay[@]}" > /dev/null || return 1
      wait_log "$SERVER" "listening" 30 "Il relay del modello B" || return 1
      wait_log "$SERVER" "Variante: $variant" 10 "Il relay del modello B con la variante $variant (immagine aggiornata?)" || return 1
      wait_log "$SERVER" "Registro dei tick" 10 "Il relay del modello B con il registro dei tick (immagine aggiornata?)"
      ;;
    c)
      dk run "${common[@]}" "$IMAGE" moq-relay "${relay[@]}" > /dev/null || return 1
      wait_log "$SERVER" "listening" 30 "Il relay del modello C"
      ;;
  esac
}

# Avvia il generatore con N bot, R al secondo, e aspetta che li abbia avviati tutti: il tempo
# concesso è quello della rampa (N / R secondi) più due minuti. PUBLISHED riceve il numero di
# bot avviati, cioè il primo numero della riga "Pubblicazione avviata: ... bot".
start_generator() {
  local model=$1 n=$2 ramp=$3 variant=$4 line
  # Solo il generatore di C usa la variante (forma delle celle).
  local geometry=()
  [ "$model" = c ] && geometry=(-e "VARIANTE=$variant")
  dk run -d --name "$GEN" --network host -e "MOQ_HOST=$HOST" -e "RAMPA_BOT_S=$ramp" "${geometry[@]}" "$IMAGE" gen "$model" "$n" > /dev/null || return 1
  wait_log "$GEN" "Pubblicazione avviata" $((n / ramp + 120)) "Il generatore" || return 1
  line=$(dk logs "$GEN" 2>&1 | grep -m1 "Pubblicazione avviata")
  PUBLISHED=$(echo "$line" | grep -o '[0-9]\+' | head -1)
}

# Campionatore della CPU e della memoria del server. Ogni secondo legge da /proc/<pid>/stat il
# tempo di CPU usato fino a quel momento dal processo del container (utente più sistema, campi
# 14 e 15 del file, in tick del sistema) e la memoria residente (campo 24, in pagine), e scrive
# in CPU_FILE l'ora in millisecondi, i secondi di CPU e i MiB di memoria. Gira in sottofondo
# finché il processo esiste.
start_cpu_sampler() {
  local pid ticks page
  pid=$(dk inspect -f '{{.State.Pid}}' "$SERVER" 2> /dev/null)
  ticks=$(getconf CLK_TCK)
  page=$(getconf PAGESIZE)
  rm -f "$CPU_FILE"
  [[ "$pid" =~ ^[1-9][0-9]*$ ]] || return 0
  (
    while [ -r "/proc/$pid/stat" ]; do
      # sub toglie l'inizio della riga fino al nome del processo compreso: da lì in poi il
      # campo 14 del file diventa $12, il 15 diventa $13 e il 24 diventa $22.
      LC_ALL=C awk -v t="$(date +%s%3N)" -v hz="$ticks" -v page="$page" '{ sub(/^.*\) /, ""); printf "%s %.2f %.1f\n", t, ($12 + $13) / hz, $22 * page / 1048576 }' "/proc/$pid/stat" >> "$CPU_FILE" 2> /dev/null
      sleep 1
    done
  ) 8>&- > /dev/null 2>&1 &
}

# Controlla che l'immagine Docker esista.
check_image() {
  if ! dk image inspect "$IMAGE" > /dev/null 2>&1; then
    echo "ERRORE: manca l'immagine Docker $IMAGE (da moq-game/server: docker build -t $IMAGE .)"
    return 1
  fi
}

# controlla e avvia hanno bisogno dell'indirizzo della macchina.
if [[ "${1:-}" =~ ^(controlla|avvia)$ ]] && [ -z "$HOST" ]; then
  echo "ERRORE: manca MOQ_HOST (indirizzo della macchina dei server)"
  exit 1
fi

case "${1:-}" in
  # Controllo prima della campagna: immagine, certificato, orologio e porte libere.
  controlla)
    check_image || exit 1
    # Il certificato di Let's Encrypt di solito lo legge solo root: se l'utente non riesce
    # a leggerlo si prova dentro un container, che gira come root.
    if [ ! -r "$CERT_DIR/fullchain.pem" ] && ! dk run --rm -v /etc/letsencrypt:/etc/letsencrypt:ro "$IMAGE" test -r "$CERT_DIR/fullchain.pem" > /dev/null 2>&1; then
      echo "ERRORE: certificato non trovato in $CERT_DIR"
      exit 1
    fi
    echo "OROLOGIO $(clock_offset_ms)"
    stop_all || exit 1
    echo "OK"
    ;;
  # Avvio di una prova: controlla gli argomenti, ferma quello che era rimasto acceso, avvia
  # server e generatore e infine stampa la riga PRONTO con il numero di bot avviati.
  avvia)
    MODEL="${2:-}"
    N="${3:-}"
    RAMP="${4:-}"
    if [ "$MODEL" = c ]; then
      VARIANT="${5:-quadrati}"
      ALLOWED="$VARIANTI_C"
    else
      VARIANT="${5:-to_send}"
      ALLOWED="$VARIANTI_AB"
    fi
    if [[ ! "$MODEL" =~ ^[abc]$ ]] || [[ ! "$N" =~ ^[0-9]+$ ]] || [[ ! "$RAMP" =~ ^[1-9][0-9]*$ ]]; then
      usage
      exit 1
    fi
    if [[ ! " $ALLOWED " =~ " $VARIANT " ]]; then
      echo "ERRORE: A e B ammettono ${VARIANTI_AB// /, }; C ammette ${VARIANTI_C// /, }"
      exit 1
    fi
    check_image || exit 1
    stop_all || exit 1
    PUBLISHED=""
    if ! start_server "$MODEL" "$VARIANT" || ! start_generator "$MODEL" "$N" "$RAMP" "$VARIANT"; then
      stop_all
      exit 1
    fi
    start_cpu_sampler
    echo "PRONTO modello=$MODEL variante=$VARIANT N=$N pubblicati=${PUBLISHED:-0}"
    ;;
  # Fine di una prova: l'ultimo conteggio del generatore (aggiornamenti mandati al secondo),
  # i campioni di CPU e memoria del server, poi si ferma tutto. Il registro dei tick resta
  # nella sua cartella fino all'avvio successivo.
  ferma)
    RATE=$(dk logs "$GEN" 2>&1 | grep "aggiornamenti al secondo" | tail -1 | grep -o '[0-9.]\+ aggiornamenti' | grep -o '^[0-9.]\+')
    echo "AGGIORNAMENTI ${RATE:-0}"
    [ -f "$CPU_FILE" ] && sed 's/^/CPU /' "$CPU_FILE"
    # Core della macchina: l'analisi divide per questo numero, per dare la CPU in percentuale
    # di tutta la macchina.
    echo "CORE $(nproc)"
    stop_all || exit 1
    rm -f "$CPU_FILE"
    echo "FERMATO"
    ;;
  # Registro dei tick dell'ultima prova di A o B, compresso, sull'uscita standard: campagna.sh
  # lo salva accanto al CSV della prova. Errore se il registro non c'è.
  registro)
    [ -s "$TICK_DIR/tick.csv" ] || exit 1
    gzip -n -c "$TICK_DIR/tick.csv"
    ;;
  # Solo lo scarto dell'orologio, che la campagna controlla prima di ogni prova.
  orologio)
    echo "OROLOGIO $(clock_offset_ms)"
    ;;
  *)
    usage
    exit 1
    ;;
esac
