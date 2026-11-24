# Aggiornamento e avvio sulle due VM

Questa guida usa le macchine indicate nei log `CLIENT.txt` e `SERVER.txt`:

| Ruolo | Accesso SSH | Responsabilità |
|---|---|---|
| PC Windows | PowerShell di Isabella | Trasferimento ZIP e browser per le prove manuali |
| CLIENT | `ivargiu@192.168.17.140` | Pagina web, browser della campagna, CSV e analisi |
| SERVER | `ubuntu@130.136.223.218` | Server A, relay B/C, generatori e Docker |

Il nome da usare per le connessioni TLS ai servizi è `tesi-ivargiu.ddns.net`.
L'IP è utilizzato per SSH; il browser e i generatori usano il nome del certificato.

## Che cosa è successo nei log

- Sono state estratte versioni diverse nella stessa cartella: `rust/` e i file web nella radice appartengono alla struttura vecchia; `server/`, `client/` e `bench/` a quella nuova.
- Sul CLIENT il comando `unzip ... -d ~~` ha estratto il progetto nella cartella letterale `~~`, non nella home.
- Sul SERVER l'immagine Docker contiene ancora il server vecchio: lo dimostra il log senza la riga `Invio: solo le posizioni nuove (to_send)`. Lo script nuovo rileva questa differenza e ferma la prova.
- Il Dockerfile nuovo è in `server/` e copia programmi già compilati da `server/target/release/`. Occorre compilare prima Rust e poi costruire l'immagine Docker. `docker tag` cambia il nome dell'immagine, senza ricompilare il programma.
- Il percorso del banco è `~/moq-game/bench/banco.sh`. Da `~/moq-game` si usa `bash bench/banco.sh`; da `~/moq-game/bench` si usa `bash banco.sh`.

Il gioco di questo ZIP è stato ripristinato: oggetti JSON con `seq` e frame su stream, come nella versione di partenza. B/C delle prove mantengono i datagrammi; A/B mantengono il prefiltro aggiornato e C/esagoni il proprio `to_send` nel publisher.

## 1. Trasferisci il nuovo ZIP da Windows

Salva lo ZIP di questa revisione con questo nome:

```text
C:\Users\Isabella\Downloads\moq-game-aggiornato.zip
```

Apri **PowerShell su Windows**, dove il prompt comincia con `PS C:\...`, ed esegui:

```powershell
scp "$env:USERPROFILE\Downloads\moq-game-aggiornato.zip" ivargiu@192.168.17.140:moq-game-aggiornato.zip
scp "$env:USERPROFILE\Downloads\moq-game-aggiornato.zip" ubuntu@130.136.223.218:moq-game-aggiornato.zip
```

I due trasferimenti devono terminare al 100%. Un percorso `C:\Users\...` appartiene a Windows: questi due comandi non vanno incollati nel terminale Ubuntu. Usano l'autenticazione SSH già impiegata nei log.

## 2. Aggiorna il SERVER

Da PowerShell collegati:

```powershell
ssh ubuntu@130.136.223.218
```

Ora il prompt deve essere `ubuntu@tesi-ivargiu:...$`. Ferma i container delle vecchie prove, se presenti:

```bash
for moq_container in bench-gen bench-server; do
  if docker container inspect "$moq_container" >/dev/null 2>&1; then
    docker rm -f "$moq_container"
  fi
done
```

Se una campagna è ancora attiva, fermala prima di aggiornare le cartelle. Per una campagna lanciata in primo piano usa Ctrl+C nel suo terminale e attendi la chiusura.

Esegui questo blocco completo. Estrae prima in una cartella temporanea e conserva la cartella precedente in un backup nuovo:

```bash
bash <<'BASH'
set -euo pipefail
cd "$HOME"
unzip -tqq "$HOME/moq-game-aggiornato.zip"
moq_stage=$(mktemp -d "$HOME/moq-game-nuovo.XXXXXX")
unzip -q "$HOME/moq-game-aggiornato.zip" -d "$moq_stage"
test -f "$moq_stage/moq-game/bench/banco.sh"
test -f "$moq_stage/moq-game/server/Cargo.toml"
test -f "$moq_stage/moq-game/client/dist/index.html"
if [ -d "$HOME/moq-game" ]; then
  moq_backup=$(mktemp -d "$HOME/moq-game-backup.XXXXXX")
  mv "$HOME/moq-game" "$moq_backup/moq-game"
  printf 'Vecchio progetto conservato in: %s/moq-game\n' "$moq_backup"
fi
mv "$moq_stage/moq-game" "$HOME/moq-game"
rmdir "$moq_stage"
BASH
cd "$HOME/moq-game"
ls
```

Devono comparire `server`, `client` e `bench`. Se il blocco segnala un errore, risolvilo prima di proseguire. I dati e i risultati presenti nella cartella precedente rimangono nel backup stampato.

## 3. Compila i programmi e ricostruisci l'immagine sul SERVER

Sempre sul SERVER, installa i prerequisiti e la toolchain richiesta dal progetto:

```bash
sudo apt update
sudo apt install -y build-essential pkg-config cmake clang nasm ca-certificates curl unzip
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal --default-toolchain 1.95.0
source "$HOME/.cargo/env"
rustc +1.95.0 --version
cargo +1.95.0 --version
```

La versione Rust richiesta è 1.95. La procedura di installazione è quella di [rustup](https://rust-lang.org/tools/install/).

Compila i sorgenti nuovi, poi costruisci l'immagine dalla cartella `server/`:

```bash
cd "$HOME/moq-game/server"
cargo +1.95.0 build --release --locked --jobs 2
```

Attendi `Finished release` prima del prossimo comando:

```bash
docker build -t moq-game-bench .
```

Questo Dockerfile copia tutti e cinque i programmi compilati: `ws-server`, `moq-relay-aoi`, `moq-relay`, `gen` e `game-bots`. La prima compilazione può richiedere diversi minuti.

Controlla i certificati già presenti sul SERVER:

```bash
sudo test -r /etc/letsencrypt/live/tesi-ivargiu.ddns.net/fullchain.pem && echo 'Certificato presente'
sudo test -r /etc/letsencrypt/live/tesi-ivargiu.ddns.net/privkey.pem && echo 'Chiave presente'
sudo openssl x509 -in /etc/letsencrypt/live/tesi-ivargiu.ddns.net/fullchain.pem -noout -dates -subject
```

Il certificato deve essere valido alla data della prova. Non occorre creare certificati locali mkcert per questa configurazione con dominio pubblico.

## 4. Avvia una prima prova sul SERVER

```bash
cd "$HOME/moq-game"
export MOQ_HOST=tesi-ivargiu.ddns.net
bash bench/banco.sh controlla
bash bench/banco.sh avvia a 100 25
```

Il primo comando di banco deve terminare con `OK`; il secondo con una riga simile a:

```text
PRONTO modello=a variante=to_send N=100 pubblicati=100
```

Gli argomenti sono: modello, numero dei bot, bot avviati al secondo e la variante: per A e B `to_send` (predefinita) o `griglia`, per C `quadrati` (predefinita) o `esagoni`. Il comando avvia sia il servizio sia il generatore. Non occorre lanciare un altro `gen` a mano.

Se torna l'errore sull'immagine aggiornata, controlla di aver compilato `~/moq-game/server` e costruito l'immagine `moq-game-bench` dalla stessa cartella. Il banco elimina i container di una prova fallita: per questo dopo l'errore `docker logs bench-server` può rispondere che il container non esiste.

## 5. Aggiorna il CLIENT

Apri un altro PowerShell e collegati alla macchina CLIENT:

```powershell
ssh ivargiu@192.168.17.140
```

Il prompt deve essere `ivargiu@tesi:...$`. Esegui lo stesso blocco `bash <<'BASH' ... BASH` del punto 2: lo ZIP è già stato copiato anche in questa home dal punto 1. Poi verifica:

```bash
cd "$HOME/moq-game"
ls client/dist/index.html bench/campagna.sh bench/prova_browser.py
```

Se non hai `unzip`, installalo con `sudo apt install unzip` e ripeti il blocco di aggiornamento. La copia è nuova: non usare `unzip -o` sopra la vecchia cartella e non aggiungere un secondo `~` dopo `-d`.

Il nuovo ZIP contiene già `client/dist/` ricompilata. Per avviare la pagina non serve installare Node sul CLIENT. Se cambi i sorgenti, invece, occorrono Node 22.12+ o Node 24 e i comandi `npm ci` e `npm run build`, eseguiti dentro `~/moq-game/client`.

## 6. Apri la pagina per una prova manuale da Windows

Apri un terzo **PowerShell su Windows** e crea un collegamento SSH con inoltro della porta:

```powershell
ssh -L 15173:127.0.0.1:5173 ivargiu@192.168.17.140
```

Nel terminale CLIENT appena aperto esegui:

```bash
python3 -m http.server 5173 --bind 127.0.0.1 --directory "$HOME/moq-game/client/dist"
```

Lascia aperto questo terminale. Sul PC Windows apri Chrome a questo indirizzo:

```text
http://localhost:15173/?server=tesi-ivargiu.ddns.net&warmup=3&misura=30
```

Il tunnel serve la pagina dal CLIENT. Chrome si collega ai servizi del SERVER usando il dominio indicato nell'URL. Per la prima prova, già avviata al punto 4, scegli **A: WebSocket** e premi **Avvia**. Dopo circa 34 secondi compare **Scarica CSV**.

Se usi il desktop grafico della VM CLIENT, puoi aprire Chrome direttamente lì a `http://localhost:5173/?server=tesi-ivargiu.ddns.net&warmup=3&misura=30`, senza tunnel.

## 7. Scegli le altre configurazioni

Questi comandi si eseguono sul **SERVER**, da `~/moq-game`. Prima, in ogni nuova sessione SSH, imposta:

```bash
export MOQ_HOST=tesi-ivargiu.ddns.net
```

Scegli **un comando per volta**. Ogni `avvia` ferma la prova precedente:

| Configurazione | Comando sul SERVER | Scheda del browser |
|---|---|---|
| A to_send | `bash bench/banco.sh avvia a 100 25` | A: WebSocket |
| A griglia | `bash bench/banco.sh avvia a 100 25 griglia` | A: WebSocket |
| B to_send | `bash bench/banco.sh avvia b 100 25` | B: MoQ (server AoI) |
| B griglia | `bash bench/banco.sh avvia b 100 25 griglia` | B: MoQ (server AoI) |
| C quadrati | `bash bench/banco.sh avvia c 100 25 quadrati` | C: MoQ (quadrati) |
| C esagoni | `bash bench/banco.sh avvia c 100 25 esagoni` | C: MoQ (esagoni) |

Per i CSV di A e B scaricati a mano, aggiungi la variante dopo il prefisso del modello (`bench_ws_to_send_...` o `bench_ws_griglia_...`), come fa la campagna: la pagina non sa quale variante gira sul server, e i file senza variante appartengono alla versione tolta e l'analisi li ignora.

Per fermare i servizi delle prove:

```bash
bash bench/banco.sh ferma
```

Per i log di una prova ancora attiva:

```bash
docker logs --tail 30 bench-server
docker logs --tail 30 bench-gen
```

## 8. Avvia il gioco

Il gioco usa il relay sulla porta 443; le prove B/C usano 4443. Sul **SERVER** esegui:

```bash
docker run -d --name game-relay --network host \
  -v /etc/letsencrypt:/etc/letsencrypt:ro \
  moq-game-bench moq-relay \
  --listen 0.0.0.0:443 --connect-bind 0.0.0.0:0 \
  --listen-tls-cert /etc/letsencrypt/live/tesi-ivargiu.ddns.net/fullchain.pem \
  --listen-tls-key /etc/letsencrypt/live/tesi-ivargiu.ddns.net/privkey.pem \
  --auth-public 'anon/**' \
  --quic-idle-timeout 3s --quic-keep-alive 1s

docker run -d --name game-bots --network host \
  -e MOQ_HOST=tesi-ivargiu.ddns.net \
  moq-game-bench game-bots
```

Le ultime due opzioni del relay servono per i client che cadono senza chiudere la connessione: dopo 3 s senza pacchetti il relay chiude la sessione e ritira gli annunci, per cui il giocatore sparisce dalle mappe degli altri. Il relay manda un ping ogni secondo, così i client attivi ma silenziosi, come `game-bots` dopo aver pubblicato le gemme, restano collegati. I relay delle prove non usano queste opzioni.

Nella pagina scegli **Gioco**. Muoviti con WASD o con le frecce. Per due giocatori apri due schede con lo stesso URL. Per diagnosticare un mancato avvio usa `docker logs game-relay` e `docker logs game-bots`.

Per fermare e rimuovere i due container del gioco, anche prima di riavviarli con lo stesso nome:

```bash
docker rm -f game-bots game-relay
```

## 9. Campagna automatica, dopo la prima prova manuale

La campagna si esegue sul **CLIENT Ubuntu**, non in PowerShell. Ferma prima il server HTTP manuale con Ctrl+C nel suo terminale: la campagna serve da sola `client/dist/`.

Sul CLIENT prepara Python e le dipendenze:

```bash
sudo apt update
sudo apt install -y python3-venv xvfb chrony curl
python3 -m venv "$HOME/campagna-venv"
"$HOME/campagna-venv/bin/pip" install playwright numpy scipy matplotlib
command -v google-chrome
```

Se l'ultimo comando non trova Google Chrome, puoi installarlo dal pacchetto ufficiale
per Ubuntu descritto nella [guida di Google](https://support.google.com/chrome/answer/95346?hl=it&co=GENIE.Platform%3DDesktop):

```bash
curl -fLo /tmp/moq-google-chrome.deb https://dl.google.com/linux/direct/google-chrome-stable_current_amd64.deb
sudo apt install -y /tmp/moq-google-chrome.deb
```

La chiave dedicata mostrata nei log è `~/.ssh/campagna`. Controlla l'accesso dal CLIENT al SERVER:

```bash
ssh -i "$HOME/.ssh/campagna" -o IdentitiesOnly=yes -o BatchMode=yes ubuntu@130.136.223.218 'echo SSH_OK'
```

Deve stampare `SSH_OK` senza chiedere password. La campagna usa la stessa chiave.

Prepara una configurazione separata, lasciando intatta quella eventualmente esistente:

```bash
mkdir -p "$HOME/campagna"
cat > "$HOME/campagna/campagna-aggiornata.conf" <<'CONF'
SERVER_SSH="ubuntu@130.136.223.218"
MOQ_HOST="tesi-ivargiu.ddns.net"
SERVER_DIR="moq-game"
SSH_CHIAVE="$HOME/.ssh/campagna"
VARIANTI_AB="to_send griglia"
VARIANTI_C="quadrati esagoni"
RAMPA_BOT_S="25"
WARMUP_S="3"
MISURA_S="30"
PYTHON="$HOME/campagna-venv/bin/python"
USA_XVFB="1"
CONF
cd "$HOME/moq-game"
CONFIG="$HOME/campagna/campagna-aggiornata.conf" MAX_ESECUZIONI=1 bash bench/campagna.sh abc 25
```

Questa è una campagna breve di sei prove, una per configurazione. Per le misure della tesi usa poi i tempi previsti dalla metodologia, per esempio 30 secondi di warm-up e 120 secondi di misura.

I risultati sono in `~/moq-game/results/` e i grafici in `~/moq-game/plot/`. Il banco richiede Docker utilizzabile dall'utente SERVER, come già avveniva nei log. Gli orologi devono rispettare la soglia della campagna; se compare un errore di sincronizzazione, controlla `chronyc tracking` su entrambe le VM.

## Controlli se non arrivano dati

- Sul CLIENT, `getent ahostsv4 tesi-ivargiu.ddns.net` deve risolvere l'indirizzo del SERVER indicato nei log, `130.136.223.218`, se non è cambiato.
- A usa TCP 80 con TLS; B/C usano UDP 4443; il gioco usa UDP 443. Queste porte devono essere raggiungibili dalla macchina che esegue Chrome. Un controllo di una porta TCP non verifica il traffico QUIC/UDP.
- La pagina deve usare il parametro `server=tesi-ivargiu.ddns.net`, senza schema o porta nel valore del parametro.
- `PRONTO` indica che servizio e generatore sono partiti. Il browser deve poi usare la scheda corrispondente e ricevere dati.
- Se il trasferimento SSH al CLIENT va in timeout, ripristina prima la raggiungibilità della sua rete, come per la connessione già utilizzata nei log.

Queste istruzioni sono state ricavate dai log e dai sorgenti aggiornati. Non sono stati eseguiti comandi sulle due VM durante la preparazione della guida.
