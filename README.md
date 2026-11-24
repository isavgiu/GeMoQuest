# moq-game

Webapp e servizi per confrontare tre modalità di distribuzione delle posizioni nell'area
di interesse (AoI) di un client. Lo scenario di misura usa una mappa di 1000 × 1000 pixel,
un raggio di 140 pixel e bot aggiornati a 20 Hz. Il gioco, GeMoQuest, usa le stesse misure e
le stesse celle quadrate da 140 pixel del modello C, in una stanza separata.

Per aggiornare e avviare le due VM, seguire `AVVIO_CLIENT_SERVER.md`.

## Struttura

```text
server/       servizi Rust: server di A, relay di B e C, generatore dei bot, bot del gioco
client/       webapp React/TypeScript: gioco, pagina di prova e accesso alla rete
bench/        avvio delle prove, automazione del browser e analisi dei CSV
results/      dati grezzi, riepiloghi e log delle prove (esclusi da Git)
plot/         grafici PNG e PDF (esclusi da Git)
```

`server/src/aoi.rs` contiene la logica condivisa da A e B, senza codice di rete (i test sono
in `server/src/aoi/tests.rs`); gli eseguibili in `server/src/bin/` la collegano a WebSocket
(`ws_server.rs`) o a MoQ (`relay_aoi.rs`). Il generatore dei bot è in `server/src/bin/gen/`,
con un file per modello (`model_a.rs`, `model_b.rs`, `model_c.rs`) e le parti comuni in
`transport.rs` e `relay.rs`. Le celle di C sono definite in `server/src/spatial.rs` e, con lo
stesso arrotondamento, in `client/src/network/spatial.ts`.

Nel client, `client/src/network/relay.ts` apre la connessione al relay e
`client/src/network/cells.ts` pubblica e riceve le posizioni per celle (gioco e modello C).
La pagina di prova (`client/src/features/benchmark/bench.tsx`) è la stessa per tutti i
modelli; quello che cambia da un modello all'altro sta in `models.tsx`, lo scenario in
`scenario.ts` e il registratore delle misure in `recorder.ts`.

## Configurazioni

| Modello | Variante | Selezione e invio |
|---|---|---|
| A, WebSocket | `to_send` | A ogni tick di 50 ms, per ogni client solo le posizioni nel raggio arrivate dopo l'ultimo invio |
| A, WebSocket | `griglia` | Come `to_send`, ma con i bot delle celle esagonali toccate dal raggio (da 7 a 9, come C esagoni), senza distanza |
| B, MoQ con AoI | `to_send` | Stesso filtro di A, snapshot divisi in datagrammi QUIC |
| B, MoQ con AoI | `griglia` | Stessa griglia di A, snapshot divisi in datagrammi QUIC |
| C, MoQ ad aree | `quadrati` | Celle quadrate di lato 140: la propria e le 8 limitrofe |
| C, MoQ ad aree | `esagoni` | Celle esagonali intersecate dal raggio e `to_send` nel publisher |

In tutte le configurazioni ogni messaggio verso il client è un datagramma QUIC (B e C) o un
messaggio WebSocket (A).

### Formato dei messaggi

Ogni messaggio è un array JSON di voci, e ogni voce è un array `[id, x, y, t]`, dove `t` è
l'istante di invio del bot in millisecondi:

```json
[["e12",431.5,220.25,1762460000123.4],["e40",512,198.75,1762460000124.1]]
```

Lo usano i bot delle prove, il client simulato, gli snapshot di A e B e i datagrammi di C.
Le posizioni MoQ delle prove B/C restano datagrammi senza ritrasmissione; annunci e
sottoscrizioni continuano a usare il normale controllo del protocollo.

Il gioco conserva invece il comportamento del tirocinio: array di oggetti JSON come
`[{"id":"player-1","x":100,"y":200,"seq":0}]` e frame affidabili su stream, sia per
i giocatori sia per le gemme. Questa eccezione riguarda soltanto la scheda Gioco.

In GeMoQuest le gemme sono pubblicate da `game-bots` una volta sola per partita, e il relay
consegna l'ultimo frame a chi si iscrive dopo. Ogni client pubblica le proprie raccolte in
`spatial/{stanza}/collections/{id}`, traccia `collection` (frame `["gem-…","player-…"]`, tutti
nello stesso gruppo);
`game-bots` tiene il registro, per cui per ogni gemma vale la prima raccolta che riceve,
chiude la gemma raccolta e pubblica lo stato in `spatial/{stanza}/match` (traccia `state`).
Quando tutte le gemme sono state raccolte la partita finisce per tutti e vince chi ne ha
prese di più; dopo 5 s ne comincia un'altra. Le guardie non sono trasmesse: ogni client le
calcola dall'orario, per cui tutti le vedono nello stesso punto. Basta essere visti da una
guardia per essere eliminati; l'eliminato smette di pubblicare e sparisce dalle mappe degli
altri, ma le sue gemme restano in classifica.

### A e B

A ogni tick il server manda a ogni client uno snapshot con le posizioni da mandargli; se non
ce n'è nessuna, quel tick non parte niente. Non ci sono messaggi iniziali separati.

Come in un gioco reale, un bot o un client che esce dal gioco viene tolto: in A quando si
chiude la sua connessione WebSocket (tutti i bot che passavano da quella connessione), in B
quando finisce la sua traccia MoQ. Il server ricorda per ogni client le entità di cui gli ha
mandato almeno una posizione, anche se poi sono uscite dal suo raggio, e al tick successivo
manda la voce di rimozione `["e12"]`, con il solo id, a chi le conosceva. In A la voce di
rimozione è nello stesso messaggio dello snapshot; in B arriva in un frame della traccia
`aoi/nearby/{id}/removed`, su stream, perché una rimozione non si ripete e non deve andare
persa. Nelle prove nessun bot esce durante la misura, per cui le rimozioni non cambiano il
traffico misurato.

Il server manda solo le posizioni nuove (`to_send`): ricorda, per ogni client, l'istante
dell'ultima posizione che gli ha mandato di ogni bot. A ogni tick manda un bot solo se dal bot
è arrivato un messaggio nuovo dopo quell'invio; conta l'arrivo del messaggio, non le
coordinate, per cui un bot fermo che manda di nuovo la sua posizione viene rimandato. Un
client nuovo, o un bot che rientra nel raggio, riceve subito l'ultima posizione nota. Le
posizioni con un istante più vecchio di quella già nota vengono ignorate.

Nella selezione del payload il confronto con il dato già inviato precede il calcolo della
distanza, sia per i bot sia per gli altri client. Quando si muove l'osservatore, un controllo
separato aggiorna l'appartenenza all'AoI dei dati già inviati: questi controlli geometrici
servono a preservare uscita e rientro anche se il bot non ha mandato aggiornamenti nuovi.

Nella variante `griglia` il server tiene una tabella dalla cella ai bot che ci stanno, con le
celle esagonali del modello C (centri a 140 pixel). Quando arriva la posizione di un bot, il
bot passa nella cella della nuova posizione. A ogni tick il server prende le celle che il
cerchio del client tocca, le stesse a cui si iscrive il client di C esagoni (da 7 a 9, in
media 8,6), e manda i loro bot con una posizione nuova (`to_send`), senza calcolare la
distanza di ognuno: il client riceve anche i bot delle celle toccate fuori dal raggio, come in
C. Gli altri client si scelgono con la stessa regola, dalla cella della loro ultima posizione.
Chi non è più nelle celle toccate viene dimenticato, così quando torna vicino il client riceve
di nuovo la sua ultima posizione; come con il raggio, non riceve una voce di rimozione. Le
celle toccate contengono tutto il cerchio, per cui la griglia manda sempre almeno i bot che
manderebbe `to_send`. La scelta delle celle è `hex_cells_in_radius` in `server/src/spatial.rs`,
uguale a `hexCellsInRadius` del client.

In B lo snapshot di un tick può essere diviso in più datagrammi, tutti con lo stesso numero
di gruppo (il tick).

### C

Il relay è moq-relay senza modifiche e non esiste un server di gioco: ogni bot pubblica la
sua posizione nel broadcast `spatial/{stanza}/{cella}/{id}` della cella in cui si trova, un
datagramma ogni 50 ms, e il client si iscrive alle celle vicine. La variante `quadrati` usa
celle quadrate. La variante `esagoni` aggiunge la geometria esagonale e il controllo `to_send`
nel publisher. Quando un bot cambia cella chiude il broadcast vecchio e
ne apre uno nuovo. Le due varianti usano stanze distinte, `stanza-test-bench` e
`stanza-test-bench-esagoni`.

Il controllo è in `server/src/publication.rs`: un campionamento con un nuovo `t` imposta
`to_send = true`; l'invio riuscito lo riporta a `false`. Copie dello stesso campionamento
e dati più vecchi non riattivano il flag. Senza dati in attesa non viene inviato alcun
payload, nemmeno `[]`. Una scrittura fallita conserva il dato in attesa; una pubblicazione
nuova può inviare il dato corrente. Il relay resta privo di un filtro AoI centralizzato.

Non è un confronto delle coordinate: il generatore crea un nuovo `t` a ogni campionamento
e lo pubblica subito, senza un secondo tick di ricostruzione dello snapshot. Con le prove
attuali il flag torna quindi vero a ogni campionamento e non ci si deve aspettare un
risparmio aggiuntivo rispetto al solo cambio di geometria. Il controllo evita di ripubblicare
lo stesso aggiornamento quando non ne è arrivato uno nuovo.

In C il flag riguarda la pubblicazione condivisa, non una tabella di destinatari nel relay.
Un nuovo iscritto riceve il prossimo campionamento regolare anche se il bot è fermo, perché
il nuovo timestamp riattiva l'invio. Un publisher completamente silenzioso non fornisce
uno stato iniziale ai nuovi iscritti. Non sono introdotti frame affidabili, ACK o
ritrasmissioni per recuperarlo.

Gli esagoni sono regolari (flat-top), con 140 pixel fra i centri di due celle adiacenti e
lato `140 / √3`. Il client si iscrive a tutte le celle che intersecano il suo cerchio: da 7 a
9, in media 8,6. L'area coperta è circa 2,4 volte quella del cerchio, contro 2,9 delle 9 celle
quadrate. Le celle contengono anche bot fuori dal raggio: la pagina disegna solo
quelli entro 140 pixel.

### Comportamento del disegno

La pagina di prova ricorda l'ultima posizione ricevuta di ogni bot: un bot di cui non arriva
niente resta fermo dove era, senza scadenza. A ogni fotogramma si disegnano solo i bot la cui
ultima posizione è entro il raggio del client simulato. In C un bot che lascia le celle
osservate si toglie del tutto. In A e B un bot che esce dal raggio non manda più niente al
client, per cui resta disegnato nell'ultima posizione dentro il cerchio finché il client non
si allontana da quel punto. Un bot o un client uscito dal gioco si toglie del tutto: in A e B
quando arriva la sua voce di rimozione, in C e nel gioco quando il relay ritira il suo
annuncio. Il disegno non influisce sulle misure.

Con i datagrammi le posizioni perse non vengono ritrasmesse. In B con `to_send` ogni
messaggio di un bot si manda una volta sola: se quel datagramma va perso, il client non ha
la posizione finché dal bot non arriva un messaggio nuovo. In A non succede, perché TCP
ritrasmette. Nelle prove ogni bot manda 20 messaggi al secondo, per cui il messaggio nuovo
arriva entro 50 ms.

## Dipendenze e compilazione

Per i servizi sono necessari Rust 1.95 o successivo e i prerequisiti delle dipendenze
native QUIC/TLS. Su Ubuntu: `build-essential`, `pkg-config`, `cmake`, `clang`, `nasm`,
`ca-certificates` e `curl`. Per la webapp serve una versione di Node supportata da Vite 8
(Node 22.12 o successivo).

```bash
cd server
cargo test --release --locked
cargo clippy --all-targets -- -D warnings
cargo fmt --check
cargo build --release --locked
docker build -t moq-game-bench .
cd ../client
npm ci
npm test
npm run build
cd ..
python3 bench/test_varianti.py
```

Docker usa soltanto `server/` come contesto e copia gli eseguibili già compilati. Le
versioni delle dipendenze sono fissate nei lockfile. `server/vendor/moq-net` è la copia di
moq-net 0.3.7 con una correzione per i datagrammi; `client/patches/` contiene la correzione
di `@moq/net` applicata da `npm ci`.

Per avviare la webapp durante lo sviluppo:

```bash
cd client
npm run dev -- --host 127.0.0.1
```

Per servire la build: `python3 -m http.server 5173 --bind 127.0.0.1 --directory client/dist`.
Aprire `http://localhost:5173/?server=NOME_SERVER`; il parametro indica l'host dei servizi,
senza schema o porta. Le schede di C sono **C: MoQ (quadrati)** e **C: MoQ (esagoni)**.
Il gioco usa un relay sulla porta 443, con un timeout di inattività di 3 s (vedi
AVVIO_CLIENT_SERVER.md), e il processo `game-bots`, che pubblica le gemme e tiene il registro
delle raccolte; le prove usano WebSocket su TLS sulla porta 80 per A e QUIC sulla porta UDP
4443 per B e C.

## Avvio di una prova

La macchina dei servizi deve avere Docker, `chrony` e un certificato TLS valido in
`/etc/letsencrypt/live/NOME_SERVER/` (`fullchain.pem` e `privkey.pem`). La variabile
`CERT_DIR` indica un altro percorso. `MOQ_HOST` deve coincidere con l'host del certificato.

Da questa cartella sulla macchina dei servizi:

```bash
MOQ_HOST=NOME_SERVER bash bench/banco.sh controlla
MOQ_HOST=NOME_SERVER bash bench/banco.sh avvia a 100 100
MOQ_HOST=NOME_SERVER bash bench/banco.sh avvia a 100 100 griglia
MOQ_HOST=NOME_SERVER bash bench/banco.sh avvia b 100 100
MOQ_HOST=NOME_SERVER bash bench/banco.sh avvia b 100 100 griglia
MOQ_HOST=NOME_SERVER bash bench/banco.sh avvia c 100 100 quadrati
MOQ_HOST=NOME_SERVER bash bench/banco.sh avvia c 100 100 esagoni
MOQ_HOST=NOME_SERVER bash bench/banco.sh ferma
```

Ogni `avvia` sostituisce la prova precedente. Gli argomenti dopo il modello sono il numero
di bot, i bot avviati al secondo e la variante: per A e B `to_send`, predefinita, o
`griglia`, che arriva al server; per C `quadrati`, predefinita, o `esagoni`, che arriva al
generatore. Nel browser si sceglie la scheda del modello, uguale per le due varianti di A e
B, e si preme **Avvia**.

## Campagna automatica

Sulla macchina client servono Python con `playwright`, `numpy`, `scipy` e `matplotlib`,
Google Chrome, `chrony`, `curl` e, per uno schermo virtuale, `xvfb`. La macchina client
deve raggiungere i servizi e collegarsi via SSH senza password con una chiave dedicata. La
sincronizzazione degli orologi serve a confrontare gli istanti di invio e di arrivo. Prima e
dopo ogni prova la campagna misura anche direttamente lo scarto tra i due orologi attraverso
SSH (`bench/scarto_orologi.py`, che sulla macchina dei servizi richiede solo `python3`) e
l'analisi corregge le latenze con questa misura.

Esempio di `~/campagna/campagna.conf`:

```bash
SERVER_SSH="UTENTE@NOME_SERVER"
MOQ_HOST="NOME_SERVER"
SERVER_DIR="moq-game"
SSH_CHIAVE="$HOME/.ssh/campagna"
MODELLI="abc"
VARIANTI_AB="to_send griglia"
VARIANTI_C="quadrati esagoni"
VALORI_N="25 100 200 300 400 500 600 700 800 900 1000"
RAMPA_BOT_S="100"
WARMUP_S="30"
MISURA_S="120"
PYTHON="$HOME/campagna-venv/bin/python"
```

Avvio breve: `MAX_ESECUZIONI=1 bash bench/campagna.sh abc 25` esegue sei prove, una per
configurazione; con gli 11 valori di N una ripetizione comprende 66 prove. La campagna
serve `client/dist/`, avvia i servizi via SSH e salva in `results/` i CSV compressi
(`dati/`), gli aggregati (`risultati/`), il registro e i log. `CARTELLA` cambia la cartella
dei risultati; i grafici restano in `plot/`. Per fermarsi dopo la prova in corso si crea
`results/STOP` (o il file STOP nella cartella scelta), da togliere prima di riprendere.

Analisi manuale:

```bash
python3 bench/analizza_misure.py results/dati results/risultati 120 30
python3 bench/grafici_tesi.py results/risultati/riepilogo.csv plot/tesi --da 100
```

Il secondo comando disegna i grafici del capitolo dei risultati della tesi a partire dal
riepilogo, considerando i valori di N da 100 in su.

### CSV e analisi

Il CSV di una prova ha una riga per ogni posizione ricevuta (`arrival_ms`, `message`,
`message_bytes`, `id`, `x`, `y`, `t_ms`, `group`, `event`). Un messaggio senza posizioni (gli
snapshot vuoti del formato precedente) è una riga senza posizione, così il messaggio e i suoi
byte si contano lo stesso. Le righe `sent` sono
i messaggi mandati dal client; le righe `start` ed `end` segnano l'inizio e la fine regolare
della prova. La prova comincia con l'arrivo del primo dato e dura il warm-up più la misura.

L'analisi scarta una prova senza la riga `end` e, da N = 50 in su, una prova con più di 2
secondi senza dati ricevuti. Con le traiettorie dello scenario non succede in una prova
regolare: con N = 50 il client resta al massimo 0,9 s senza bot nel raggio, da N = 100 mai.
Per ogni configurazione l'analisi scarta poi, nell'ordine, le prove con la latenza end-to-end
media fuori da [Q1 - 3 IQR, Q3 + 3 IQR], quelle in cui lo scarto tra gli orologi misurato prima
e dopo la prova è cambiato di oltre 0,5 ms e quelle con la latenza senza attesa a più di 0,5 ms
dalla mediana delle prove rimaste. Il motivo di ogni scarto è in `scartati.csv`. Per la latenza conta ogni posizione nuova, compresa la prima
ricevuta di ogni bot; le ripetizioni della stessa posizione non contano. Il grafico dei
messaggi al secondo usa la scala logaritmica quando c'è C. La CPU di client e server è in percentuale di
tutta la macchina, cioè divisa per i suoi core (100% vuol dire la macchina occupata per
intero), come nei risultati del tirocinio. I core sono registrati in ogni file `cpu_*.csv`;
i file senza questa colonna usano i core del testbed, 8 per il client e 4 per il server. I CSV delle prove precedenti,
senza colonna `event`, restano leggibili: lì la prova comincia al primo messaggio ricevuto.
Lo stesso file `cpu_*.csv` ha anche la memoria (`ram_mb`, in MiB): per il server la memoria
residente del processo, per il client la memoria proporzionale (Pss) dei processi di Chrome.

In A e B il server scrive il registro dei tick (variabile `REGISTRO_TICK`): una riga per ogni
voce mandata, con l'istante di invio dello snapshot, l'id e l'istante `t` della posizione e
l'istante in cui il server l'ha ricevuta. La campagna lo salva accanto al CSV della prova
(`tick_<nome del CSV>.gz`) e l'analisi divide la latenza end-to-end nel tragitto dal bot al
server, nell'attesa del tick e nel tragitto dal server al client. La latenza senza attesa del
tick è la somma dei due tragitti; in C, che non ha il tick, è la latenza end-to-end. Le prove
senza registro non hanno queste latenze.

## Verifiche della revisione

Sono stati superati 24 test della libreria Rust (compilata con un manifest temporaneo senza
le dipendenze native dei servizi), 11 test del client e 8 test Python dell'analisi. Un test
di rete con trasporto simulato verifica gli oggetti JSON su stream del gioco e le tuple
su datagrammi di C. Sono riusciti anche la build TypeScript/Vite, `cargo fmt --check`
e `cargo check --locked --offline --all-targets` con la toolchain locale.

L'avvio completo dei servizi QUIC/TLS, Docker e le campagne su Linux non sono stati eseguiti
in questo ambiente. Non sono inclusi nuovi risultati sperimentali.
