"""Scarto tra l'orologio della macchina dei server e quello di questa macchina, misurato direttamente.

    python3 bench/scarto_orologi.py <utente@macchina dei server | locale> [chiave SSH]

Stampa una riga «SCARTO <scarto_ms> <andata_e_ritorno_ms>», dove lo scarto è l'ora della
macchina dei server meno quella di questa macchina, oppure «SCARTO sconosciuto sconosciuto»
se la misura non riesce.

Sulla macchina dei server si avvia, attraverso SSH, un piccolo programma che a ogni riga
ricevuta risponde con la propria ora. Per ogni scambio si leggono l'ora di invio t1 e di
arrivo della risposta t4 su questa macchina e l'ora t della macchina dei server: lo scarto è
t − (t1 + t4) / 2, con un errore al massimo pari a metà del tempo di andata e ritorno. Si
tiene lo scambio con l'andata e ritorno più breve, che è quello meno disturbato da attese.
"""

import subprocess
import sys
import time

# Programma eseguito sulla macchina dei server: per ogni riga letta scrive l'ora in ms.
HOST_PROGRAM = (
    "import sys, time\n"
    "while sys.stdin.readline():\n"
    '    print("%.6f" % (time.time() * 1000), flush=True)\n'
)
SAMPLES = 30
# I primi scambi servono solo ad avviare il programma e la connessione e non si contano.
WARMUP = 3


def measure(command, samples=SAMPLES):
    """Scarto (ms) e andata e ritorno (ms) dello scambio più rapido con il programma avviato da command."""
    proc = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True, bufsize=1)
    best = None
    try:
        for i in range(WARMUP + samples):
            t1 = time.time() * 1000
            proc.stdin.write("t\n")
            proc.stdin.flush()
            line = proc.stdout.readline()
            t4 = time.time() * 1000
            if not line:
                raise RuntimeError("il programma sulla macchina dei server non risponde")
            if i < WARMUP:
                continue
            rtt = t4 - t1
            offset = float(line) - (t1 + t4) / 2
            if best is None or rtt < best[1]:
                best = (offset, rtt)
    finally:
        proc.stdin.close()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
    return best


def command_for(target, key=None):
    """Comando che avvia il programma sulla macchina dei server, o qui con target «locale»."""
    if target == "locale":
        return [sys.executable, "-u", "-c", HOST_PROGRAM]
    ssh = ["ssh", "-T", "-o", "BatchMode=yes", "-o", "ConnectTimeout=20"]
    if key:
        ssh += ["-i", key, "-o", "IdentitiesOnly=yes"]
    # SSH passa il comando a una shell sulla macchina dei server: il programma va tra apici.
    return ssh + [target, "python3 -u -c '" + HOST_PROGRAM + "'"]


def main():
    if len(sys.argv) < 2:
        print(__doc__.strip().splitlines()[2].strip())
        sys.exit(2)
    target = sys.argv[1]
    key = sys.argv[2] if len(sys.argv) > 2 and sys.argv[2] else None
    try:
        offset, rtt = measure(command_for(target, key))
        print(f"SCARTO {offset:.3f} {rtt:.3f}")
    except Exception:
        print("SCARTO sconosciuto sconosciuto")


if __name__ == "__main__":
    main()
