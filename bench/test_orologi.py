"""Test della misura diretta dello scarto tra gli orologi: python3 bench/test_orologi.py

La funzione dell'analisi si prende da analizza_misure.py senza importarlo, così i test non
hanno bisogno di numpy, scipy o matplotlib.
"""

import ast
import csv
import os
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import scarto_orologi  # noqa: E402
import numpy  # noqa: E402


def analysis_functions():
    """clock_corrections e measured di analizza_misure.py, eseguite in un namespace a parte."""
    tree = ast.parse(Path(__file__).with_name("analizza_misure.py").read_text(encoding="utf-8"))
    nodes = [n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name in ("clock_corrections", "measured")]
    namespace = {"csv": csv, "os": os}
    exec(compile(ast.Module(body=nodes, type_ignores=[]), "analizza_misure.py", "exec"), namespace)
    return namespace["clock_corrections"]


def filter_function():
    """unstable_or_distant di analizza_misure.py con le sue due soglie."""
    tree = ast.parse(Path(__file__).with_name("analizza_misure.py").read_text(encoding="utf-8"))
    names = ("SALTO_OROLOGIO_MS", "DISTANZA_MEDIANA_MS")
    nodes = [n for n in tree.body
             if (isinstance(n, ast.FunctionDef) and n.name == "unstable_or_distant")
             or (isinstance(n, ast.Assign) and any(getattr(t, "id", None) in names for t in n.targets))]
    namespace = {"np": numpy}
    exec(compile(ast.Module(body=nodes, type_ignores=[]), "analizza_misure.py", "exec"), namespace)
    return namespace["unstable_or_distant"]


HEADER = "data,esecuzione,N,modello,esito,file,pubblicati,aggiornamenti_s,orologio_client_ms,orologio_server_ms,durata_s"


class MisuraDiretta(unittest.TestCase):
    def test_misura_lo_scarto_di_un_orologio_spostato(self):
        # Il programma «remoto» ha l'orologio avanti di 2,5 ms.
        program = scarto_orologi.HOST_PROGRAM.replace("time.time() * 1000", "time.time() * 1000 + 2.5")
        offset, rtt = scarto_orologi.measure([sys.executable, "-u", "-c", program])
        self.assertAlmostEqual(offset, 2.5, delta=0.2)
        self.assertGreater(rtt, 0)

    def test_in_locale_lo_scarto_e_nullo(self):
        offset, _ = scarto_orologi.measure(scarto_orologi.command_for("locale"))
        self.assertAlmostEqual(offset, 0.0, delta=0.2)

    def test_il_programma_sopravvive_alla_shell_remota(self):
        # SSH passa l'ultimo argomento a una shell: gli apici devono restare validi.
        command = scarto_orologi.command_for("utente@host", "/chiave")
        self.assertIn("-i", command)
        offset, _ = scarto_orologi.measure(["bash", "-c", command[-1]])
        self.assertAlmostEqual(offset, 0.0, delta=0.2)

    def test_senza_risposta_lo_scarto_e_sconosciuto(self):
        with self.assertRaises(RuntimeError):
            scarto_orologi.measure([sys.executable, "-c", "pass"])


class CorrezioneNellAnalisi(unittest.TestCase):
    def registro(self, rows, header):
        folder = tempfile.mkdtemp()
        with open(os.path.join(folder, "registro.csv"), "w") as f:
            f.write(header + "\n")
            for row in rows:
                f.write(row + "\n")
        return folder

    def test_la_misura_diretta_vale_piu_di_chrony(self):
        header = HEADER + ",scarto_host_prima_ms,scarto_host_dopo_ms,andata_ritorno_prima_ms,andata_ritorno_dopo_ms"
        folder = self.registro([
            # Server avanti di 1 e di 2 ms: la correzione è il contrario della media.
            "x,1,25,a_to_send,ok,uno.csv.gz,25,500,0.3,-0.2,170,1.0,2.0,0.8,0.9",
            # Manca la misura dopo la prova: vale quella di prima.
            "x,1,25,b_to_send,ok,due.csv.gz,25,500,0.3,-0.2,170,-0.5,sconosciuto,0.8,sconosciuto",
            # Nessuna misura diretta: si torna agli scarti di chrony.
            "x,1,25,c_quadrati,ok,tre.csv.gz,25,500,0.3,-0.2,170,sconosciuto,sconosciuto,sconosciuto,sconosciuto",
        ], header)
        corrections, sources, jumps = analysis_functions()(folder)
        self.assertAlmostEqual(corrections["uno.csv"], -1.5)
        self.assertAlmostEqual(corrections["due.csv"], 0.5)
        self.assertAlmostEqual(corrections["tre.csv"], 0.5)
        self.assertEqual(sources, {"diretta": 2, "chrony": 1})
        # Il cambio dello scarto durante la prova si conosce solo con entrambe le misure.
        self.assertEqual(jumps, {"uno.csv": 1.0})

    def test_registro_delle_campagne_precedenti(self):
        folder = self.registro(["x,1,25,a_to_send,ok,uno.csv.gz,25,500,-0.4,0.1,170"], HEADER)
        corrections, sources, _ = analysis_functions()(folder)
        self.assertAlmostEqual(corrections["uno.csv"], -0.5)
        self.assertEqual(sources, {"diretta": 0, "chrony": 1})


class ProveScartate(unittest.TestCase):
    def test_orologio_instabile_e_latenza_lontana_dalla_mediana(self):
        values = [2.0, 2.1, 2.2, 2.9, 1.9]
        runs = [{"name": f"p{i}.csv.gz", "means": {"senza_attesa_ms": v}} for i, v in enumerate(values)]
        # p1 ha lo scarto cambiato di 0,7 ms; la mediana delle altre è 2,1 ms, da cui p3 dista 0,8 ms.
        flagged = filter_function()(runs, {"p0.csv": 0.1, "p1.csv": 0.7})
        self.assertEqual(sorted(flagged), [1, 3])
        self.assertIn("orologi", flagged[1])
        self.assertIn("mediana", flagged[3])

    def test_prove_regolari_restano(self):
        runs = [{"name": f"p{i}.csv.gz", "means": {"senza_attesa_ms": v}} for i, v in enumerate([2.0, 2.3, 1.8])]
        self.assertEqual(filter_function()(runs, {}), {})


if __name__ == "__main__":
    unittest.main()
