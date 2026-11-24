"""Test dell'analisi e dei nomi dei CSV: python3 bench/test_varianti.py

Le funzioni si prendono dai file veri (prova_browser.py e analizza_misure.py) senza importarli,
così i test non hanno bisogno di numpy, scipy, matplotlib o del browser.
"""

import ast
import csv
import glob
import gzip
import hashlib
import io
import math
import os
import re
import tempfile
import unittest
from pathlib import Path


def functions_from(filename, names, constants):
    """Funzioni `names` e costanti `constants` del file, eseguite in un namespace a parte."""
    tree = ast.parse(Path(__file__).with_name(filename).read_text(encoding="utf-8"))
    nodes = [
        n
        for n in tree.body
        if (isinstance(n, ast.FunctionDef) and n.name in names)
        or (isinstance(n, ast.Assign) and any(isinstance(t, ast.Name) and t.id in constants for t in n.targets))
    ]
    namespace = dict(globals())
    exec(compile(ast.Module(body=nodes, type_ignores=[]), filename, "exec"), namespace)
    return namespace


class VariantiTest(unittest.TestCase):
    def test_nomi_dei_file_scaricati(self):
        stem = functions_from("prova_browser.py", {"file_stem"}, {"PREFIX"})["file_stem"]
        self.assertEqual(stem("a", "to_send", "bench_ws_2026-11-11.csv"), "bench_ws_to_send_2026-11-11")
        self.assertEqual(stem("b", "griglia", "bench_aoi_moq_2026-11-11.csv"), "bench_aoi_moq_griglia_2026-11-11")
        self.assertEqual(stem("c", "esagoni", "bench_cellsub_esagoni_2026-11-11.csv"), "bench_cellsub_esagoni_2026-11-11")
        self.assertEqual(stem("c", "quadrati", "bench_cellsub_2026-11-11.csv"), "bench_cellsub_2026-11-11")

    def test_solo_le_sei_configurazioni(self):
        ns = functions_from(
            "analizza_misure.py",
            {"find_files", "read_bytes", "variant_series", "tick_log_path"},
            {"MODEL", "MODEL_VARIANTS", "VARIANT_NAME"},
        )
        with tempfile.TemporaryDirectory() as folder:
            names = ["ws_to_send", "ws_griglia", "aoi_moq_to_send", "aoi_moq_griglia", "cellsub", "cellsub_esagoni"]
            # A e B senza variante sono file della versione tolta; gli altri sono nomi di varianti
            # che non esistono. Vanno ignorati tutti.
            names += ["ws", "aoi_moq", "ws_legacy", "cellsub_to_send", "cellsub_griglia", "ws_esagoni"]
            for i, name in enumerate(names):
                Path(folder, f"bench_{name}_2026-11-11_N100_run1.csv").write_text(str(i))
            files, _ = ns["find_files"](folder)
            expected = {(m, v, 100) for m, vs in ns["MODEL_VARIANTS"].items() for v in vs}
            self.assertEqual(set(files), expected)
            self.assertEqual(
                set(files),
                {("A", "to_send", 100), ("A", "griglia", 100), ("B", "to_send", 100), ("B", "griglia", 100), ("C", "quadrati", 100), ("C", "esagoni", 100)},
            )
            self.assertEqual([key for key, _ in ns["variant_series"]("A")], [("A", "to_send"), ("A", "griglia")])
            self.assertEqual([key for key, _ in ns["variant_series"]("C")], [("C", "quadrati"), ("C", "esagoni")])


class SampleArray(list):
    def reshape(self, *shape):
        return self


class SampleNumpy:
    """Il minimo di numpy che serve a samples_of."""

    @staticmethod
    def array(values, **kwargs):
        return SampleArray(values)


FIELDS = ["arrival_ms", "message", "message_bytes", "id", "x", "y", "t_ms", "group", "event"]


def marker(event, when):
    return dict(arrival_ms=when, message=-2 if event == "start" else -3, message_bytes=0, event=event)


def snapshots(start, end, step=50, first=0):
    """Uno snapshot ogni `step` ms con un bot a 10 pixel dal client, ricevuto 1 ms dopo l'invio."""
    rows = []
    for i, t in enumerate(range(start, end, step)):
        angle = 2 * math.pi * ((t / 1000) % 60) / 60
        x, y = 500 + 300 * math.cos(angle) + 10, 500 + 300 * math.sin(angle)
        rows.append(dict(arrival_ms=t, message=first + i, message_bytes=40, id="e0", x=x, y=y, t_ms=t - 1, event="data"))
    return rows


class MisureTest(unittest.TestCase):
    def setUp(self):
        self.ns = functions_from(
            "analizza_misure.py",
            {"samples_of", "read_bytes", "snapshot_key", "number", "observer", "tick_log_path", "read_tick_log"},
            {"SKIP_S", "MEASURE_S", "WINDOW_S", "GAP_S", "VIEW_RADIUS", "RADIUS_TOLERANCE", "WORLD", "ORBIT", "PERIOD_S"},
        )
        self.ns["np"] = SampleNumpy

    def samples(self, rows, model="A", variant="to_send", n=100, fields=FIELDS, tick_log=None):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder, "sample.csv")
            if tick_log is not None:
                with gzip.open(Path(folder, "tick_sample.csv.gz"), "wt", encoding="utf-8") as f:
                    f.write("tick,client,invio_ms,id,t_ms,ricezione_ms\n" + "".join(line + "\n" for line in tick_log))
            with path.open("w", newline="", encoding="utf-8") as f:
                writer = csv.DictWriter(f, fields)
                writer.writeheader()
                writer.writerows(rows)
            return self.ns["samples_of"](str(path), model, variant, n)

    def test_messaggi_e_banda_per_finestra(self):
        rows = [marker("start", 0), *snapshots(0, 150000), marker("end", 150000)]
        data, reason = self.samples(rows)
        self.assertIsNone(reason)
        self.assertEqual(len(data["messages_s"]), 120)
        self.assertTrue(all(value == 20 for _, value in data["messages_s"]))
        self.assertAlmostEqual(sum(v for _, v in data["bandwidth_kib_s"]), 120 * 20 * 40 / 1024)
        self.assertEqual(data["outside"], 0)
        self.assertTrue(all(latency == 1 for _, latency in data["e2e_ms"]))

    def test_controllo_del_raggio_solo_con_to_send(self):
        # Un bot a 250 pixel dal client, fuori dal raggio.
        rows = [marker("start", 0)]
        for row in snapshots(0, 150000):
            rows.append(dict(row, x=row["x"] + 240))
        rows.append(marker("end", 150000))
        data, reason = self.samples(rows, model="A", variant="to_send")
        self.assertIsNone(reason)
        self.assertGreater(data["outside"], 0)
        data, reason = self.samples(rows, model="B", variant="griglia")
        self.assertIsNone(reason)
        self.assertEqual((data["outside"], data["checked"]), (0, 0))

    def test_messaggio_senza_posizioni_contato(self):
        # Formato precedente dei CSV: uno snapshot vuoto è una riga con id vuoto.
        rows = [marker("start", 0), *snapshots(0, 150000)]
        rows += [dict(arrival_ms=40010, message=99999, message_bytes=2, event="data"), marker("end", 150000)]
        data, reason = self.samples(rows)
        self.assertIsNone(reason)
        self.assertEqual(sum(v for _, v in data["messages_s"]), 120 * 20 + 1)

    def test_latenza_di_ogni_posizione_nuova_anche_la_prima(self):
        position = dict(message_bytes=40, id="e0", x=500, y=500, group="", event="data")
        rows = [
            marker("start", 0),
            dict(position, arrival_ms=40000, message=10000, t_ms=39990),
            # Stessa posizione ricevuta di nuovo: non è un campione nuovo.
            dict(position, arrival_ms=40050, message=10001, t_ms=39990),
            dict(position, arrival_ms=41000, message=10002, t_ms=40980),
            marker("end", 150000),
        ]
        data, reason = self.samples(rows, model="C", variant="esagoni", n=25)
        self.assertIsNone(reason)
        self.assertEqual(data["e2e_ms"], [(10.0, 10.0), (11.0, 20.0)])

    def test_latenza_senza_attesa_dal_registro_dei_tick(self):
        # Il bot genera a t, il server riceve 0,4 ms dopo, manda 20 ms dopo la ricezione e il
        # client riceve 1,5 ms dopo l'invio: senza attesa restano 0,4 + 1,5 ms. Una posizione
        # mandata due volte vale per il primo invio; quella che manca nel registro non si conta.
        position = dict(message_bytes=40, id="e0", x=500, y=500, group="", event="data")
        rows = [
            marker("start", 0),
            dict(position, arrival_ms=40021.9, message=1, t_ms=40000),
            dict(position, arrival_ms=41021.9, message=2, t_ms=41000),
            dict(position, arrival_ms=42021.9, message=3, t_ms=42000),
            marker("end", 150000),
        ]
        log = ["800,1,40020.4,e0,40000,40000.4", "820,1,41020.4,e0,41000,41000.4", "821,1,41070.4,e0,41000,41000.4"]
        data, reason = self.samples(rows, model="A", n=25, tick_log=log)
        self.assertIsNone(reason)
        self.assertEqual(len(data["e2e_ms"]), 3)
        self.assertEqual([round(v, 6) for _, v in data["senza_attesa_ms"]], [1.9, 1.9])
        self.assertEqual([round(v, 6) for _, v in data["server_client_ms"]], [1.5, 1.5])
        self.assertEqual([round(v, 6) for _, v in data["bot_server_ms"]], [0.4, 0.4])
        # In C non c'è il tick: la latenza senza attesa è quella end-to-end.
        data, reason = self.samples(rows, model="C", variant="quadrati", n=25)
        self.assertEqual(data["senza_attesa_ms"], data["e2e_ms"])
        self.assertEqual(data["server_client_ms"], [])

    def test_buco_senza_dati_scartato_da_n_50(self):
        rows = [marker("start", 0), *snapshots(0, 60000), *snapshots(65000, 150000, first=5000), marker("end", 150000)]
        data, reason = self.samples(rows, n=100)
        self.assertIsNone(data)
        self.assertIn("senza dati", reason)
        data, reason = self.samples(rows, n=25)
        self.assertIsNone(reason)

    def test_prova_senza_riga_end_scartata(self):
        data, reason = self.samples([marker("start", 0), *snapshots(0, 150000)])
        self.assertIsNone(data)
        self.assertIn("end", reason)

    def test_csv_del_formato_precedente_senza_event(self):
        # Formato vecchio: niente colonna event, la prova comincia al primo messaggio.
        rows = [{k: v for k, v in r.items() if k != "event"} for r in snapshots(1000, 152000)]
        data, reason = self.samples(rows, fields=FIELDS[:-1])
        self.assertIsNone(reason)
        self.assertTrue(all(value == 20 for _, value in data["messages_s"]))



def _has_numpy():
    """Vero se numpy è installato (serve a cpu_percent)."""
    try:
        import numpy  # noqa: F401
        return True
    except ImportError:
        return False


class MemoriaTest(unittest.TestCase):
    """Memoria media di client e server nella misura, dalla colonna ram_mb del file della CPU."""

    @unittest.skipUnless(_has_numpy(), "serve numpy")
    def test_media_nella_misura_e_file_senza_colonna(self):
        ns = functions_from("analizza_misure.py", {"memory_mib"}, set())
        ns["np"] = __import__("numpy")
        with tempfile.TemporaryDirectory() as folder:
            Path(folder, "sample.csv").write_text("")
            rows = ["client,0,0,8,500", "client,5000,1,8,520", "client,20000,2,8,900", "server,5000,1,4,30.5", "server,6000,1,4,31.5"]
            Path(folder, "cpu_sample.csv").write_text("lato,istante_ms,cpu_s,core,ram_mb\n" + "\n".join(rows) + "\n")
            ram = ns["memory_mib"](str(Path(folder, "sample.csv")), 0, 10000)
            self.assertAlmostEqual(ram["client"], 510.0)
            self.assertAlmostEqual(ram["server"], 31.0)
            Path(folder, "cpu_sample.csv").write_text("lato,istante_ms,cpu_s,core\nclient,0,0,8\n")
            self.assertEqual(ns["memory_mib"](str(Path(folder, "sample.csv")), 0, 10000), {})


class CpuTest(unittest.TestCase):
    """CPU in percentuale di tutta la macchina: secondi di CPU divisi per durata e core."""

    def setUp(self):
        self.ns = functions_from("analizza_misure.py", {"cpu_percent"}, {"TESTBED_CORES"})
        if _has_numpy():
            self.ns["np"] = __import__("numpy")

    def write(self, folder, rows, header):
        Path(folder, "sample.csv").write_text("")
        with open(Path(folder, "cpu_sample.csv"), "w") as f:
            f.write(header + "\n" + "\n".join(rows) + "\n")
        return str(Path(folder, "sample.csv"))

    @unittest.skipUnless(_has_numpy(), "serve numpy")
    def test_divisa_per_i_core_della_macchina(self):
        with tempfile.TemporaryDirectory() as folder:
            # In 10 s il client usa 40 s di CPU (4 core) e il server 10 s (1 core).
            rows = ["client,0,0,8", "client,10000,40,8", "server,0,0,4", "server,10000,10,4"]
            cpu = self.ns["cpu_percent"](self.write(folder, rows, "lato,istante_ms,cpu_s,core"), 0, 10000)
            self.assertAlmostEqual(cpu["client"], 50.0)
            self.assertAlmostEqual(cpu["server"], 25.0)

    @unittest.skipUnless(_has_numpy(), "serve numpy")
    def test_file_senza_core_usano_il_testbed(self):
        with tempfile.TemporaryDirectory() as folder:
            rows = ["client,0,0", "client,10000,40", "server,0,0", "server,10000,10"]
            cpu = self.ns["cpu_percent"](self.write(folder, rows, "lato,istante_ms,cpu_s"), 0, 10000)
            self.assertAlmostEqual(cpu["client"], 100 * 4 / 8)
            self.assertAlmostEqual(cpu["server"], 100 * 1 / 4)


if __name__ == "__main__":
    unittest.main()
