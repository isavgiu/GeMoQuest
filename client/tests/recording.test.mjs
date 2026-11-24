import assert from 'node:assert/strict';
import test from 'node:test';
import { loadModule } from './load.mjs';

// Registratore vero della pagina, con una prova di 5 s.
const recorderModule = await loadModule('features/benchmark/recorder.ts');
const makeRecorder = () => recorderModule.makeRecorder(5000);

// Righe del CSV come oggetti con i nomi delle colonne.
const rows = (recorder) => {
  const [header, ...lines] = recorder.csv().split('\n').map((line) => line.split(','));
  return lines.map((line) => Object.fromEntries(header.map((key, i) => [key, line[i]])));
};

test('La prova ha una riga di inizio e una di fine anche senza messaggi', () => {
  const recorder = makeRecorder();
  recorder.start(1000);
  assert.equal(recorder.elapsed(6000), 5000);
  recorder.finish(6000);
  const recorded = rows(recorder);
  assert.deepEqual(recorded.map((r) => r.event), ['start', 'end']);
  assert.deepEqual(recorded.map((r) => r.message), ['-2', '-3']);
  assert.equal(recorded[1].arrival_ms, '6000.000');
  // Dopo la fine non si registra più niente.
  recorder.record(6001, 20, []);
  assert.equal(rows(recorder).length, 2);
});

test('Ogni posizione nuova entra nella latenza, anche la prima; le ripetizioni no', () => {
  const recorder = makeRecorder();
  recorder.start(1000);
  recorder.record(1100, 100, [{ id: 'e0', x: 10, y: 20, t: 1000 }]);
  recorder.record(1200, 100, [{ id: 'e0', x: 10, y: 20, t: 1000 }]);
  recorder.record(2200, 120, [{ id: 'e0', x: 11, y: 20, t: 2100 }]);
  const window = recorder.takeWindow(3000);
  assert.equal(window.e2eMs, 100);
  assert.equal(window.jitterMs, 0);
  assert.equal(window.players, 1);
  assert.equal(rows(recorder).filter((r) => r.event === 'data').length, 3);
});

test('Un messaggio mandato e uno senza posizioni contano i byte', () => {
  const recorder = makeRecorder();
  recorder.start(1000);
  recorder.sent(1010, 30);
  recorder.record(1020, 2, [], 7);
  const recorded = rows(recorder);
  assert.equal(recorded.find((r) => r.event === 'sent').message_bytes, '30');
  const empty = recorded.find((r) => r.event === 'data');
  assert.equal(empty.group, '7');
  assert.equal(empty.message_bytes, '2');
  assert.equal(empty.id, '');
  assert.equal(empty.t_ms, '');
});
