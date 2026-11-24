import assert from 'node:assert/strict';
import test from 'node:test';
import { loadModule, moduleUrl } from './load.mjs';

// Rimozione di un'entità nel gioco e nel modello C, con un relay simulato: il relay annuncia e
// ritira le entità di ogni cella e consegna i dati solo delle entità ancora attive.
async function setup(t) {
  const announced = new Map(); // cella -> insieme degli id annunciati
  const listeners = new Set(); // iteratori degli annunci aperti
  const alive = new Set(); // entità che mandano ancora dati
  const intervals = new Map();
  let timer = 0;
  const connection = {
    version: 'moq-lite-05',
    publish() {},
    close() {},
    announced(prefix) {
      const queue = [...(announced.get(prefix) ?? [])].map((path) => ({ path, active: true }));
      let pending;
      const listener = {
        prefix,
        push(event) { if (pending) { const r = pending; pending = undefined; r(event); } else queue.push(event); },
        async next() {
          if (queue.length) return queue.shift();
          return new Promise((resolve) => { pending = resolve; });
        },
        close() { listeners.delete(listener); pending?.(undefined); },
      };
      listeners.add(listener);
      return listener;
    },
    consume(prefix) {
      const id = prefix.split('/').pop();
      return { subscribe() {
        let sent = false, pending;
        const read = async (metadata) => {
          if (!sent && alive.has(id)) {
            sent = true;
            return { payload: new TextEncoder().encode(JSON.stringify([{ id, x: 40, y: 40 }])), ...metadata };
          }
          return new Promise((resolve) => { pending = resolve; });
        };
        return {
          readFrameSequence: () => read({ group: 1 }),
          recvDatagram: () => read({ sequence: 1 }),
          close() { pending?.(undefined); },
        };
      } };
    },
  };
  const relay = {
    announce(cell, id) {
      if (!announced.has(cell)) announced.set(cell, new Set());
      announced.get(cell).add(id);
      for (const l of listeners) if (l.prefix === cell) l.push({ path: id, active: true });
    },
    withdraw(cell, id) {
      announced.get(cell)?.delete(id);
      for (const l of listeners) if (l.prefix === cell) l.push({ path: id, active: false });
    },
  };
  globalThis.__cellsRemovalTest = { connection };
  const realSetInterval = globalThis.setInterval, realClearInterval = globalThis.clearInterval;
  globalThis.setInterval = (callback) => { intervals.set(++timer, callback); return timer; };
  globalThis.clearInterval = (id) => intervals.delete(id);
  t.after(() => {
    delete globalThis.__cellsRemovalTest;
    globalThis.setInterval = realSetInterval;
    globalThis.clearInterval = realClearInterval;
  });
  const fakeMoq = `
    export const Connection = {connect:async()=>globalThis.__cellsRemovalTest.connection};
    export const Time = {Timestamp:{now:()=>123}};
    export const Path = {from:(...p)=>p.join('/'),join:(...p)=>p.join('/')};
    export const Broadcast = {Producer:class { createTrack(){return {};} close(){} }};
  `;
  const moqUrl = `data:text/javascript;base64,${Buffer.from(fakeMoq).toString('base64')}`;
  const { subscribeNearby } = await loadModule('network/cells.ts', {
    '@moq/net': moqUrl,
    './relay': await moduleUrl('network/relay.ts', { '@moq/net': moqUrl }),
    './spatial': await moduleUrl('network/spatial.ts'),
  });
  const refresh = () => { for (const callback of intervals.values()) callback(); };
  return { relay, alive, subscribeNearby, refresh };
}

const wait = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

for (const datagrams of [false, true]) {
  const name = datagrams ? 'modello C' : 'gioco';

  test(`${name}: chi chiude la pubblicazione sparisce per gli altri senza che si spostino`, async (t) => {
    const { relay, alive, subscribeNearby } = await setup(t);
    const cell = 'spatial/test/cell-0-0';
    const seen = [], removed = [];
    alive.add('player-b');
    relay.announce(cell, 'player-b');
    const stop = await subscribeNearby({
      roomId: 'test', localId: 'player-a', viewer: () => ({ x: 40, y: 40 }), viewRadius: 20, cellSize: 80,
      relayUrl: 'https://relay.test/anon', datagrams,
      onPosition: () => seen.push('player-b'),
      onRemove: (id) => removed.push(id),
    });
    await wait(20);
    assert.deepEqual(seen, ['player-b']);
    // Il giocatore viene eliminato: smette di pubblicare e il relay ritira l'annuncio.
    alive.delete('player-b');
    relay.withdraw(cell, 'player-b');
    await wait(150);
    assert.deepEqual(removed, []);
    await wait(200);
    assert.deepEqual(removed, ['player-b']);
    stop();
  });

  test(`${name}: un'entità caduta senza ritiro dell'annuncio si toglie uscendo dalla cella e non riappare`, async (t) => {
    const { relay, alive, subscribeNearby, refresh } = await setup(t);
    const cell = 'spatial/test/cell-0-0';
    const seen = [], removed = [];
    const viewer = { x: 40, y: 40 };
    alive.add('player-c');
    relay.announce(cell, 'player-c');
    const stop = await subscribeNearby({
      roomId: 'test', localId: 'player-a', viewer: () => viewer, viewRadius: 20, cellSize: 80,
      relayUrl: 'https://relay.test/anon', datagrams,
      onPosition: () => seen.push('player-c'),
      onRemove: (id) => removed.push(id),
    });
    await wait(20);
    assert.deepEqual(seen, ['player-c']);
    // Caduta brusca: non arrivano più dati, ma il relay non ha ancora ritirato l'annuncio.
    alive.delete('player-c');
    await wait(400);
    assert.deepEqual(removed, []);
    // Chi osserva si sposta in un'altra cella: l'entità si toglie.
    viewer.x = 200;
    refresh();
    await wait(350);
    assert.deepEqual(removed, ['player-c']);
    // Tornando nella cella l'entità è ancora annunciata ma non manda dati: non riappare.
    viewer.x = 40;
    refresh();
    await wait(350);
    assert.deepEqual(seen, ['player-c']);
    stop();
  });
}
