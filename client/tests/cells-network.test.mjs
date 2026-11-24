import assert from 'node:assert/strict';
import test from 'node:test';
import { loadModule, moduleUrl } from './load.mjs';

// Si esercitano i due percorsi reali con un trasporto simulato, senza dipendenze TLS.
test('Il gioco mantiene JSON su stream e C mantiene tuple su datagrammi', async (t) => {
  const frames = [], datagrams = [], published = [], intervals = new Map();
  let timer = 0, frameReads = 0, datagramReads = 0;
  const connection = {
    version: 'moq-lite-05',
    publish(path) { published.push(path); },
    close() {},
    announced() {
      let first = true, pending;
      return {
        async next() {
          if (first) { first = false; return {path:'gem-0', active:true}; }
          return new Promise(resolve => { pending = resolve; });
        },
        close() { pending?.(undefined); },
      };
    },
    consume() {
      return {subscribe() {
        let first = true, pending;
        const read = async (text, metadata) => {
          if (first) { first = false; return {payload:new TextEncoder().encode(text), ...metadata}; }
          return new Promise(resolve => { pending = resolve; });
        };
        return {
          recvDatagram() { datagramReads++; return read('[["gem-0",40,40,5000]]', {sequence:7}); },
          readFrameSequence() { frameReads++; return read('[{"id":"gem-0","x":40,"y":40,"seq":7}]', {group:7}); },
          close() { pending?.(undefined); },
        };
      }};
    },
  };
  globalThis.__cellsNetworkTest = {connection, frames, datagrams};
  t.after(() => { delete globalThis.__cellsNetworkTest; });
  const realSetInterval = globalThis.setInterval, realClearInterval = globalThis.clearInterval;
  globalThis.setInterval = callback => { intervals.set(++timer, callback); return timer; };
  globalThis.clearInterval = id => intervals.delete(id);
  t.after(() => { globalThis.setInterval = realSetInterval; globalThis.clearInterval = realClearInterval; });

  const fakeMoq = `
    const state = globalThis.__cellsNetworkTest;
    export const Connection = {connect:async()=>state.connection};
    export const Time = {Timestamp:{now:()=>123}};
    export const Path = {from:(...p)=>p.join('/'),join:(...p)=>p.join('/')};
    export const Broadcast = {Producer:class {
      createTrack(){return {
        appendDatagram(_t,payload){state.datagrams.push(payload);},
        writeJson(value){state.frames.push(JSON.stringify(value));}
      };}
      close(){}
    }};
  `;
  const moqUrl = `data:text/javascript;base64,${Buffer.from(fakeMoq).toString('base64')}`;
  const messagesUrl = await moduleUrl('network/messages.ts');
  const relayUrl = await moduleUrl('network/relay.ts', {'@moq/net':moqUrl});
  const {publishPositionInCell, subscribeNearby} = await loadModule('network/cells.ts', {
    '@moq/net':moqUrl, './relay':relayUrl,
    './spatial':await moduleUrl('network/spatial.ts'),
  });
  const {readPositions} = await import(messagesUrl);

  const stopPublishing = await publishPositionInCell('test', 'player-local', () => ({x:40,y:40}), 80, 'https://relay.test/anon');
  const sample = intervals.values().next().value;
  sample(); sample();
  assert.deepEqual(frames.map(JSON.parse), [
    [{id:'player-local',x:40,y:40,seq:0}],
    [{id:'player-local',x:40,y:40,seq:1}],
  ]);
  assert.equal(datagrams.length, 0);
  assert.equal(published[0], 'spatial/test/cell-0-0/player-local');
  stopPublishing();
  assert.equal(intervals.size, 0);

  const receivedGame = [];
  const options = {
    roomId:'test', localId:'player-local', viewer:()=>({x:40,y:40}),
    viewRadius:20, cellSize:80, relayUrl:'https://relay.test/anon',
  };
  const stopGame = await subscribeNearby({...options,
    onPosition(payload, _key, sequence) {
      receivedGame.push(...JSON.parse(new TextDecoder().decode(payload)));
      assert.equal(sequence, 7);
    },
  });
  for (let i=0; i<10 && !receivedGame.length; i++) await new Promise(resolve => setImmediate(resolve));
  assert.deepEqual(receivedGame, [{id:'gem-0',x:40,y:40,seq:7}]);
  assert(frameReads > 0);
  assert.equal(datagramReads, 0);
  stopGame();

  const framesBeforeC = frameReads, receivedC = [];
  const stopC = await subscribeNearby({...options, datagrams:true,
    onPosition(payload, _key, sequence) {
      receivedC.push(...readPositions(new TextDecoder().decode(payload)));
      assert.equal(sequence, 7);
    },
  });
  for (let i=0; i<10 && !receivedC.length; i++) await new Promise(resolve => setImmediate(resolve));
  assert.deepEqual(receivedC, [{id:'gem-0',x:40,y:40,t:5000}]);
  assert(datagramReads > 0);
  assert.equal(frameReads, framesBeforeC);
  stopC();
  assert.equal(intervals.size, 0);
});
