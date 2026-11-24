import assert from 'node:assert/strict';
import test from 'node:test';
import { loadModule } from './load.mjs';

const { positionEntry, readPositions, readRemovals } = await loadModule('network/messages.ts');

test('Un messaggio è un array di voci [id, x, y, t]', () => {
  assert.deepEqual(readPositions('[["e0",1.5,2,3],["e1",4,5,6.25]]'), [
    { id: 'e0', x: 1.5, y: 2, t: 3 },
    { id: 'e1', x: 4, y: 5, t: 6.25 },
  ]);
  assert.deepEqual(readPositions('[]'), []);
});

test('Le voci malformate si saltano e un messaggio che non è un array si scarta', () => {
  assert.deepEqual(readPositions('[["e0",1,2],["e1","4",5,6],[7,1,2,3],{"id":"e2","x":1,"y":2,"t":3},["e3",1,2,3]]'), [
    { id: 'e3', x: 1, y: 2, t: 3 },
  ]);
  assert.equal(readPositions('{"id":"e0","x":1,"y":2,"t":3}'), undefined);
});

test('Il client scrive le voci nello stesso formato che legge', () => {
  const text = JSON.stringify([positionEntry('viewer', 10, 20, 30)]);
  assert.equal(text, '[["viewer",10,20,30]]');
  assert.deepEqual(readPositions(text), [{ id: 'viewer', x: 10, y: 20, t: 30 }]);
});

test('Una voce con il solo id è una rimozione e non una posizione', () => {
  const text = '[["e0",1,2,3],["e7"],["client-ws"],[5],["e1","x"]]';
  assert.deepEqual(readPositions(text), [{ id: 'e0', x: 1, y: 2, t: 3 }]);
  assert.deepEqual(readRemovals(text), ['e7', 'client-ws']);
  assert.deepEqual(readRemovals('[["e0",1,2,3]]'), []);
  assert.deepEqual(readRemovals('{"id":"e0"}'), []);
});
