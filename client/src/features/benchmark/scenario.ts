// Scenario delle prove, uguale per tutti i modelli: mappa, raggio, orbita del client simulato,
// orologio usato per gli istanti dei messaggi e durata della prova.
//
// I bot non sono qui: li muove il generatore sulla macchina dei server (server/src/bin/gen/).

import { positionEntry } from "../../network/messages";

/** Larghezza della mappa, come in server/src/lib.rs. */
export const WORLD_W = 1000;
/** Altezza della mappa. */
export const WORLD_H = 1000;
/** Raggio dell'area di interesse del client simulato. */
export const VIEW_RADIUS = 140;
/** Durata di un giro completo dello scenario: dopo 60 s tutto si ripete. */
export const SCENARIO_PERIOD_S = 60;

// Raggio del cerchio su cui gira il client simulato, intorno al centro della mappa.
const OBSERVER_ORBIT = 300;

/**
 * Messaggio di posizione nel formato di bot e server: un array con una voce [id, x, y, t],
 * dove t è l'istante di invio in millisecondi (vedi network/messages.ts).
 */
export function positionMessage(id: string, x: number, y: number) {
  return [positionEntry(id, x, y, wallNow())];
}

/** Istante all'interno del giro di 60 s, in secondi. Tutti usano l'ora della macchina. */
export function scenarioTime(nowMs: number) {
  return (nowMs / 1000) % SCENARIO_PERIOD_S;
}

/**
 * Posizione del client simulato all'istante `tSeconds` del giro: un'orbita di raggio 300
 * intorno al centro, percorsa una volta ogni 60 s.
 */
export function observerPosition(tSeconds: number) {
  const angle = (2 * Math.PI * tSeconds) / SCENARIO_PERIOD_S;
  return {
    x: WORLD_W / 2 + OBSERVER_ORBIT * Math.cos(angle),
    y: WORLD_H / 2 + OBSERVER_ORBIT * Math.sin(angle),
  };
}

// Data e ora (in ms) che corrispondono a performance.now() = 0.
let wallAnchor = performance.timeOrigin;

/**
 * Allinea l'orologio della pagina all'ora del sistema.
 * Date.now() avanza a scatti di un millisecondo: si aspetta lo scatto successivo e da lì
 * si calcola l'ancora, così wallNow() non è sfasato di una frazione di millisecondo.
 */
export function syncWallClock() {
  const start = Date.now();
  let now = Date.now();
  while (now === start) now = Date.now();
  wallAnchor = now - performance.now();
}

/** Ora attuale in millisecondi, con la precisione di performance.now(). */
export function wallNow() {
  return wallAnchor + performance.now();
}

// Durata della prova, dai parametri dell'indirizzo (prova_browser.py li mette nell'URL).
const params = new URLSearchParams(typeof location === "undefined" ? "" : location.search);

// Legge un numero di secondi dai parametri dell'indirizzo, con un valore predefinito se manca o non è valido.
function seconds(name: string, fallback: number) {
  const value = Number(params.get(name));
  return Number.isFinite(value) && value > 0 ? value : fallback;
}

/** Secondi di warm-up, dal parametro ?warmup= (predefinito 30). */
export const WARMUP_S = seconds("warmup", 30);
/** Secondi di misura, dal parametro ?misura= (predefinito 120). */
export const MEASURE_S = seconds("misura", 120);
/** Durata della prova dal comando di avvio, con un secondo di margine. */
export const RUN_MS = (WARMUP_S + MEASURE_S + 1) * 1000;
