// Carica un file TypeScript del client in Node, senza build: lo traduce in JavaScript e lo
// importa come modulo.
import { readFileSync } from 'node:fs';
import ts from 'typescript';

export async function moduleUrl(path, dependencies = {}) {
  const source = readFileSync(new URL(`../src/${path}`, import.meta.url), 'utf8');
  let js = ts.transpileModule(source, { compilerOptions: { module: ts.ModuleKind.ESNext } }).outputText;
  js = js.replace(/from (["'])([^"']+)\1/g, (match, _quote, name) =>
    dependencies[name] ? `from ${JSON.stringify(dependencies[name])}` : match);
  return `data:text/javascript;base64,${Buffer.from(js).toString('base64')}`;
}

export async function loadModule(path, dependencies) {
  return import(await moduleUrl(path, dependencies));
}
