import { readFile, writeFile } from 'node:fs/promises';
import { resolve } from 'node:path';

const dist = resolve('dist');
const js = await readFile(resolve(dist, 'index.js'), 'utf8');

// The source is intentionally written without ESM-only runtime features. This
// small transform keeps the package dependency-light while publishing a CJS
// entry for CommonJS consumers.
const cjs = js
  .replace(/import \{([^}]+)\} from 'async-bulkhead-ts';/, "const {$1} = require('async-bulkhead-ts');")
  .replace(/export class FetchBulkheadRejectedError extends Error/, 'class FetchBulkheadRejectedError extends Error')
  .replace(/export function createFetchBulkhead/, 'function createFetchBulkhead')
  .replace(/export function createBulkheadFetch/, 'function createBulkheadFetch')
  .replace(/export \{([\s\S]*)\};?\n?$/, '')
  + '\nmodule.exports = { createFetchBulkhead, createBulkheadFetch, FetchBulkheadRejectedError };\n';

await writeFile(resolve(dist, 'index.cjs'), cjs);
