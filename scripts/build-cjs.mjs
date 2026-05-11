import { readFile, writeFile } from 'node:fs/promises';

const inputPath = new URL('../dist/index.js', import.meta.url);
const outputPath = new URL('../dist/index.cjs', import.meta.url);

let code = await readFile(inputPath, 'utf8');

code = code
  .replace("import { createBulkhead } from 'async-bulkhead-ts';", "const { createBulkhead } = require('async-bulkhead-ts');")
  .replace('export class FetchBulkheadRejectedError', 'class FetchBulkheadRejectedError')
  .replace('export function createFetchBulkhead', 'function createFetchBulkhead')
  .replace('export function createBulkheadFetch', 'function createBulkheadFetch')
  .replace(/\/\/# sourceMappingURL=index\.js\.map\s*$/, '');

code = `'use strict';\n\n${code}\nmodule.exports = {\n  FetchBulkheadRejectedError,\n  createFetchBulkhead,\n  createBulkheadFetch,\n};\n`;

await writeFile(outputPath, code);
