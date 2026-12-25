import * as esbuild from 'esbuild';
import { cpSync, mkdirSync, rmSync, writeFileSync, readdirSync, statSync } from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import ts from 'typescript';

const root = path.dirname(fileURLToPath(new URL('.', import.meta.url)));
const dist = path.join(root, 'dist');

rmSync(dist, { recursive: true, force: true });
mkdirSync(dist, { recursive: true });

function listTsFiles(dir) {
  const out = [];
  for (const entry of readdirSync(dir)) {
    const full = path.join(dir, entry);
    const st = statSync(full);
    if (st.isDirectory()) out.push(...listTsFiles(full));
    else if (entry.endsWith('.ts') && !entry.endsWith('.d.ts')) out.push(full);
  }
  return out;
}

const entryPoints = listTsFiles(path.join(root, 'src'));

await esbuild.build({
  entryPoints,
  outdir: dist,
  outbase: path.join(root, 'src'),
  platform: 'node',
  target: 'node22',
  format: 'esm',
  sourcemap: true,
  bundle: false,
});

// Dual package: emit CJS shims for public entrypoints
const publicEntries = [
  { in: 'index.js', out: 'index.cjs' },
  { in: 'adapters/storage/memory/index.js', out: 'adapters/storage/memory/index.cjs' },
  { in: 'adapters/storage/sqlite/index.js', out: 'adapters/storage/sqlite/index.cjs' },
  { in: 'adapters/storage/redis/index.js', out: 'adapters/storage/redis/index.cjs' },
  { in: 'adapters/execution/thread/index.js', out: 'adapters/execution/thread/index.cjs' },
];

for (const entry of publicEntries) {
  const source = path.join(dist, entry.in);
  await esbuild.build({
    entryPoints: [source],
    outfile: path.join(dist, entry.out),
    platform: 'node',
    target: 'node22',
    format: 'cjs',
    bundle: true,
    packages: 'external',
    sourcemap: true,
  });
}

// Emit declarations via TypeScript API
const configPath = path.join(root, 'tsconfig.json');
const configFile = ts.readConfigFile(configPath, ts.sys.readFile);
const parsed = ts.parseJsonConfigFileContent(configFile.config, ts.sys, root);
const program = ts.createProgram({
  rootNames: parsed.fileNames,
  options: {
    ...parsed.options,
    emitDeclarationOnly: true,
    declaration: true,
    outDir: dist,
  },
});
const emitResult = program.emit();
const diagnostics = ts.getPreEmitDiagnostics(program).concat(emitResult.diagnostics);
if (diagnostics.length > 0) {
  for (const d of diagnostics) {
    const msg = ts.flattenDiagnosticMessageText(d.messageText, '\n');
    if (d.file && d.start !== undefined) {
      const { line, character } = d.file.getLineAndCharacterOfPosition(d.start);
      console.error(`${d.file.fileName}:${line + 1}:${character + 1} - ${msg}`);
    } else {
      console.error(msg);
    }
  }
  process.exit(1);
}

// Copy worker bootstraps
const processBootstrapSrc = path.join(root, 'src/adapters/execution/process/worker-bootstrap.cjs');
const processBootstrapDest = path.join(dist, 'adapters/execution/process');
mkdirSync(processBootstrapDest, { recursive: true });
cpSync(processBootstrapSrc, path.join(processBootstrapDest, 'worker-bootstrap.cjs'));

const threadBootstrapSrc = path.join(root, 'src/adapters/execution/thread/thread-bootstrap.cjs');
const threadBootstrapDest = path.join(dist, 'adapters/execution/thread');
mkdirSync(threadBootstrapDest, { recursive: true });
cpSync(threadBootstrapSrc, path.join(threadBootstrapDest, 'thread-bootstrap.cjs'));

writeFileSync(
  path.join(dist, 'package.json'),
  JSON.stringify({ type: 'module' }, null, 2) + '\n',
);

console.log(`Built ${entryPoints.length} modules -> dist/`);
