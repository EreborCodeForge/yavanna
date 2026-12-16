import { createHash } from 'node:crypto';
import fs from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { invalidInput } from '../contracts/errors.js';

export async function resolveAuthorizedHandlerPath(
  handler: URL | string,
  authorizedRoots: readonly string[],
): Promise<{ absolutePath: string; digest: string }> {
  const raw = typeof handler === 'string' ? handler : fileURLToPathSafe(handler);
  const absolute = path.resolve(raw);
  let real: string;
  try {
    real = await fs.realpath(absolute);
  } catch {
    throw invalidInput(`Handler path is not accessible: ${absolute}`);
  }

  const roots = await Promise.all(
    authorizedRoots.map(async (root) => {
      try {
        return await fs.realpath(path.resolve(root));
      } catch {
        return path.resolve(root);
      }
    }),
  );

  const allowed = roots.some((root) => real === root || real.startsWith(root + path.sep));
  if (!allowed) {
    throw invalidInput(
      `Handler path escapes authorized roots (path traversal / symlink escape rejected): ${real}`,
    );
  }

  const stat = await fs.stat(real);
  if (!stat.isFile()) {
    throw invalidInput(`Handler path is not a file: ${real}`);
  }

  const content = await fs.readFile(real);
  const digest = createHash('sha256').update(content).digest('hex');
  return { absolutePath: real, digest };
}

function fileURLToPathSafe(url: URL): string {
  if (url.protocol !== 'file:') {
    throw invalidInput('Handler URL must use the file: protocol');
  }
  return fileURLToPath(url);
}
