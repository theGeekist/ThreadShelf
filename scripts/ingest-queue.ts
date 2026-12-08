import '../src/env.js';
import { randomUUID } from 'node:crypto';
import { mkdir, readFile, readdir, rename, rm, writeFile } from 'node:fs/promises';
import { basename, dirname, resolve } from 'node:path';
import { ingestFiles } from '../src/ingest.js';
import { archiveDeltaReady, isArchiveDelta, publishArchiveDelta } from '../src/store.js';
import { withPersistentFileLock } from '../src/index-lock.js';
import { normalizeCollectionName } from '../src/validation.js';
import { CLOUDFLARE_DAILY_NEURON_BUDGET_ERROR } from '../src/cloudflare-embedding.js';

interface ImportSource {
  readonly collection: string;
  readonly directory: string;
}

interface ImportManifest {
  readonly version: 1;
  readonly sources: readonly ImportSource[];
}

interface QueueLedger {
  readonly version: 1;
  readonly completed: Readonly<Record<string, readonly string[]>>;
  readonly budgetExhaustedUntil?: number;
}

const manifestPath = process.env.THREADSHELF_IMPORT_MANIFEST?.trim();
const ledgerPath = process.env.THREADSHELF_IMPORT_LEDGER?.trim();
if (!manifestPath || !ledgerPath) {
  throw new Error('Set THREADSHELF_IMPORT_MANIFEST and THREADSHELF_IMPORT_LEDGER');
}

const readJson = async <T>(path: string): Promise<T> =>
  JSON.parse(await readFile(path, 'utf8')) as T;

const saveLedger = async (ledger: QueueLedger): Promise<void> => {
  await mkdir(dirname(ledgerPath), { recursive: true, mode: 0o700 });
  const temporaryPath = `${ledgerPath}.${randomUUID()}.tmp`;
  await writeFile(temporaryPath, `${JSON.stringify(ledger)}\n`, { mode: 0o600 });
  try {
    await rename(temporaryPath, ledgerPath);
  } catch (error) {
    await rm(temporaryPath, { force: true }).catch(() => {});
    throw error;
  }
};

const readLedger = async (): Promise<QueueLedger> => {
  try {
    const ledger = await readJson<QueueLedger>(ledgerPath);
    if (
      ledger.version !== 1 ||
      typeof ledger.completed !== 'object' ||
      ledger.completed === null ||
      (ledger.budgetExhaustedUntil !== undefined &&
        (!Number.isFinite(ledger.budgetExhaustedUntil) || ledger.budgetExhaustedUntil < 0)) ||
      !Object.values(ledger.completed).every(
        (files) => Array.isArray(files) && files.every((file) => typeof file === 'string'),
      )
    ) {
      throw new Error('Import queue ledger is invalid');
    }
    return ledger;
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === 'ENOENT') return { version: 1, completed: {} };
    throw error;
  }
};

const loadManifest = async (): Promise<ImportManifest> => {
  const manifest = await readJson<ImportManifest>(manifestPath);
  if (
    manifest.version !== 1 ||
    !Array.isArray(manifest.sources) ||
    manifest.sources.length === 0 ||
    !manifest.sources.every(
      (source) =>
        typeof source.collection === 'string' &&
        typeof source.directory === 'string' &&
        resolve(source.directory) === source.directory,
    )
  ) {
    throw new Error('Import manifest is invalid');
  }
  return manifest;
};

const runQueue = async (): Promise<void> => {
  const manifest = await loadManifest();
  let ledger = await readLedger();
  if ((ledger.budgetExhaustedUntil ?? 0) > Date.now()) {
    console.error('[ingest:queue] daily budget already exhausted; waiting for UTC reset');
    return;
  }
  for (const source of manifest.sources) {
    const collection = normalizeCollectionName(source.collection);
    const files = (await readdir(source.directory))
      .filter((name) => /^conversations-\d{3}\.json$/.test(name) || isArchiveDelta(name))
      .sort()
      .map((name) => resolve(source.directory, name));
    if (files.length === 0) throw new Error(`No conversation shards found for ${collection}`);
    const completed = new Set(ledger.completed[collection] ?? []);

    for (const file of files) {
      if (completed.has(file)) continue;
      console.error(`[ingest:queue] starting ${collection}/${basename(file)}`);
      let lastProgress = 0;
      const delta = isArchiveDelta(file);
      const result = delta && await archiveDeltaReady(collection, file)
        ? { errors: [], files: [file], skippedFiles: [], ingested: 0 }
        : await ingestFiles(collection, [file], {
        onProgress: (event) => {
          if (Date.now() - lastProgress < 60_000) return;
          lastProgress = Date.now();
          console.error(
            `[ingest:queue] ${collection}/${basename(file)} phase=${event.phase ?? 'processing'} embedding=${event.embeddingDone ?? 0}/${event.embeddingTotal ?? 0}`,
          );
        },
      });

      const budgetError = result.errors.find((error) =>
        error.includes(CLOUDFLARE_DAILY_NEURON_BUDGET_ERROR),
      );
      if (budgetError) {
        const now = new Date();
        const reset = Date.UTC(now.getUTCFullYear(), now.getUTCMonth(), now.getUTCDate() + 1);
        ledger = { ...ledger, budgetExhaustedUntil: reset };
        await saveLedger(ledger);
        console.error(
          `[ingest:queue] daily Neuron budget reached; timer will retry after the UTC reset`,
        );
        return;
      }
      if (result.errors.length || result.files.length !== 1 || result.skippedFiles?.length) {
        throw new Error(
          `Import failed for ${collection}/${basename(file)}: ${result.errors.join('; ') || 'no conversations imported'}`,
        );
      }

      if (delta) {
        const retired = await publishArchiveDelta(collection, file);
        console.error(`[ingest:queue] delta published; retired historical thread rows=${retired}`);
      }
      completed.add(file);
      ledger = {
        version: 1,
        completed: { ...ledger.completed, [collection]: [...completed].sort() },
      };
      await saveLedger(ledger);
      console.error(
        `[ingest:queue] completed ${collection}/${basename(file)} chunks=${result.ingested}`,
      );
    }
  }
  console.error('[ingest:queue] queue complete');
};

if (!process.env.LANCEDB_PATH) throw new Error('Set LANCEDB_PATH to the new LanceDB destination');
process.env.THREADSHELF_DURABLE_EMBEDDING_CACHE ??= '1';
await withPersistentFileLock(`${ledgerPath}.run.lock`, runQueue);
