import { createHash } from 'node:crypto';
import type { Connection, Table } from '@lancedb/lancedb';

const hash = (value: string): string => createHash('sha256').update(value).digest('hex');

export const embeddingCacheTableName = (profile: string): string =>
  '__embedding_cache_' + hash(profile);

export const embeddingCacheKey = (text: string): string => hash(text);

type CacheRow = { id: string; vector: number[] };
export type CommitEmbeddings = (
  texts: readonly string[],
  vectors: readonly number[][],
) => Promise<void>;
type EmbedMissing = (texts: readonly string[], commit: CommitEmbeddings) => Promise<number[][]>;

const checkedVector = (value: unknown, dimension: number): number[] => {
  const vector = Array.from(value as Iterable<number>);
  if (vector.length !== dimension || vector.some((entry) => !Number.isFinite(entry))) {
    throw new Error('Invalid cached embedding vector');
  }
  return vector;
};

/** Caller holds the profile-specific persistent lock for lookup and publication. */
export const createEmbeddingCache = (db: Connection, profile: string, dimension: number) => {
  const name = embeddingCacheTableName(profile);
  let table: Table | undefined;
  const open = async (): Promise<Table | undefined> => {
    if (!table && (await db.tableNames()).includes(name)) table = await db.openTable(name);
    await table?.checkoutLatest();
    return table;
  };

  const commit: CommitEmbeddings = async (texts, vectors) => {
    if (texts.length !== vectors.length) throw new Error('Embedding cache batch length mismatch');
    const rows = [...new Map(texts.map((text, i) => {
      const id = embeddingCacheKey(text);
      return [id, { id, vector: checkedVector(vectors[i], dimension) }] as const;
    })).values()];
    if (!rows.length) return;
    const existing = await open();
    if (!existing) {
      table = await db.createTable(name, rows, { mode: 'create' });
      return;
    }
    // The profile lock serializes every cache publication. A narrow key
    // lookup followed by append avoids rewriting existing cache fragments.
    // Repeated inference callbacks and seeding remain idempotent.
    const ids = rows.map(({ id }) => "'" + id + "'").join(', ');
    const seen = new Set((await existing.query().where('id IN (' + ids + ')').select(['id']).limit(rows.length).toArray()).map(row => String(row.id)));
    const missing = rows.filter(({ id }) => !seen.has(id));
    if (missing.length) await existing.add(missing);
  };

  const embed = async (texts: readonly string[], infer: EmbedMissing): Promise<number[][]> => {
    const unique = new Map(texts.map((text) => [embeddingCacheKey(text), text]));
    const vectors = new Map<string, number[]>();
    const existing = await open();
    if (existing && unique.size) {
      const ids = [...unique.keys()].map((id) => "'" + id + "'").join(', ');
      const rows = await existing.query().where('id IN (' + ids + ')').select(['id', 'vector']).limit(unique.size).toArray();
      for (const row of rows) vectors.set(String(row.id), checkedVector(row.vector, dimension));
    }
    const missing = [...unique].filter(([id]) => !vectors.has(id));
    if (missing.length) {
      const inputs = missing.map(([, text]) => text);
      const committed = new Set<string>();
      const generated = await infer(inputs, async (batch, batchVectors) => {
        await commit(batch, batchVectors);
        batch.forEach((text) => committed.add(embeddingCacheKey(text)));
      });
      if (generated.length !== inputs.length) throw new Error('Embedding batch length mismatch');
      const uncommitted = inputs.map((text, i) => ({ text, vector: generated[i]! }))
        .filter(({ text }) => !committed.has(embeddingCacheKey(text)));
      await commit(uncommitted.map(({ text }) => text), uncommitted.map(({ vector }) => vector));
      missing.forEach(([id], i) => vectors.set(id, checkedVector(generated[i], dimension)));
    }
    return texts.map((text) => vectors.get(embeddingCacheKey(text))!);
  };

  const seed = async (source: Table, where: string): Promise<void> => {
    let rows: CacheRow[] = [];
    const flush = async () => {
      if (!rows.length) return;
      await commit(rows.map((row) => row.id), rows.map((row) => row.vector));
      rows = [];
    };
    for await (const batch of source.query().where(where).select(['document', 'vector'])) {
      for (const row of batch.toArray() as Record<string, unknown>[]) {
        rows.push({ id: String(row.document), vector: checkedVector(row.vector, dimension) });
        if (rows.length >= 128) await flush();
      }
    }
    await flush();
  };
  const close = () => { table?.close(); table = undefined; };
  return { embed, seed, close };
};
