import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { connect } from '@lancedb/lancedb';
import { createEmbeddingCache } from '../src/embedding-cache.ts';

test('committed inference survives an interrupted batch and a reopened database', async () => {
  const root = await mkdtemp(join(tmpdir(), 'threadshelf-cache-'));
  try {
    const db = await connect(root);
    const cache = createEmbeddingCache(db, 'test-model-v1', 2);
    await assert.rejects(
      cache.embed(['alpha', 'beta'], async (texts, commit) => {
        assert.deepEqual(texts, ['alpha', 'beta']);
        await commit(['alpha'], [[1, 0]]);
        throw new Error('synthetic quota exhaustion');
      }),
      /quota exhaustion/,
    );
    const reopened = createEmbeddingCache(await connect(root), 'test-model-v1', 2);
    const result = await reopened.embed(['alpha', 'beta', 'alpha'], async (texts, commit) => {
      assert.deepEqual(texts, ['beta']);
      await commit(texts, [[0, 1]]);
      return [[0, 1]];
    });
    assert.deepEqual(result, [[1, 0], [0, 1], [1, 0]]);
    assert.deepEqual(await reopened.embed(['beta'], async () => {
      throw new Error('unexpected inference');
    }), [[0, 1]]);
    const differentProfile = createEmbeddingCache(await connect(root), 'test-model-v2', 2);
    assert.deepEqual(await differentProfile.embed(['alpha'], async (texts) => {
      assert.deepEqual(texts, ['alpha']);
      return [[0, 1]];
    }), [[0, 1]]);
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test('seeding preserves existing vectors before searchable rows are replaced', async () => {
  const root = await mkdtemp(join(tmpdir(), 'threadshelf-cache-seed-'));
  try {
    const db = await connect(root);
    const source = await db.createTable('source', [
      { id: 'one', document: 'alpha', vector: [1, 0] },
      { id: 'two', document: 'beta', vector: [0, 1] },
    ]);
    const cache = createEmbeddingCache(db, 'test-model-v1', 2);
    await cache.seed(source, "id = 'one'");
    await source.delete("id = 'one'");
    assert.deepEqual(await cache.embed(['alpha', 'beta'], async (texts) => {
      assert.deepEqual(texts, ['beta']);
      return [[0, 1]];
    }), [[1, 0], [0, 1]]);
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test('cache publication is idempotent across repeated callbacks and closed handles', async () => {
  const root = await mkdtemp(join(tmpdir(), 'threadshelf-cache-append-'));
  try {
    const db = await connect(root);
    const cache = createEmbeddingCache(db, 'append-test', 2);
    await cache.embed(['alpha', 'beta'], async (texts, commit) => {
      await commit(texts, [[1,0],[0,1]]);
      await commit(texts, [[0,1],[1,0]]);
      return [[1,0],[0,1]];
    });
    cache.close();
    assert.deepEqual(await cache.embed(['alpha','beta'], async () => { throw Error('cache miss'); }),[[1,0],[0,1]]);
    cache.close();
    const table=await db.openTable((await db.tableNames())[0]);
    assert.equal(await table.countRows(),2);
    table.close();db.close();
  } finally { await rm(root, { recursive:true, force:true }); }
});
