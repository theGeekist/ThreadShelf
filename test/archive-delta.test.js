import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { connect } from '@lancedb/lancedb';

test('a ready delta supersedes historical segments without removing other conversations', async () => {
  const root = await mkdtemp(join(tmpdir(), 'threadshelf-delta-'));
  process.env.LANCEDB_PATH = join(root, 'db');
  process.env.THREADSHELF_EMBEDDING_PROVIDER = 'local';
  try {
    const store = await import('../src/store.ts');
    const db = await connect(process.env.LANCEDB_PATH);
    const collection = 'chatgpt';
    const old = join(root, 'conversations-001.json');
    const segment = join(root, 'conversations-002.json');
    const delta = join(root, 'delta-000000000001-' + 'a'.repeat(64) + '.json');
    const key = 'openai:stable-native-id';
    const other = 'openai:unrelated';
    const conv = (key, user) => ({ key, title: 'Synthetic', turns: [{ user }] });
    await store.replaceThreadsForFile(collection, old, 'openai', [conv(key, 'old first'), conv(other, 'unrelated')]);
    await store.replaceThreadsForFile(collection, segment, 'openai', [conv(key, 'old second')]);
    await store.replaceThreadsForFile(collection, delta, 'openai', [conv(key, 'replacement')]);
    const vector = Array.from({ length: 384 }, (_, i) => i === 0 ? 1 : 0);
    const chunk = (id, sourceFile, conversationKey, document) => ({
      id, vector, sourceFile, conversationKey, document, provider: 'openai', role: 'user',
      turnIndex: '0', title: 'Synthetic', model: '', createdAt: '',
      createdInThreadShelf: false, generationProvider: '',
    });
    await db.createTable(collection, [
      chunk('old', old, key, 'old first'), chunk('segment', segment, key, 'old second'),
      chunk('unrelated', old, other, 'unrelated'), chunk('delta', delta, key, 'replacement'),
    ]);
    const threads = await db.openTable('__threads');
    await threads.update({ where: "sourceFile != '" + delta + "'", values: { indexPending: '' } });
    assert.equal(await store.archiveDeltaReady(collection, delta), false);
    await assert.rejects(store.publishArchiveDelta(collection, delta), /not durably indexed/);
    assert.equal(await (await db.openTable(collection)).countRows(), 4);
    await threads.update({ where: "sourceFile = '" + delta + "'", values: { indexPending: '' } });
    assert.equal(await store.archiveDeltaReady(collection, delta), true);
    assert.equal(await store.publishArchiveDelta(collection, delta), 2);
    const remaining = await (await db.openTable(collection)).query().select(['id']).toArray();
    assert.deepEqual(remaining.map(row => row.id).sort(), ['delta', 'unrelated']);
    const historical = await store.getStoredThreads(collection, old);
    assert.equal(historical.find(row => row.conversationKey === key).indexPending, 'superseded');
    assert.equal((await store.listThreadSummaries(collection)).length, 2);
    await store.publishArchiveDelta(collection, delta);
    assert.equal(await (await db.openTable(collection)).countRows(), 2);
  } finally { await rm(root, { recursive: true, force: true }); }
});
