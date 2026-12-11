import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { streamEmbeddingsToStore } from '../src/embedding-stream.js';

const deferred = () => {
  let resolve;
  const promise = new Promise((done) => (resolve = done));
  return { promise, resolve };
};

describe('streamEmbeddingsToStore', () => {
  it('lets inference continue while a LanceDB write is pending, within stream buffers', async () => {
    const chunks = ['aaaa', 'bbbb', 'cc', 'dddd', 'ee'].map((text) => ({ text }));
    const committed = [];
    const embedded = [];
    const firstWriteStarted = deferred();
    const releaseFirstWrite = deferred();

    const count = await streamEmbeddingsToStore({
      source: chunks,
      maxBatchSize: 10,
      paddedTokenBudget: 8,
      maxInputTokens: 8,
      countTokens: (text) => text.length,
      embedBatch: async (batch) => {
        embedded.push(batch.map(({ text }) => text));
        if (embedded.length === 2) releaseFirstWrite.resolve();
        return batch.map(({ text }) => text.toUpperCase());
      },
      writeBatch: async (rows) => {
        if (committed.length === 0) {
          firstWriteStarted.resolve();
          await releaseFirstWrite.promise;
        }
        await new Promise((resolve) => setImmediate(resolve));
        committed.push(rows);
      },
    });

    await firstWriteStarted.promise;
    assert.equal(count, chunks.length);
    assert.deepEqual(embedded, [['aaaa', 'bbbb'], ['cc', 'dddd'], ['ee']]);
    assert.deepEqual(committed, [['AAAA', 'BBBB'], ['CC', 'DDDD'], ['EE']]);
  });

  it('coalesces inference batches into bounded independent database writes', async () => {
    const chunks = Array.from({length: 11}, (_, i) => ({text: String(i)}));
    const embedded = [], writes = [], progress = [];
    const count = await streamEmbeddingsToStore({
      source: chunks, maxBatchSize: 2, maxWriteRows: 4,
      paddedTokenBudget: 10, maxInputTokens: 10, countTokens: t => t.length,
      embedBatch: async batch => {embedded.push(batch.length);return batch.map(c=>c.text);},
      writeBatch: async rows => {writes.push([...rows]);},
      onBatchCommitted: (done,batch) => progress.push([done,batch.length]),
    });
    assert.equal(count,11);
    assert.deepEqual(embedded,[2,2,2,2,2,1]);
    assert.deepEqual(writes.map(rows=>rows.length),[4,4,3]);
    assert.deepEqual(writes.flat(),chunks.map(c=>c.text));
    assert.deepEqual(progress,[[4,4],[8,4],[11,3]]);
  });

  it('does not report uncommitted vectors after a database write fails', async () => {
    const progress = [];
    await assert.rejects(streamEmbeddingsToStore({
      source: Array.from({length:6},(_,i)=>({text:String(i)})),
      maxBatchSize:1,maxWriteRows:2,paddedTokenBudget:10,maxInputTokens:10,countTokens:t=>t.length,
      embedBatch:async batch=>batch.map(c=>c.text),
      writeBatch:async rows=>{if(rows[0]==='2')throw Error('write failed');},
      onBatchCommitted:done=>progress.push(done),
    }),/write failed/);
    assert.deepEqual(progress,[2]);
  });

  it('rejects chunks that exceed the active model context limit', async () => {
    await assert.rejects(
      streamEmbeddingsToStore({
        source: [{ text: 'too long' }],
        maxBatchSize: 2,
        paddedTokenBudget: 8,
        maxInputTokens: 4,
        countTokens: (text) => text.length,
        embedBatch: async () => [],
        writeBatch: async () => {},
      }),
      /active embedding model accepts 4/u,
    );
  });
});
