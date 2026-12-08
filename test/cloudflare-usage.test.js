import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { accountedCloudflareNeurons } from '../src/cloudflare-usage.js';

describe('Cloudflare daily Neuron accounting', () => {
  it('counts outstanding reservations above account observations', () => {
    assert.equal(
      accountedCloudflareNeurons({
        baselineNeurons: 100,
        cloudflareObservedNeurons: 9500,
        localActualNeurons: 300,
        reservations: { first: 300, second: 200 },
      }),
      10000,
    );
  });

  it('retains local committed usage when analytics lag', () => {
    assert.equal(
      accountedCloudflareNeurons({
        baselineNeurons: 1000,
        cloudflareObservedNeurons: 2000,
        localActualNeurons: 3000,
        reservations: { pending: 500 },
      }),
      4500,
    );
  });

  it('does not sum overlapping observed and local committed usage', () => {
    assert.equal(
      accountedCloudflareNeurons({
        baselineNeurons: 100,
        cloudflareObservedNeurons: 8000,
        localActualNeurons: 7000,
        reservations: {},
      }),
      8000,
    );
  });
});
