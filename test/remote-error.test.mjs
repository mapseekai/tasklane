import assert from 'node:assert/strict';
import test from 'node:test';
import { encodeError, decodeError } from '../dist/remote-error.js';
import { createWorkerRuntime, RuntimeError } from '../dist/index.js';
import { createLoopback } from '../dist/testing.js';
import { output, serve } from '../dist/host.js';
import { runtime, options, take } from './helpers.mjs';

test('real Node Worker preserves business failure information with stable Runtime codes', async (t) => {
  const rt = runtime();
  t.after(() => rt.dispose());
  await assert.rejects(rt.createScope().enqueue('businessError', options(null)).result, (e) => {
    assert.equal(e.code, 'REMOTE_ERROR');
    assert.equal(e.name, 'RuntimeError');
    assert.equal(e.remoteError.name, 'DataError');
    assert.equal(e.remoteError.code, 'READ_BUDGET');
    assert.deepEqual(e.remoteError.details, { limit: 32 });
    return true;
  });
  assert.equal((await take(rt.createScope().enqueue('ping', options(4)))).value, 4);
});

test('remote error fields and details are bounded and invalid details preserve the primary failure', () => {
  const huge = Object.assign(new Error('x'.repeat(10000)), {
    name: 'n'.repeat(500),
    code: 'c'.repeat(500),
    details: { text: 'x'.repeat(5000) },
  });
  const wire = encodeError(huge),
    result = decodeError(wire);
  assert.equal(result.remoteError.truncated, true);
  assert.equal(result.remoteError.detailsOmitted, true);
  assert.ok(JSON.stringify(wire).length * 2 < 16384);
  for (const details of [
    () => {},
    new Uint8Array(10),
    { value: 1n },
    new Map(),
    {
      get x() {
        throw Error('getter called');
      },
    },
  ]) {
    assert.equal(
      encodeError(Object.assign(new Error('original'), { details })).detailsOmitted,
      true,
    );
  }
  const cycle = {};
  cycle.self = cycle;
  assert.equal(
    encodeError(Object.assign(new Error('original'), { details: cycle })).detailsOmitted,
    true,
  );
  let reads = 0;
  const accessor = new Error('original');
  Object.defineProperty(accessor, 'details', {
    get() {
      reads++;
      throw Error('getter');
    },
  });
  assert.equal(encodeError(accessor).detailsOmitted, true);
  assert.equal(reads, 0);
  assert.equal(
    decodeError(encodeError(new RuntimeError('BUDGET_EXCEEDED', 'full'))).code,
    'BUDGET_EXCEEDED',
  );
});

test('remote error details preserve trailing holes within the array limit', () => {
  const values = new Array(3);
  values[0] = 1;
  const details = { values, empty: new Array(128) };
  const wire = structuredClone(encodeError(Object.assign(new Error('sparse'), { details })));
  assert.equal(wire.detailsOmitted, undefined);
  assert.deepEqual(wire.details, details);
  assert.deepEqual(decodeError(wire).remoteError.details, details);
  assert.equal(encodeError({ details: new Array(129) }).detailsOmitted, true);
  const inconsistent = new Proxy(Object.assign([], { 128: 1 }), {
    get: (target, key) => (key === 'length' ? 1 : Reflect.get(target, key)),
  });
  assert.equal(encodeError({ details: inconsistent }).detailsOmitted, true);
  assert.throws(() => decodeError({ ...wire, details: new Array(129) }), {
    code: 'PROTOCOL_ERROR',
  });
});

test('remote failures remain encodable when error metadata cannot be inspected', () => {
  const revoked = Proxy.revocable({}, {});
  revoked.revoke();
  const unreadable = new Proxy(
    {},
    {
      getOwnPropertyDescriptor() {
        throw Error('unreadable');
      },
    },
  );
  const badCode = Object.defineProperty(new RuntimeError('INVALID_ARGUMENT', 'invalid'), 'code', {
    get() {
      throw Error('unreadable');
    },
  });
  for (const error of [revoked.proxy, unreadable, badCode]) {
    const wire = structuredClone(encodeError(error));
    assert.equal(decodeError(wire).code, 'REMOTE_ERROR');
  }
});

test('uninspectable handler and disposer failures allow Worker reuse and disposal retry', async (t) => {
  const link = createLoopback();
  const revoked = Proxy.revocable({}, {});
  revoked.revoke();
  let disposals = 0;
  const stop = serve(link.host, {
    fail() {
      throw revoked.proxy;
    },
    open(_, ctx) {
      ctx.cache.setResource('db', {}, 8, () => {
        if (++disposals === 1) throw revoked.proxy;
      });
      return output(42);
    },
  });
  const rt = createWorkerRuntime({
    pools: { cpu: { factory: () => link.endpoint, size: 1, cacheBytes: 8 } },
    executionTimeoutMs: 1000,
  });
  t.after(async () => {
    try {
      await rt.disposeWithin(3000);
    } finally {
      stop();
    }
  });
  const session = await rt.createScope().acquireSession('cpu');
  const input = { budget: options(null).budget, prepare: () => ({ payload: null }) };
  await assert.rejects(session.enqueue('fail', input).result, { code: 'REMOTE_ERROR' });
  assert.equal(await take(session.enqueue('open', input)), 42);
  assert.equal(rt.stats.workerStarts, 1);
  await assert.rejects(session.dispose(), { code: 'REMOTE_ERROR' });
  assert.equal(rt.stats.reserved.cacheBytes, 8);
  await session.dispose();
  assert.equal(disposals, 2);
  assert.equal(rt.stats.workers, 0);
  assert.equal(rt.stats.reserved.cacheBytes, 0);
});

test('receiver validates Runtime codes and remote control-message bounds', () => {
  const wire = encodeError(new Error('original'));
  for (const patch of [
    { code: 'READ_BUDGET' },
    { message: 'x'.repeat(1025) },
    { details: { text: 'x'.repeat(5000) } },
    { truncated: 'yes' },
  ])
    assert.throws(() => decodeError({ ...wire, ...patch }), { code: 'PROTOCOL_ERROR' });
});
