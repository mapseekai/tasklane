import assert from 'node:assert/strict';
import test from 'node:test';
import { transferBuffers } from '../dist/index.js';
import { nodeWorker } from '../dist/adapters/node.js';
import { runtime, options, take, sleep, until } from './helpers.mjs';

function owned(t, extra) {
  const rt = runtime(extra);
  t.after(() => rt.dispose());
  return rt;
}

test('lazy worker start, typed task result and cleanup', async (t) => {
  const rt = owned(t);
  assert.equal(rt.stats.workers, 0);
  const result = await take(rt.createScope().enqueue('ping', options(42)));
  assert.equal(result.value, 42);
  assert.equal(rt.stats.completed, 1);
  await rt.dispose();
  assert.equal(rt.stats.workers, 0);
  assert.equal(rt.stats.active, 0);
});
test('unique scopes do not alias equal human-readable labels', async (t) => {
  const rt = owned(t);
  const a = rt.createScope('map'),
    b = rt.createScope('map');
  assert.notEqual(a.id, b.id);
  const [x, y] = await Promise.all([
    take(a.enqueue('ping', options('a'))),
    take(b.enqueue('ping', options('b'))),
  ]);
  assert.notEqual(x.scope, y.scope);
});
test('exact input ownership is transferred, not copied', async (t) => {
  const rt = owned(t);
  const a = new Uint8Array(1024);
  a[123] = 91;
  const value = await take(
    rt.createScope().enqueue(
      'echo',
      options(null, {
        budget: { inputBytes: 2048, scratchBytes: 0, outputBytes: 1024 },
        prepare: () => ({ payload: { bytes: a }, transfer: transferBuffers(a) }),
      }),
    ),
  );
  assert.equal(a.byteLength, 0);
  assert.equal(value[123], 91);
});
test('structured-clone path preserves caller data', async (t) => {
  const rt = owned(t);
  const a = new Uint8Array(1024);
  a[99] = 77;
  const result = await take(
    rt
      .createScope()
      .enqueue(
        'echo',
        options(
          { bytes: a, transfer: false },
          { budget: { inputBytes: 2048, scratchBytes: 1024, outputBytes: 1024 } },
        ),
      ),
  );
  assert.equal(a.byteLength, 1024);
  assert.equal(result[99], 77);
  assert.notEqual(a.buffer, result.buffer);
});
test('output credits block prepare until a result is consumed', async (t) => {
  const rt = owned(t, { budgets: { outputBytes: 64 }, maxActiveTasks: 2 });
  const scope = rt.createScope();
  let prepared = 0;
  const opts = () =>
    options(null, {
      budget: { inputBytes: 1024, scratchBytes: 0, outputBytes: 64 },
      prepare: () => {
        prepared++;
        return { payload: { size: 64 } };
      },
    });
  const first = scope.enqueue('allocate', opts());
  const second = scope.enqueue('allocate', opts());
  const lease = await first.result;
  await sleep(20);
  assert.equal(prepared, 1);
  assert.equal(second.state, 'queued');
  assert.equal(rt.stats.reserved.outputBytes, 64);
  lease.release();
  const next = await second.result;
  assert.equal(prepared, 2);
  next.release();
  assert.equal(rt.stats.reserved.outputBytes, 0);
});
test('input and scratch admission precede packet allocation', async (t) => {
  const rt = owned(t, { budgets: { inputBytes: 1024, scratchBytes: 8 }, maxActiveTasks: 2 });
  const scope = rt.createScope();
  let prepared = 0;
  const opts = () =>
    options(null, {
      budget: { inputBytes: 1024, scratchBytes: 8, outputBytes: 8 },
      prepare: () => {
        prepared++;
        return { payload: { ms: 60 } };
      },
    });
  const a = scope.enqueue('wait', opts());
  const b = scope.enqueue('wait', opts());
  await until(() => a.state === 'running');
  assert.equal(prepared, 1);
  assert.equal(b.state, 'queued');
  await Promise.all([take(a), take(b)]);
  assert.equal(rt.stats.peakReserved.inputBytes, 1024);
});
test('queued cancellation never calls prepare', async (t) => {
  const rt = owned(t, { maxActiveTasks: 1 });
  const s = rt.createScope();
  const a = s.enqueue('wait', options({ ms: 40 }));
  let prepared = false;
  const b = s.enqueue(
    'ping',
    options(null, {
      prepare: () => {
        prepared = true;
        return { payload: 1 };
      },
    }),
  );
  b.cancel();
  await assert.rejects(b.result, { code: 'ABORTED' });
  await b.settled;
  await take(a);
  assert.equal(prepared, false);
});
test('pre-aborted signal causes no worker allocation', async (t) => {
  const rt = owned(t);
  const c = new AbortController();
  c.abort();
  const a = rt.createScope().enqueue('ping', options(1, { signal: c.signal }));
  await assert.rejects(a.result, { code: 'ABORTED' });
  assert.equal(rt.stats.workers, 0);
});
test('cancellation tolerates unprintable reasons and preserves the original cause', async (t) => {
  const rt = runtime({ maxQueuedTasks: 1 });
  t.after(() => rt.disposeWithin(3000));
  const scope = rt.createScope();
  const unreadable = Object.defineProperty(new Error(), 'message', {
    get() {
      throw new Error('unreadable');
    },
  });
  for (const reason of [Object.create(null), unreadable]) {
    const task = scope.enqueue('ping', options(1, { signal: AbortSignal.abort(reason) }));
    await assert.rejects(task.result, (error) => {
      assert.equal(error.code, 'ABORTED');
      assert.equal(error.message, 'Task cancelled');
      assert.equal(error.cause, reason);
      return true;
    });
    await task.settled;
    assert.equal(rt.stats.queued, 0);
  }
  assert.equal((await take(scope.enqueue('ping', options(1)))).value, 1);
});
test('explicit cancellation reads the reason once even when repeated', async (t) => {
  const rt = owned(t);
  const scope = rt.createScope();
  for (const running of [false, true]) {
    let reads = 0;
    const reason = {
      toString() {
        if (++reads > 1) throw new Error('read twice');
        return 'stop';
      },
    };
    const cancel = () => {
      task.cancel(reason);
      task.cancel('again');
    };
    const task = scope.enqueue('progress', options(null, { onProgress: cancel }));
    if (!running) cancel();
    await assert.rejects(task.result, { code: 'ABORTED', message: 'stop' });
    await task.settled;
    assert.equal(reads, 1);
    assert.equal(rt.stats.active, 0);
  }
});

test('cancellation during the async payload check releases the queue without a Worker', async (t) => {
  const rt = owned(t, { maxQueuedTasks: 1 });
  const scope = rt.createScope();
  const controller = new AbortController();
  const input = new Proxy(
    { payload: 1 },
    {
      getOwnPropertyDescriptor(target, key) {
        if (key === 'payload') controller.abort();
        return Reflect.getOwnPropertyDescriptor(target, key);
      },
    },
  );
  const task = scope.enqueuePrepared('ping', {
    ...options(null, { signal: controller.signal }),
    preparationScratchBytes: 8,
    prepareAsync: async () => input,
  });
  await assert.rejects(task.result, { code: 'ABORTED' });
  await task.settled;
  assert.equal(task.state, 'cancelled');
  assert.equal(rt.stats.workerStarts, 0);
  assert.equal(rt.stats.queued, 0);
  assert.equal(rt.stats.reserved.scratchBytes, 0);
  assert.equal((await take(scope.enqueue('ping', options(2)))).value, 2);
});

for (const method of ['enqueue', 'enqueuePrepared']) {
  test(`${method} settles and releases credits for unprintable preparation failures`, async (t) => {
    const rt = runtime({ maxActiveTasks: 1, maxResultLeases: 1 });
    t.after(() => rt.disposeWithin(3000));
    const scope = rt.createScope();
    const revoked = Proxy.revocable({}, {});
    revoked.revoke();
    const original = new Error('original');
    for (const reason of [Object.create(null), revoked.proxy, original, 'plain text']) {
      const task = scope[method]('ping', {
        ...options(null),
        prepare: () => ({
          get payload() {
            throw reason;
          },
        }),
        preparationScratchBytes: 8,
        prepareAsync: async () => {
          throw reason;
        },
      });
      await assert.rejects(task.result, (error) => {
        assert.ok(error instanceof Error);
        if (reason === original) assert.equal(error, original);
        else if (typeof reason === 'string') assert.equal(error.message, reason);
        else assert.equal(error.cause, reason);
        return true;
      });
      await task.settled;
      assert.equal(task.state, 'failed');
      assert.equal(rt.stats.active, 0);
      assert.equal(rt.stats.queued, 0);
      assert.equal(rt.stats.reserved.inputBytes, 0);
      assert.equal(rt.stats.reserved.scratchBytes, 0);
      assert.equal(rt.stats.reserved.outputBytes, 0);
    }
    assert.equal(rt.stats.failed, 4);
    assert.equal((await take(scope.enqueue('ping', options(42)))).value, 42);
  });

  test(`${method} releases reservations when preparation rethrows the abort reason`, async (t) => {
    const rt = runtime({ maxQueuedTasks: 1 });
    t.after(() => rt.disposeWithin(3000));
    const scope = rt.createScope();
    const controller = new AbortController();
    let reads = 0;
    const reason = {
      toString() {
        reads++;
        throw new Error('unprintable');
      },
    };
    const prepare = () => {
      controller.abort(reason);
      controller.signal.throwIfAborted();
    };
    const task = scope[method]('ping', {
      ...options(null, { signal: controller.signal }),
      prepare,
      preparationScratchBytes: 8,
      prepareAsync: async () => prepare(),
    });
    await assert.rejects(task.result, { code: 'ABORTED', message: 'Task cancelled' });
    await task.settled;
    assert.equal(reads, 1);
    assert.equal(rt.stats.queued, 0);
    assert.equal(rt.stats.active, 0);
    assert.equal(rt.stats.reserved.inputBytes, 0);
    assert.equal(rt.stats.reserved.scratchBytes, 0);
    assert.equal(rt.stats.reserved.outputBytes, 0);
    assert.equal((await take(scope.enqueue('ping', options(2)))).value, 2);
  });

  test(`${method} cannot readmit a task cancelled by its Worker factory`, async (t) => {
    const controller = new AbortController();
    const spawn = nodeWorker(new URL('./fixtures/node-worker.mjs', import.meta.url));
    const factory = () => {
      controller.abort();
      return spawn();
    };
    const rt = owned(t, { pools: { cpu: { factory, size: 1 } }, maxResultLeases: 1 });
    const scope = rt.createScope();
    const task = scope[method]('ping', {
      ...options(1, { signal: controller.signal }),
      preparationScratchBytes: 0,
      prepareAsync: async () => ({ payload: 1 }),
    });
    await task.settled;
    assert.equal(task.state, 'cancelled');
    assert.equal(rt.stats.active, 0);
    assert.equal(rt.stats.reserved.inputBytes, 0);
    assert.equal(rt.stats.reserved.outputBytes, 0);
    await assert.rejects(task.result, { code: 'ABORTED' });

    const first = await scope.enqueue('ping', options(2)).result;
    const next = scope.enqueue('ping', options(3));
    await Promise.resolve(); // Allow the queued admission pass to run.
    assert.equal(next.state, 'queued');
    assert.equal(rt.stats.leases, 1);
    first.release();
    first.release();
    assert.equal((await take(next)).value, 3);
    assert.equal(rt.stats.leases, 0);
    assert.equal(rt.stats.cancelled, 1);
    assert.equal(rt.stats.workerStarts, 1);
  });

  test(`${method} stops before transfer when reading the prepared input cancels`, async (t) => {
    const rt = owned(t);
    const scope = rt.createScope();
    for (const trigger of ['payload', 'transfer', 'entry']) {
      const controller = new AbortController();
      const buffer = new ArrayBuffer(4);
      const list = [buffer];
      const input = { payload: buffer, transfer: list };
      const target = trigger === 'entry' ? list : input;
      const key = trigger === 'entry' ? 0 : trigger;
      const value = target[key];
      Object.defineProperty(target, key, {
        get() {
          controller.abort();
          return value;
        },
      });
      const task = scope[method]('ping', {
        ...options(null, { cancellation: 'terminate', signal: controller.signal }),
        preparationScratchBytes: 0,
        prepare: () => input,
        prepareAsync: async () => input,
      });
      await assert.rejects(task.result, { code: 'ABORTED' });
      await task.settled;
      assert.equal(buffer.byteLength, 4);
      assert.equal(rt.stats.inputBytes, 0);
      assert.equal(rt.stats.reserved.inputBytes, 0);
      assert.equal(rt.stats.reserved.outputBytes, 0);
      assert.equal(rt.stats.active, 0);
    }
    assert.equal(rt.stats.cancelled, 3);
    assert.equal(rt.stats.workerTerminations, 0);
  });

  test(`${method} keeps ownership if encoding a graph cancels the task`, async (t) => {
    const rt = owned(t, { maxResultLeases: 1 });
    const scope = rt.createScope();
    const controller = new AbortController();
    const reason = Object.create(null);
    const buffer = new ArrayBuffer(4);
    const value = { buffer, blob: new Blob(['x']) };
    const payload = new Proxy(value, {
      ownKeys(target) {
        controller.abort(reason);
        return Reflect.ownKeys(target);
      },
    });
    const blobLimits = { inputBytes: 1, outputBytes: 1 };
    const prepare = () => ({ payload, transfer: [buffer] });
    const task = scope[method]('ping', {
      ...options(null, { blobLimits, cancellation: 'terminate', signal: controller.signal }),
      prepare,
      preparationScratchBytes: 0,
      prepareAsync: async () => prepare(),
    });
    await assert.rejects(
      task.result,
      (error) => error.code === 'ABORTED' && error.cause === reason,
    );
    await task.settled;
    assert.equal(buffer.byteLength, 4);
    assert.equal(rt.stats.inputBytes, 0);
    assert.equal(rt.stats.cancelled, 1);
    assert.equal(rt.stats.reserved.inputBytes, 0);
    assert.equal(rt.stats.reserved.outputBytes, 0);

    const next = scope.enqueue(
      'ping',
      options(null, {
        blobLimits,
        prepare: () => ({ payload: value, transfer: [buffer] }),
      }),
    );
    const result = await take(next);
    assert.equal(buffer.byteLength, 0);
    assert.equal(result.value.buffer.byteLength, 4);
    assert.equal(await result.value.blob.text(), 'x');
    assert.equal(rt.stats.leases, 0);
  });
}
test('logical cancellation does not free a physically busy worker', async (t) => {
  const rt = owned(t, { maxActiveTasks: 1 });
  const s = rt.createScope();
  const a = s.enqueue('wait', options({ ms: 120 }, { cancellation: 'discard' }));
  await until(() => a.state === 'running');
  a.cancel();
  await assert.rejects(a.result, { code: 'ABORTED' });
  let prepared = false;
  const b = s.enqueue(
    'ping',
    options(null, {
      prepare: () => {
        prepared = true;
        return { payload: 1 };
      },
    }),
  );
  await sleep(20);
  assert.equal(rt.stats.active, 1);
  assert.equal(prepared, false);
  await a.settled;
  await take(b);
  assert.equal(a.state, 'cancelled');
});
test('cooperative checkpoints stop cancellable computation', async (t) => {
  const rt = owned(t);
  const s = rt.createScope();
  const a = s.enqueue('wait', options({ ms: 1000, cooperate: true }));
  await until(() => a.state === 'running');
  a.cancel();
  await a.settled;
  assert.ok(a.timing.totalMs < 700);
  assert.equal(rt.stats.workerTerminations, 0);
});
test('hard cancellation terminates non-interruptible computation and respawns', async (t) => {
  const rt = owned(t, { maxActiveTasks: 1 });
  const s = rt.createScope();
  let started = false;
  const a = s.enqueue(
    'spin',
    options(
      { ms: 2000 },
      {
        cancellation: 'terminate',
        onProgress: () => {
          started = true;
        },
      },
    ),
  );
  await until(() => started);
  a.cancel();
  await a.settled;
  assert.equal(rt.stats.workerTerminations, 1);
  assert.equal((await take(s.enqueue('ping', options(1)))).value, 1);
  assert.equal(rt.stats.workerStarts, 2);
});
for (const [phase, recovery] of [
  ['preparing'],
  ['prepared'],
  ['prepared', 'wait'],
  ['prepared', 'immediate'],
]) {
  for (const trigger of ['abort listener', 'reason conversion']) {
    const suffix = recovery ? ` with ${recovery} Session recovery` : '';
    test(`nested hard cancellation from ${trigger} preserves the ${phase} task${suffix}`, async (t) => {
      const rt = runtime({ maxWorkers: 1 });
      const gate = Promise.withResolvers();
      t.after(() => {
        gate.resolve();
        return rt.dispose();
      });
      const scope = rt.createScope();
      const session = await scope.acquireSession('cpu');
      // Either a sibling finishing or a lease release wakes the blocked lane before reentry.
      const lease =
        recovery === 'immediate' ? await session.enqueue('ping', options(0)).result : null;
      const active = session.enqueue('wait', options({ ms: 5000 }, { cancellation: 'terminate' }));
      await until(() => active.state === 'running');

      let replacement;
      const cancelActive = () => {
        active.cancel();
        lease?.release();
        if (recovery) replacement = scope.acquireSession('cpu', { mode: recovery });
      };
      let preparationSignal;
      const pending = session.enqueuePrepared('ping', {
        budget: { inputBytes: 8, scratchBytes: 0, outputBytes: 8 },
        preparationScratchBytes: 16,
        prepareAsync: async ({ signal }) => {
          preparationSignal = signal;
          if (trigger === 'abort listener') signal.addEventListener('abort', cancelActive);
          if (phase === 'preparing') await gate.promise;
          return { payload: 1 };
        },
      });
      await until(() => pending.state === phase);
      const sibling = lease ? null : session.enqueue('ping', options(2));
      const reason = {
        toString() {
          if (trigger === 'reason conversion') cancelActive();
          return 'stop';
        },
      };
      const events = [];
      void pending.result.catch(() => events.push('result'));
      void pending.settled.then(() => events.push('settled'));
      pending.cancel(reason);

      await assert.rejects(pending.result, (error) => {
        assert.equal(error.code, 'ABORTED');
        assert.equal(error.cause, reason);
        assert.equal(preparationSignal.reason, error);
        return true;
      });
      await assert.rejects(active.result, { code: 'ABORTED' });
      if (sibling) await assert.rejects(sibling.result, { code: 'SESSION_LOST' });
      if (recovery === 'immediate') {
        await assert.rejects(replacement, { code: 'CAPACITY_UNAVAILABLE' });
      }
      await active.settled;
      assert.equal(session.state, 'lost');
      if (phase === 'preparing') {
        assert.equal(pending.state, 'cancelling');
        assert.equal(rt.stats.reserved.scratchBytes, 16);
        gate.resolve();
      }
      await pending.settled;
      assert.equal(pending.state, 'cancelled');
      assert.deepEqual(events, ['result', 'settled']);
      assert.equal(rt.stats.cancelled, 2);
      assert.equal(rt.stats.failed, sibling ? 1 : 0);
      assert.equal(rt.stats.workerTerminations, 1);
      assert.equal(rt.stats.queued, 0);
      assert.equal(rt.stats.leases, 0);
      assert.equal(rt.stats.reserved.scratchBytes, 0);
      const next = recovery === 'wait' ? await replacement : scope;
      assert.equal((await take(next.enqueue('ping', options(42)))).value, 42);
      assert.equal(pending.state, 'cancelled');
    });
  }
}

for (const timing of ['in the abort listener', 'after rejection', 'during Session disposal']) {
  test(`Session loss survives producer cancellation ${timing}`, async (t) => {
    const rt = runtime({ maxWorkers: 1 });
    const gate = Promise.withResolvers();
    t.after(() => {
      gate.resolve();
      return rt.dispose();
    });
    const scope = rt.createScope();
    const session = await scope.acquireSession('cpu');
    const active = session.enqueue('wait', options({ ms: 5000 }, { cancellation: 'terminate' }));
    await until(() => active.state === 'running');

    let preparationSignal;
    const bytes = new Uint8Array(8);
    const pending = session.enqueuePrepared('ping', {
      budget: { inputBytes: 8, scratchBytes: 0, outputBytes: 8 },
      preparationScratchBytes: 16,
      prepareAsync: async ({ signal }) => {
        preparationSignal = signal;
        if (timing === 'in the abort listener') {
          signal.addEventListener('abort', () => pending.cancel('too late'));
        }
        await gate.promise;
        // A late rejection may itself be unsafe to stringify.
        if (timing === 'after rejection') throw Object.create(null);
        return { payload: bytes, transfer: [bytes.buffer] };
      },
    });
    await until(() => pending.state === 'preparing');
    let settled = false;
    void pending.settled.then(() => {
      settled = true;
    });

    active.cancel();
    const failure = await pending.result.catch((error) => error);
    if (timing === 'after rejection') pending.cancel('too late');
    const disposal = timing === 'during Session disposal' ? session.dispose() : undefined;
    await assert.rejects(active.result, { code: 'ABORTED' });
    await active.settled;
    assert.equal(failure.code, 'SESSION_LOST');
    assert.equal(failure, preparationSignal.reason);
    assert.equal(settled, false);
    assert.equal(rt.stats.reserved.scratchBytes, 16);

    gate.resolve();
    await pending.settled;
    await disposal;
    assert.equal(pending.state, 'failed');
    assert.equal(rt.stats.failed, 1);
    assert.equal(rt.stats.cancelled, 1);
    assert.equal(rt.stats.reserved.scratchBytes, 0);
    assert.equal(bytes.byteLength, 8);
    assert.equal((await take(scope.enqueue('ping', options(42)))).value, 42);
  });
}

test('Session loss during budget validation prevents registration of a new producer', async (t) => {
  const rt = owned(t);
  const scope = rt.createScope();
  const session = await scope.acquireSession('cpu');
  const active = session.enqueue('wait', options({ ms: 5000 }, { cancellation: 'terminate' }));
  await until(() => active.state === 'running');

  const budget = {
    get inputBytes() {
      active.cancel();
      return 8;
    },
    scratchBytes: 0,
    outputBytes: 8,
  };
  assert.throws(
    () =>
      session.enqueuePrepared('ping', {
        budget,
        preparationScratchBytes: 16,
        prepareAsync: async () => assert.fail('lost Session started a producer'),
      }),
    { code: 'SESSION_LOST' },
  );
  await active.settled;
  assert.equal(rt.stats.queued, 0);
  assert.equal(rt.stats.reserved.scratchBytes, 0);
  assert.equal((await take(scope.enqueue('ping', options(42)))).value, 42);
});

test('async prepare is rejected immediately and returns all credits', async (t) => {
  const rt = owned(t);
  const h = rt.createScope().enqueue(
    'ping',
    options(null, {
      prepare: () => new Promise(() => {}),
    }),
  );
  await assert.rejects(h.result, {
    code: 'INVALID_ARGUMENT',
    message: /enqueuePrepared for async I\/O and a Worker handler for CPU-heavy work/,
  });
  await h.settled;
  assert.equal(rt.stats.active, 0);
  assert.equal(rt.stats.reserved.inputBytes, 0);
});
test('queue timeout is distinct from execution timeout', async (t) => {
  const rt = owned(t, { maxActiveTasks: 1 });
  const s = rt.createScope();
  const a = s.enqueue('wait', options({ ms: 100 }));
  const b = s.enqueue('ping', options(1, { queueTimeoutMs: 10 }));
  await assert.rejects(b.result, { code: 'QUEUE_TIMEOUT' });
  await take(a);
});
test('physical timeout terminates a hung worker', async (t) => {
  const rt = owned(t, { maxActiveTasks: 1 });
  const s = rt.createScope();
  await take(s.enqueue('ping', options(1)));
  const a = s.enqueue('wait', options({ ms: 2000 }, { executionTimeoutMs: 20 }));
  await assert.rejects(a.result, { code: 'EXECUTION_TIMEOUT' });
  await a.settled;
  assert.equal(rt.stats.workerTerminations, 1);
});
test('unknown task rejected before prepare', async (t) => {
  const rt = owned(t);
  let called = false;
  const task = rt.createScope().enqueue(
    'missing',
    options(null, {
      prepare: () => {
        called = true;
        return { payload: 1 };
      },
    }),
  );
  await assert.rejects(task.result, { code: 'UNKNOWN_TASK' });
  assert.equal(called, false);
});
test('task error does not corrupt the reusable worker', async (t) => {
  const rt = owned(t, { maxActiveTasks: 1 });
  const s = rt.createScope();
  await assert.rejects(s.enqueue('error', options(null)).result, /Deliberate/);
  await take(s.enqueue('ping', options(1)));
  assert.equal(rt.stats.workerStarts, 1);
});
test('worker crash rejects current work and allows a new generation', async (t) => {
  const rt = owned(t, { maxActiveTasks: 1 });
  const s = rt.createScope();
  const a = s.enqueue('crash', options(null));
  await assert.rejects(a.result, { code: 'WORKER_FAILED' });
  await a.settled;
  await take(s.enqueue('ping', options(2)));
  assert.equal(rt.stats.workerStarts, 2);
});
test('oversized input fails without detaching the original', async (t) => {
  const rt = owned(t);
  const bytes = new Uint8Array(20);
  const a = rt.createScope().enqueue(
    'echo',
    options(null, {
      budget: { inputBytes: 10, scratchBytes: 0, outputBytes: 20 },
      prepare: () => ({ payload: { bytes }, transfer: transferBuffers(bytes) }),
    }),
  );
  await assert.rejects(a.result, { code: 'BUDGET_EXCEEDED' });
  assert.equal(bytes.byteLength, 20);
});
test('oversized output rejected in host, credits are released', async (t) => {
  const rt = owned(t);
  const a = rt
    .createScope()
    .enqueue(
      'allocate',
      options({ size: 64 }, { budget: { inputBytes: 1024, scratchBytes: 64, outputBytes: 32 } }),
    );
  await assert.rejects(a.result, { code: 'BUDGET_EXCEEDED' });
  assert.equal(rt.stats.reserved.outputBytes, 0);
});
test('uncloneable input rejects without wedging the slot', async (t) => {
  const rt = owned(t, { maxActiveTasks: 1 });
  const s = rt.createScope();
  await assert.rejects(
    s.enqueue(
      'ping',
      options(() => {}),
    ).result,
  );
  assert.equal((await take(s.enqueue('ping', options(1)))).value, 1);
});
test('uncloneable output becomes a remote error', async (t) => {
  const rt = owned(t);
  await assert.rejects(rt.createScope().enqueue('uncloneable', options(null)).result);
  assert.equal(rt.stats.active, 0);
});
test('observer exceptions do not interfere with completion', async (t) => {
  const rt = owned(t, {
    onDiagnostic: () => {
      throw new Error('observer');
    },
  });
  const result = await take(
    rt.createScope().enqueue(
      'progress',
      options(null, {
        onProgress: () => {
          throw new Error('progress');
        },
      }),
    ),
  );
  assert.equal(result, 3);
  assert.ok(rt.stats.observerErrors >= 1);
});
test('async observer failures are isolated and progress ACKs never wait for observers', async (t) => {
  const spawn = nodeWorker(new URL('./fixtures/node-worker.mjs', import.meta.url));
  let acknowledgements = 0;
  const factory = () => {
    const worker = spawn();
    return {
      ...worker,
      postMessage(message, transfer) {
        if (message.type === 'progress-ack') acknowledgements++;
        worker.postMessage(message, transfer);
      },
    };
  };
  const diagnostics = [];
  const rt = owned(t, {
    pools: { cpu: { factory, size: 1 } },
    onDiagnostic: async (error) => {
      diagnostics.push(error);
      throw new Error('diagnostic failure');
    },
  });
  const scope = rt.createScope();
  const failure = new Error('observer failure');
  let calls = 0;
  for (const pending of [false, true]) {
    const task = scope.enqueue(
      'progress',
      options(null, {
        onProgress: async () => {
          calls++;
          if (pending) return new Promise(() => {});
          throw failure;
        },
      }),
    );
    assert.equal(await take(task), 3);
    await task.settled;
    assert.equal(acknowledgements, calls);
  }
  assert.ok(diagnostics.length > 0);
  assert.ok(diagnostics.length < calls);
  assert.ok(diagnostics.every((error) => error.cause === failure));
  assert.equal(rt.stats.observerErrors, diagnostics.length);
});
test('scope disposal releases leases, cancels children, preserves unrelated scope', async (t) => {
  const rt = owned(t);
  const a = rt.createScope(),
    child = a.createScope(),
    b = rt.createScope();
  const lease = await a.enqueue(
    'allocate',
    options({ size: 16 }, { budget: { inputBytes: 1024, scratchBytes: 0, outputBytes: 16 } }),
  ).result;
  const task = child.enqueue('wait', options({ ms: 40 }));
  await a.dispose();
  await assert.rejects(task.result);
  assert.equal(lease.released, true);
  assert.throws(() => child.enqueue('ping', options(1)), { code: 'CLOSED' });
  assert.equal((await take(b.enqueue('ping', options(2)))).value, 2);
});
test('soft affinity reuses worker-local cache in the same scope', async (t) => {
  const rt = owned(t);
  const s = rt.createScope();
  const opts = (payload) => options(payload, { affinity: 'shard-1' });
  await take(s.enqueue('cache', opts({ key: 'x', value: 12 })));
  assert.equal(await take(s.enqueue('cache', opts({ key: 'x' }))), 12);
});
test('worker-local cache does not cross scopes even on the same worker', async (t) => {
  const rt = owned(t, { maxActiveTasks: 1 });
  const a = rt.createScope(),
    b = rt.createScope();
  await take(a.enqueue('cache', options({ key: 'x', value: 12 })));
  assert.equal(await take(b.enqueue('cache', options({ key: 'x' }))), undefined);
});
test('exclusive session persists non-evictable state and keeps other tasks out', async (t) => {
  const rt = owned(t);
  const s = rt.createScope();
  const session = s.session('cpu');
  const opts = ({ pool, ...rest }) => rest;
  const first = await take(session.enqueue('ping', opts(options(1))));
  await take(session.enqueue('cache', opts(options({ key: 'db', value: 42, pinned: true }))));
  const second = await take(s.enqueue('ping', options(2)));
  assert.notEqual(first.epoch, second.epoch);
  assert.equal(await take(session.enqueue('cache', opts(options({ key: 'db' })))), 42);
  await session.dispose();
  assert.equal(session.state, 'closed');
});
test('session worker loss is fail-closed, never silently rebound', async (t) => {
  const rt = owned(t);
  const session = rt.createScope().session('cpu');
  const { pool, ...opts } = options(null);
  const a = session.enqueue('crash', opts);
  await assert.rejects(a.result);
  await a.settled;
  assert.equal(session.state, 'lost');
  assert.throws(() => session.enqueue('ping', opts), { code: 'SESSION_LOST' });
});
test('priority changes which queued task is admitted next', async (t) => {
  const rt = owned(t, { maxActiveTasks: 1 });
  const s = rt.createScope();
  const blocker = s.enqueue('wait', options({ ms: 50 }));
  await until(() => blocker.state === 'running');
  const order = [];
  const add = (name, priority) =>
    s.enqueue(
      'ping',
      options(null, {
        priority,
        prepare: () => {
          order.push(name);
          return { payload: name };
        },
      }),
    );
  const low = add('low', 'background'),
    high = add('high', 'interactive');
  await Promise.all([take(blocker), take(low), take(high)]);
  assert.deepEqual(order, ['high', 'low']);
});
test('fairness alternates queued request groups', async (t) => {
  const rt = owned(t, { maxActiveTasks: 1 });
  const s = rt.createScope();
  const order = [];
  const add = (group) =>
    s.enqueue(
      'ping',
      options(null, {
        group,
        prepare: () => {
          order.push(group);
          return { payload: group };
        },
      }),
    );
  await Promise.all([take(add('a')), take(add('a')), take(add('b')), take(add('b'))]);
  assert.deepEqual(order, ['a', 'b', 'a', 'b']);
});
test('global worker cap reclaims idle workers across different pools', async (t) => {
  const factory = nodeWorker(new URL('./fixtures/node-worker.mjs', import.meta.url));
  const rt = owned(t, {
    maxWorkers: 1,
    pools: {
      cpu: { factory, size: 1, idleTimeoutMs: 0 },
      other: { factory, size: 1, idleTimeoutMs: 0 },
    },
  });
  const s = rt.createScope();
  await take(s.enqueue('ping', options(1)));
  await take(s.enqueue('ping', options(2, { pool: 'other' })));
  assert.equal(rt.stats.workers, 1);
  assert.equal(rt.stats.workerStarts, 2);
});
test('queue is bounded before heavyweight payload preparation', async (t) => {
  const rt = owned(t, { maxQueuedTasks: 1 });
  const s = rt.createScope();
  const a = s.enqueue('ping', options(1));
  assert.throws(() => s.enqueue('ping', options(2)), { code: 'QUEUE_FULL' });
  await take(a);
});
test('invalid configuration, unknown pools and oversized reservations fail early', async (t) => {
  for (const maxWorkers of [0, -1, NaN, Infinity, 1.5])
    assert.throws(() => runtime({ maxWorkers }));
  const rt = owned(t);
  const s = rt.createScope();
  assert.throws(() => s.enqueue('ping', options(1, { pool: 'missing' })));
  assert.throws(
    () =>
      s.enqueue(
        'ping',
        options(1, { budget: { inputBytes: 2 ** 40, scratchBytes: 0, outputBytes: 0 } }),
      ),
    { code: 'BUDGET_EXCEEDED' },
  );
});
test('200 interleaved requests resolve exactly once with bounded execution', async (t) => {
  const rt = owned(t);
  const s = rt.createScope();
  const values = await Promise.all(
    Array.from({ length: 200 }, (_, i) => take(s.enqueue('ping', options(i)))),
  );
  assert.deepEqual(
    values.map((x) => x.value),
    Array.from({ length: 200 }, (_, i) => i),
  );
  assert.equal(rt.stats.completed, 200);
  assert.equal(rt.stats.active, 0);
  assert.equal(rt.stats.leases, 0);
});
