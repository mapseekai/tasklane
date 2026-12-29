import {
  binaryByteLength,
  createWorkerRuntime,
  iterateResults,
  type WorkerEndpoint,
  type WorkerSession,
  type TaskHandle,
  type TaskMap,
  type TaskOptions,
  type PreparedTaskOptions,
  type RemoteErrorInfo,
} from '../src/index.js';
import { output, type TaskHandlers } from '../src/host.js';

type Tasks = {
  convert: { input: Float64Array; output: Float32Array };
  ping: { input: string; output: number };
};
declare const factory: () => WorkerEndpoint;
const runtime = createWorkerRuntime<Tasks>({ pools: { cpu: { factory, size: 2 } } });
const scope = runtime.createScope();
const task = scope.enqueue('convert', {
  pool: 'cpu',
  budget: { inputBytes: 16, scratchBytes: 0, outputBytes: 8 },
  prepare: () => ({ payload: new Float64Array(2) }),
});
const result: Promise<Float32Array> = task.result.then((lease) => lease.value);
void result;
const prepared = scope.enqueuePrepared('convert', {
  pool: 'cpu',
  budget: { inputBytes: 16, scratchBytes: 0, outputBytes: 8 },
  preparationScratchBytes: 32,
  prepareAsync: async ({ signal }) => {
    signal.throwIfAborted();
    return { payload: new Float64Array(2) };
  },
});
const preparedResult: Promise<Float32Array> = prepared.result.then((lease) => lease.value);
void preparedResult;
scope.session('cpu').enqueuePrepared('ping', {
  budget: { inputBytes: 8, scratchBytes: 0, outputBytes: 8 },
  preparationScratchBytes: 0,
  prepareAsync: async () => ({ payload: 'text' }),
});
const chunks = iterateResults({
  next: (signal) =>
    scope.enqueue('ping', {
      pool: 'cpu',
      budget: { inputBytes: 8, scratchBytes: 0, outputBytes: 8 },
      signal,
      prepare: () => ({ payload: 'text' }),
    }),
  isDone: (value) => value === 0,
  close: () => scope.dispose(),
});
const iterator: AsyncIterableIterator<number> = chunks;
void iterator;
const cleanupRetry: Promise<void> = chunks.retryCleanup();
void cleanupRetry;
const info: RemoteErrorInfo = {
  name: 'DataError',
  message: 'failed',
  code: 'DOMAIN_CODE',
  details: { limit: 10 },
};
void info;
// @ts-expect-error Unknown task names must not typecheck.
scope.enqueue('unknown', {});
// @ts-expect-error Wrong input type must not typecheck.
scope.enqueue('convert', {
  pool: 'cpu',
  budget: { inputBytes: 0, scratchBytes: 0, outputBytes: 0 },
  prepare: () => ({ payload: 'wrong' }),
});
const handlers: TaskHandlers<Tasks> = {
  convert: (values) => output(Float32Array.from(values)),
  ping: (text) => output(text.length),
};
void handlers;

// A name chosen independently of its options must accept the payload for every possible key.
declare const dynamicName: keyof Tasks;
declare const bound: WorkerSession<Tasks>;
const replicas = scope.sessionGroup([bound]);
const textOptions = {
  pool: 'cpu',
  budget: { inputBytes: 16, scratchBytes: 0, outputBytes: 8 },
  prepare: () => ({ payload: 'text' }),
};
const preparedText = {
  ...textOptions,
  preparationScratchBytes: 0,
  prepareAsync: async () => ({ payload: 'text' }),
};
// @ts-expect-error The selected task could require a Float64Array.
scope.enqueue(dynamicName, textOptions);
// @ts-expect-error Async preparation must also match the selected task.
scope.enqueuePrepared(dynamicName, preparedText);
// @ts-expect-error Binding a session does not narrow the task name.
bound.enqueue(dynamicName, textOptions);
// @ts-expect-error A session can also select convert.
bound.enqueuePrepared(dynamicName, preparedText);
// @ts-expect-error Group dispatch must retain the input contract.
replicas.enqueue(dynamicName, textOptions);
// @ts-expect-error Group dispatch also checks async input.
replicas.enqueuePrepared(dynamicName, preparedText);
// @ts-expect-error Widening the explicit key cannot make a wrong payload safe.
scope.enqueue<keyof Tasks>('convert', textOptions);

if (dynamicName === 'ping') {
  const narrowed: TaskHandle<number>[] = [
    scope.enqueue(dynamicName, textOptions),
    scope.enqueuePrepared(dynamicName, preparedText),
    bound.enqueue(dynamicName, textOptions),
    bound.enqueuePrepared(dynamicName, preparedText),
    replicas.enqueue(dynamicName, textOptions),
    replicas.enqueuePrepared(dynamicName, preparedText),
  ];
  void narrowed;
}
type Related = Tasks & { other: { input: string | number; output: boolean } };
const related = createWorkerRuntime<Related>({
  pools: { cpu: { factory, size: 1 } },
}).createScope();
declare const compatibleName: 'ping' | 'other';
const shared: TaskHandle<number | boolean> = related.enqueue(compatibleName, textOptions);
const unionInput: TaskHandle<boolean> = related.enqueue('other', {
  ...textOptions,
  prepare: ({ signal }) => ({ payload: signal.aborted ? 'stop' : 1 }),
});
// @ts-expect-error Only other accepts a number.
related.enqueue(compatibleName, { ...textOptions, prepare: () => ({ payload: 1 }) });
type Paired = ['ping', TaskOptions<string>] | ['convert', TaskOptions<Float64Array>];
declare const paired: Paired;
function forward(...args: Paired) {
  return scope.enqueue(...args);
}
declare const pairedAsync:
  | ['ping', PreparedTaskOptions<string>]
  | ['convert', PreparedTaskOptions<Float64Array>];
const pairedTasks: TaskHandle<number | Float32Array>[] = [
  forward(...paired),
  related.enqueue(...paired),
  related.enqueuePrepared(...pairedAsync),
  bound.enqueue(...paired),
  bound.enqueuePrepared(...pairedAsync),
  replicas.enqueue(...paired),
  replicas.enqueuePrepared(...pairedAsync),
];
void [shared, unionInput, pairedTasks];

// An index signature must not erase the declared input types of known keys.
type OpenTasks = TaskMap & Tasks;
const openScope = createWorkerRuntime<OpenTasks>({
  pools: { cpu: { factory, size: 1 } },
}).createScope();
const openSession = openScope.session('cpu');
const openGroup = openScope.sessionGroup([openSession]);
// @ts-expect-error Known keys retain their declared input types.
openScope.enqueue('convert', textOptions);
// @ts-expect-error Async scope preparation also retains the known input.
openScope.enqueuePrepared('convert', preparedText);
// @ts-expect-error A session must check the declared task.
openSession.enqueue('convert', textOptions);
// @ts-expect-error Async session preparation must check the declared task.
openSession.enqueuePrepared('convert', preparedText);
// @ts-expect-error The group cannot fall back to the index signature.
openGroup.enqueue('convert', textOptions);
// @ts-expect-error The async group cannot fall back to the index signature.
openGroup.enqueuePrepared('convert', preparedText);
const openPair: TaskHandle<number | Float32Array> = openScope.enqueue(...paired);
openScope.enqueue('extension', textOptions);
const defaultArgs: Parameters<WorkerSession['enqueue']> = ['ping', textOptions];
void [openPair, defaultArgs];

// Extracting the public parameters must keep a tuple that can be spread back into the method.
const single = createWorkerRuntime<Pick<Tasks, 'ping'>>({
  pools: { cpu: { factory, size: 1 } },
}).createScope();
const singleSession = single.session('cpu');
const singleGroup = single.sessionGroup([singleSession]);
const scopeArgs: Parameters<typeof single.enqueue> = ['ping', textOptions];
const preparedScopeArgs: Parameters<typeof single.enqueuePrepared> = ['ping', preparedText];
const sessionArgs: Parameters<typeof singleSession.enqueue> = ['ping', textOptions];
const preparedSessionArgs: Parameters<typeof singleSession.enqueuePrepared> = [
  'ping',
  preparedText,
];
const groupArgs: Parameters<typeof singleGroup.enqueue> = ['ping', textOptions];
const preparedGroupArgs: Parameters<typeof singleGroup.enqueuePrepared> = ['ping', preparedText];
const forwarded: TaskHandle<number>[] = [
  single.enqueue(...scopeArgs),
  single.enqueuePrepared(...preparedScopeArgs),
  singleSession.enqueue(...sessionArgs),
  singleSession.enqueuePrepared(...preparedSessionArgs),
  singleGroup.enqueue(...groupArgs),
  singleGroup.enqueuePrepared(...preparedGroupArgs),
];
declare const extracted: Parameters<typeof scope.enqueue>;
const dynamicResult: TaskHandle<number | Float32Array> = scope.enqueue(...extracted);
// @ts-expect-error Extracting the parameters must not allow a mismatched name and payload.
const mismatched: Parameters<typeof scope.enqueue> = ['convert', textOptions];
void [forwarded, dynamicResult, mismatched];

// Inline preparation must contextually type nested literals, even for a shared input.
type Tagged = {
  exact: { input: { kind: 's'; amount: number }; output: number };
  wide: { input: { kind: 's' | 't'; amount: number }; output: boolean };
};
const tagged = createWorkerRuntime<Tagged>({
  pools: { cpu: { factory, size: 1 } },
}).createScope();
const session = tagged.session('cpu');
const group = tagged.sessionGroup([session]);
const budget = textOptions.budget;
const asyncBudget = { budget, preparationScratchBytes: 0 };
declare const tag: keyof Tagged;
const exact: TaskHandle<number> = tagged.enqueue('exact', {
  pool: 'cpu',
  budget,
  prepare: ({ signal }) => ({ payload: { kind: 's', amount: Number(signal.aborted) } }),
});
tagged.enqueuePrepared(tag, {
  ...asyncBudget,
  pool: 'cpu',
  prepareAsync: async () => ({ payload: { kind: 's', amount: 1 } }),
});
session.enqueue(tag, { budget, prepare: () => ({ payload: { kind: 's', amount: 1 } }) });
session.enqueuePrepared('exact', {
  ...asyncBudget,
  prepareAsync: async () => ({ payload: { kind: 's', amount: 1 } }),
});
group.enqueue('exact', { budget, prepare: () => ({ payload: { kind: 's', amount: 1 } }) });
group.enqueuePrepared(tag, {
  ...asyncBudget,
  prepareAsync: async () => ({ payload: { kind: 's', amount: 1 } }),
});
// @ts-expect-error Only wide accepts kind t.
tagged.enqueue(tag, {
  pool: 'cpu',
  budget,
  prepare: () => ({ payload: { kind: 't', amount: 1 } }),
});
function sharedInput<K extends 'ping' | 'other'>(key: K, opts: TaskOptions<string>) {
  return related.enqueue(key, opts);
}
const generic: TaskHandle<number> = sharedInput('ping', textOptions);
void [exact, generic];

const files = createWorkerRuntime<{ open: { input: File; output: Blob } }>({
  pools: { files: { factory, size: 1 } },
});
files
  .createScope()
  .session('files')
  .enqueue('open', {
    budget: { inputBytes: 4096, scratchBytes: 0, outputBytes: 4096 },
    blobLimits: { inputBytes: 1024, outputBytes: 1024 },
    prepare: () => ({ payload: new File(['data'], 'input.tif') }),
  });

binaryByteLength(new Uint8Array(8), { maxObjects: 10, maxEntries: 100 });
// @ts-expect-error Traversal limits use the structured options API.
binaryByteLength(new Uint8Array(8), 10);

// @ts-expect-error Main-thread preparation must be synchronous.
scope.enqueue('ping', {
  pool: 'cpu',
  budget: { inputBytes: 8, scratchBytes: 0, outputBytes: 8 },
  prepare: async () => ({ payload: 'text' }),
});

const resident = scope.resources.acquire({ kind: 'resident', bytes: 32 });
resident.resize(64);
const heldBytes: number = resident.bytes;
void heldBytes;
resident.release();
const admission = scope.acquireSession('cpu', {
  mode: 'immediate',
  reclaimable: true,
  reclaimPriority: 10,
  residentBytes: 32,
});
void admission.then((session) => session.resident?.resize(64));
void admission;
scope.enqueue('ping', {
  pool: 'cpu',
  affinity: { keys: ['block-a', 'block-b'] },
  budget: { inputBytes: 8, scratchBytes: 0, outputBytes: 8 },
  prepare: () => ({ payload: 'text' }),
});
// @ts-expect-error Resident budgets require an explicit supported kind.
scope.resources.acquire({ kind: 'gpu', bytes: 8 });
// @ts-expect-error Affinity keys must be strings.
scope.enqueue('ping', {
  pool: 'cpu',
  affinity: { keys: [1] },
  budget: { inputBytes: 8, scratchBytes: 0, outputBytes: 8 },
  prepare: () => ({ payload: 'text' }),
});

import { iterateSizedResults, type ChunkDescriptor } from '../src/index.js';
import { createSizedResultSource } from '../src/host.js';
const chunkRuntime = createWorkerRuntime<{
  describe: { input: null; output: ChunkDescriptor };
  take: { input: string; output: Uint8Array };
}>({ pools: { cpu: { factory, size: 1 } } });
const chunkSession = chunkRuntime.createScope().session('cpu');
const sizedIterator: AsyncIterableIterator<Uint8Array> = iterateSizedResults({
  session: chunkSession,
  task: 'take',
  maxChunkBytes: 1024,
  budget: { inputBytes: 256, scratchBytes: 0 },
  describe: (signal) =>
    chunkSession.enqueue('describe', {
      budget: { inputBytes: 0, scratchBytes: 0, outputBytes: 1024 },
      signal,
      prepare: () => ({ payload: null }),
    }),
  prepare: (chunk) => ({ payload: chunk.token }),
  close: () => chunkSession.dispose(),
});
void sizedIterator;
declare const chunkName: 'take' | 'describe';
iterateSizedResults({
  session: chunkSession,
  task: chunkName,
  maxChunkBytes: 1024,
  budget: { inputBytes: 256, scratchBytes: 0 },
  describe: () =>
    chunkSession.enqueue('describe', {
      budget: { inputBytes: 0, scratchBytes: 0, outputBytes: 1024 },
      prepare: () => ({ payload: null }),
    }),
  // @ts-expect-error Only take accepts the string token.
  prepare: (chunk) => ({ payload: chunk.token }),
  close: () => chunkSession.dispose(),
});
const chunkSource = createSizedResultSource({
  maxChunkBytes: 16,
  plan: () => ({
    outputBytes: 16,
    encode: () => output(new Uint8Array(16)),
    dispose() {},
  }),
});
void chunkSource;

import type { MaintenanceReport, SessionGroup, ResourceCacheReport } from '../src/index.js';
import type { ScopedCache } from '../src/host.js';
declare const workerCache: ScopedCache;
const report: ResourceCacheReport = {
  hits: 1,
  misses: 2,
  evictions: 0,
  keys: ['block'],
  usedBytes: 16,
};
const cacheResource = workerCache.setResource('reader', {}, 16, () => {}, {
  trim: async (target) => target,
});
cacheResource.report(report);
const maintenance: Promise<MaintenanceReport> = runtime.resizePool('cpu', {
  size: 1,
  cacheBytes: 0,
});
void maintenance;
void runtime.trim({
  pool: 'cpu',
  cacheBytesPerWorker: 0,
  workersPerPool: 1,
  reclaimSessions: false,
});
void runtime.setMemoryPressure('moderate');
void admission.then((session) => {
  const group: SessionGroup<Tasks> = scope.sessionGroup([session]);
  const value: Promise<number> = group
    .enqueue('ping', {
      affinity: { keys: ['block'] },
      budget: { inputBytes: 8, scratchBytes: 0, outputBytes: 8 },
      prepare: () => ({ payload: 'test' }),
    })
    .result.then((lease) => lease.value);
  void value;
  group.enqueuePrepared('convert', {
    affinity: 'block',
    budget: { inputBytes: 16, scratchBytes: 0, outputBytes: 8 },
    preparationScratchBytes: 0,
    prepareAsync: async () => ({ payload: new Float64Array(2) }),
  });
  // @ts-expect-error Groups preserve task input contracts.
  group.enqueue('ping', {
    budget: { inputBytes: 8, scratchBytes: 0, outputBytes: 8 },
    prepare: () => ({ payload: 42 }),
  });
});
// @ts-expect-error Pressure signals are bounded categories.
void runtime.setMemoryPressure('extreme');
createWorkerRuntime({
  pools: {
    cpu: {
      factory,
      size: 4,
      cacheBytes: 1024,
      interactiveWorkers: 1,
      adaptive: {
        minWorkers: 2,
        minCacheBytes: 128,
        sampleMs: 1000,
        idleMs: 30000,
        missRatio: 0.25,
      },
    },
  },
  interactiveReserve: {
    workers: 1,
    activeTasks: 1,
    preparingTasks: 1,
    resultLeases: 1,
    budgets: { outputBytes: 1024 },
  },
});
