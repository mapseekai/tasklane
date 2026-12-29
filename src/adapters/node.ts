import { parentPort, type TransferListItem, Worker, type WorkerOptions } from 'node:worker_threads';
import { asError } from '../errors.js';
import type { MessagePortLike, WorkerEndpoint } from '../types.js';

/** Separate entry point keeps node:worker_threads out of browser bundles. */
export function nodeWorker(url: string | URL, options: WorkerOptions = {}): () => WorkerEndpoint {
  return () => {
    return nodeEndpoint(new Worker(url, options));
  };
}

/** Wrap a dedicated Node Worker, retaining an error sink until physical exit. */
export function nodeEndpoint(worker: Worker): WorkerEndpoint {
  let stopping = false;
  // Keep an error sink for the entire physical lifetime, including unsubscribe -> exit.
  const protect = () => {};
  worker.on('error', protect);
  worker.once('exit', () => worker.off('error', protect));
  return {
    postMessage: (value, transfer = []) =>
      worker.postMessage(value, [...transfer] as TransferListItem[]),
    onMessage(listener) {
      worker.on('message', listener);
      return () => worker.off('message', listener);
    },
    onFailure(listener) {
      // Uncaught Worker exceptions can be arbitrary thrown values, including null.
      const fail = (value: unknown) => listener(asError(value));
      const exit = (code: number) => {
        if (!stopping) listener(new Error(`Worker exited unexpectedly (code ${code})`));
      };
      worker.on('error', fail);
      worker.on('messageerror', fail);
      worker.on('exit', exit);
      return () => {
        worker.off('error', fail);
        worker.off('messageerror', fail);
        worker.off('exit', exit);
      };
    },
    async terminate() {
      stopping = true;
      await worker.terminate();
    },
  };
}

export function nodeHost(): MessagePortLike {
  const port = parentPort;
  if (!port) throw new Error('nodeHost must be called inside a worker thread');
  return {
    postMessage: (value, transfer = []) =>
      port.postMessage(value, [...transfer] as TransferListItem[]),
    onMessage(listener) {
      port.on('message', listener);
      return () => port.off('message', listener);
    },
  };
}
