import { describe, it, expect, vi } from 'vitest';
import {
  createFetchBulkhead,
  createBulkheadFetch,
  FetchBulkheadRejectedError,
  type FetchLike,
} from '../src/index';

function deferred<T>() {
  let resolve!: (value: T | PromiseLike<T>) => void;
  let reject!: (reason?: unknown) => void;
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

function sleep(ms: number) {
  return new Promise<void>((resolve) => setTimeout(resolve, ms));
}

describe('async-bulkhead-fetch', () => {
  it('createBulkheadFetch returns a callable fetch wrapper', async () => {
    const fetchImpl = vi.fn<FetchLike>(async () => new Response('ok'));
    const bulkheadFetch = createBulkheadFetch({ maxConcurrent: 1, fetch: fetchImpl });

    const response = await bulkheadFetch('https://example.test');

    expect(await response.text()).toBe('ok');
    expect(fetchImpl).toHaveBeenCalledOnce();
  });

  it('fails fast when concurrency is full and maxQueue is 0', async () => {
    const first = deferred<Response>();
    const fetchImpl = vi.fn<FetchLike>(() => first.promise);
    const bulkhead = createFetchBulkhead({ maxConcurrent: 1, fetch: fetchImpl });

    const p1 = bulkhead.fetch('https://example.test/slow');
    await vi.waitFor(() => expect(bulkhead.stats().inFlight).toBe(1));

    await expect(bulkhead.fetch('https://example.test/full')).rejects.toMatchObject({
      code: 'FETCH_BULKHEAD_REJECTED',
      reason: 'concurrency_limit',
    });

    expect(fetchImpl).toHaveBeenCalledOnce();

    first.resolve(new Response('done'));
    const response = await p1;
    expect(await response.text()).toBe('done');
    expect(bulkhead.stats().inFlight).toBe(0);
  });

  it('supports bounded waiting and releases queued calls in FIFO order', async () => {
    const calls: string[] = [];
    const fetchImpl = vi.fn<FetchLike>(async (input) => {
      const url = String(input);
      calls.push(url);
      return new Response(url);
    });

    const bulkhead = createFetchBulkhead({ maxConcurrent: 1, maxQueue: 2, fetch: fetchImpl });

    const r1 = await bulkhead.fetch('one');
    const p2 = bulkhead.fetch('two');
    const p3 = bulkhead.fetch('three');

    expect(bulkhead.stats().inFlight).toBe(1);
    expect(bulkhead.stats().pending).toBe(2);
    expect(calls).toEqual(['one']);

    expect(await r1.text()).toBe('one');
    expect(await (await p2).text()).toBe('two');
    expect(await (await p3).text()).toBe('three');

    expect(calls).toEqual(['one', 'two', 'three']);
    expect(bulkhead.stats().inFlight).toBe(0);
    expect(bulkhead.stats().pending).toBe(0);
  });

  it('times out a queued fetch admission without calling fetch', async () => {
    const first = deferred<Response>();
    const fetchImpl = vi.fn<FetchLike>(() => first.promise);
    const bulkhead = createFetchBulkhead({
      maxConcurrent: 1,
      maxQueue: 1,
      queueWaitTimeoutMs: 5,
      fetch: fetchImpl,
    });

    const p1 = bulkhead.fetch('slow');
    await vi.waitFor(() => expect(bulkhead.stats().inFlight).toBe(1));

    await expect(bulkhead.fetch('timeout')).rejects.toMatchObject({ reason: 'timeout' });
    expect(fetchImpl).toHaveBeenCalledOnce();
    expect(bulkhead.stats().pending).toBe(0);

    first.resolve(new Response('done'));
    await (await p1).text();
  });

  it('aborts queued admission using init.signal', async () => {
    const first = deferred<Response>();
    const fetchImpl = vi.fn<FetchLike>(() => first.promise);
    const bulkhead = createFetchBulkhead({ maxConcurrent: 1, maxQueue: 1, fetch: fetchImpl });

    const p1 = bulkhead.fetch('slow');
    await vi.waitFor(() => expect(bulkhead.stats().inFlight).toBe(1));

    const ac = new AbortController();
    const p2 = bulkhead.fetch('queued', { signal: ac.signal });
    await vi.waitFor(() => expect(bulkhead.stats().pending).toBe(1));
    ac.abort();

    await expect(p2).rejects.toMatchObject({ reason: 'aborted' });
    expect(fetchImpl).toHaveBeenCalledOnce();
    expect(bulkhead.stats().pending).toBe(0);

    first.resolve(new Response('done'));
    await (await p1).text();
  });

  it('passes AbortSignal to the underlying fetch after admission', async () => {
    const fetchImpl = vi.fn<FetchLike>(async (_input, init) => {
      expect(init?.signal).toBeInstanceOf(AbortSignal);
      return new Response('ok');
    });

    const bulkhead = createFetchBulkhead({ maxConcurrent: 1, fetch: fetchImpl });
    const ac = new AbortController();

    const response = await bulkhead.fetch('https://example.test', { signal: ac.signal });
    expect(await response.text()).toBe('ok');
  });

  it('holds capacity until response body is consumed by default', async () => {
    const fetchImpl = vi.fn<FetchLike>(async () => new Response('body'));
    const bulkhead = createFetchBulkhead({ maxConcurrent: 1, fetch: fetchImpl });

    const response = await bulkhead.fetch('https://example.test');

    expect(bulkhead.stats().inFlight).toBe(1);
    expect(await response.text()).toBe('body');
    expect(bulkhead.stats().inFlight).toBe(0);
  });

  it('releases capacity when a streamed body is cancelled', async () => {
    const stream = new ReadableStream<Uint8Array>({
      start(controller) {
        controller.enqueue(new TextEncoder().encode('hello'));
      },
    });
    const fetchImpl = vi.fn<FetchLike>(async () => new Response(stream));
    const bulkhead = createFetchBulkhead({ maxConcurrent: 1, fetch: fetchImpl });

    const response = await bulkhead.fetch('https://example.test/stream');
    expect(bulkhead.stats().inFlight).toBe(1);

    await response.body?.cancel();
    expect(bulkhead.stats().inFlight).toBe(0);
  });

  it('can release capacity when headers arrive', async () => {
    const fetchImpl = vi.fn<FetchLike>(async () => new Response('body'));
    const bulkhead = createFetchBulkhead({
      maxConcurrent: 1,
      releaseOn: 'headers',
      fetch: fetchImpl,
    });

    const response = await bulkhead.fetch('https://example.test');

    expect(bulkhead.stats().inFlight).toBe(0);
    expect(await response.text()).toBe('body');
  });

  it('releases capacity when fetch throws', async () => {
    const fetchImpl = vi.fn<FetchLike>(async () => {
      throw new Error('network');
    });
    const bulkhead = createFetchBulkhead({ maxConcurrent: 1, fetch: fetchImpl });

    await expect(bulkhead.fetch('https://example.test')).rejects.toThrow('network');
    expect(bulkhead.stats().inFlight).toBe(0);
  });

  it('emits admit, reject, and release hooks with low-cardinality labels', async () => {
    const events: unknown[] = [];
    const first = deferred<Response>();
    const fetchImpl = vi.fn<FetchLike>(() => first.promise);
    const bulkhead = createFetchBulkhead({
      name: 'outbound',
      label: 'payments-api',
      maxConcurrent: 1,
      fetch: fetchImpl,
      onAdmit: (event) => events.push(['admit', event.name, event.label, event.inFlight]),
      onReject: (event) => events.push(['reject', event.reason, event.label]),
      onRelease: (event) => events.push(['release', event.label, event.inFlight]),
    });

    const p1 = bulkhead.fetch('slow');
    await vi.waitFor(() => expect(bulkhead.stats().inFlight).toBe(1));

    await expect(bulkhead.fetch('full')).rejects.toBeInstanceOf(FetchBulkheadRejectedError);
    first.resolve(new Response('done'));
    await (await p1).text();

    expect(events).toEqual([
      ['admit', 'outbound', 'payments-api', 1],
      ['reject', 'concurrency_limit', 'payments-api'],
      ['release', 'payments-api', 0],
    ]);
  });

  it('supports close() and drain()', async () => {
    const first = deferred<Response>();
    const fetchImpl = vi.fn<FetchLike>(() => first.promise);
    const bulkhead = createFetchBulkhead({ maxConcurrent: 1, maxQueue: 1, fetch: fetchImpl });

    const p1 = bulkhead.fetch('slow');
    await vi.waitFor(() => expect(bulkhead.stats().inFlight).toBe(1));
    const p2 = bulkhead.fetch('queued');
    await vi.waitFor(() => expect(bulkhead.stats().pending).toBe(1));

    bulkhead.close();

    await expect(p2).rejects.toMatchObject({ reason: 'shutdown' });
    expect(bulkhead.stats().closed).toBe(true);

    let drained = false;
    const drainP = bulkhead.drain().then(() => {
      drained = true;
    });

    await sleep(5);
    expect(drained).toBe(false);

    first.resolve(new Response('done'));
    await (await p1).text();
    await drainP;
    expect(drained).toBe(true);
  });
});
