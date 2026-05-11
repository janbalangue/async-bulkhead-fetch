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
    const fetchImpl = vi.fn<FetchLike>((input) => {
      if (String(input) === 'slow') return first.promise;
      return Promise.resolve(new Response(String(input)));
    });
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

  it('rejects with queue_limit when the bounded queue is full', async () => {
    const first = deferred<Response>();
    const fetchImpl = vi.fn<FetchLike>((input) => {
      if (String(input) === 'slow') return first.promise;
      return Promise.resolve(new Response(String(input)));
    });
    const bulkhead = createFetchBulkhead({ maxConcurrent: 1, maxQueue: 1, fetch: fetchImpl });

    const p1 = bulkhead.fetch('slow');
    await vi.waitFor(() => expect(bulkhead.stats().inFlight).toBe(1));
    const p2 = bulkhead.fetch('queued');
    await vi.waitFor(() => expect(bulkhead.stats().pending).toBe(1));

    await expect(bulkhead.fetch('overflow')).rejects.toMatchObject({ reason: 'queue_limit' });
    expect(fetchImpl).toHaveBeenCalledOnce();

    first.resolve(new Response('done'));
    await (await p1).text();
    await (await p2).text();
  });

  it('supports per-call release, timeout, label, and metadata overrides', async () => {
    const events: unknown[] = [];
    const first = deferred<Response>();
    const fetchImpl = vi.fn<FetchLike>((input) => {
      if (String(input) === 'slow') return first.promise;
      return Promise.resolve(new Response('ok'));
    });
    const bulkhead = createFetchBulkhead({
      maxConcurrent: 1,
      maxQueue: 1,
      queueWaitTimeoutMs: 1000,
      releaseOn: 'body',
      label: 'default-label',
      metadata: () => ({ source: 'default' }),
      fetch: fetchImpl,
      onRelease: (event) => events.push(['release', event.releaseOn, event.label, event.metadata]),
    });

    const headersResponse = await bulkhead.fetch('headers', undefined, {
      releaseOn: 'headers',
      label: 'per-call-label',
      metadata: { source: 'per-call' },
    });

    expect(bulkhead.stats().inFlight).toBe(0);
    expect(await headersResponse.text()).toBe('ok');
    expect(events).toContainEqual([
      'release',
      'headers',
      'per-call-label',
      { source: 'per-call' },
    ]);

    const p1 = bulkhead.fetch('slow');
    await vi.waitFor(() => expect(bulkhead.stats().inFlight).toBe(1));
    await expect(bulkhead.fetch('timeout', undefined, { queueWaitTimeoutMs: 1 })).rejects.toMatchObject({
      reason: 'timeout',
    });

    first.resolve(new Response('done'));
    await (await p1).text();
  });

  it('counts synchronous and asynchronous hook failures without failing fetches', async () => {
    const fetchImpl = vi.fn<FetchLike>(async () => new Response('ok'));
    const bulkhead = createFetchBulkhead({
      maxConcurrent: 1,
      fetch: fetchImpl,
      onAdmit: () => {
        throw new Error('sync hook failed');
      },
      onRelease: async () => {
        throw new Error('async hook failed');
      },
    });

    const response = await bulkhead.fetch('https://example.test');
    expect(await response.text()).toBe('ok');

    await vi.waitFor(() => expect(bulkhead.stats().hookErrors).toBe(2));
  });

  it('releases capacity immediately for null-body responses', async () => {
    const fetchImpl = vi.fn<FetchLike>(async () => new Response(null, { status: 204 }));
    const bulkhead = createFetchBulkhead({ maxConcurrent: 1, fetch: fetchImpl });

    const response = await bulkhead.fetch('https://example.test/no-content');

    expect(response.status).toBe(204);
    expect(bulkhead.stats().inFlight).toBe(0);
  });

  it('releases capacity when body consumption errors', async () => {
    const stream = new ReadableStream<Uint8Array>({
      pull() {
        throw new Error('stream failed');
      },
    });
    const fetchImpl = vi.fn<FetchLike>(async () => new Response(stream));
    const bulkhead = createFetchBulkhead({ maxConcurrent: 1, fetch: fetchImpl });

    const response = await bulkhead.fetch('https://example.test/bad-stream');
    await expect(response.text()).rejects.toThrow('stream failed');
    expect(bulkhead.stats().inFlight).toBe(0);
  });

  it('keeps body-scoped capacity until all cloned response bodies settle', async () => {
    const fetchImpl = vi.fn<FetchLike>(async () => new Response('body'));
    const bulkhead = createFetchBulkhead({ maxConcurrent: 1, fetch: fetchImpl });

    const response = await bulkhead.fetch('https://example.test/clone');
    const clone = response.clone();

    expect(await response.text()).toBe('body');
    expect(bulkhead.stats().inFlight).toBe(1);

    expect(await clone.text()).toBe('body');
    expect(bulkhead.stats().inFlight).toBe(0);
  });

  it('releases body-scoped capacity when the caller aborts after headers', async () => {
    const ac = new AbortController();
    const stream = new ReadableStream<Uint8Array>({
      start(controller) {
        controller.enqueue(new TextEncoder().encode('partial'));
      },
    });
    const fetchImpl = vi.fn<FetchLike>(async () => new Response(stream));
    const bulkhead = createFetchBulkhead({ maxConcurrent: 1, fetch: fetchImpl });

    await bulkhead.fetch('https://example.test/abort-after-headers', { signal: ac.signal });
    expect(bulkhead.stats().inFlight).toBe(1);

    ac.abort();
    expect(bulkhead.stats().inFlight).toBe(0);
  });

  it('validates releaseOn options before admission', async () => {
    const fetchImpl = vi.fn<FetchLike>(async () => new Response('ok'));

    expect(() =>
      createFetchBulkhead({ maxConcurrent: 1, releaseOn: 'invalid' as never, fetch: fetchImpl }),
    ).toThrow("releaseOn must be 'body' or 'headers'");

    const bulkhead = createFetchBulkhead({ maxConcurrent: 1, fetch: fetchImpl });
    await expect(
      bulkhead.fetch('https://example.test', undefined, { releaseOn: 'invalid' as never }),
    ).rejects.toThrow("releaseOn must be 'body' or 'headers'");
    expect(fetchImpl).not.toHaveBeenCalled();
    expect(bulkhead.stats().inFlight).toBe(0);
  });

  it('supports destructured close() and drain(), and rejects new calls after close()', async () => {
    const first = deferred<Response>();
    const fetchImpl = vi.fn<FetchLike>(() => first.promise);
    const bulkhead = createFetchBulkhead({ maxConcurrent: 1, fetch: fetchImpl });

    const p1 = bulkhead.fetch('slow');
    await vi.waitFor(() => expect(bulkhead.stats().inFlight).toBe(1));

    const { close, drain } = bulkhead;
    close();

    await expect(bulkhead.fetch('after-close')).rejects.toMatchObject({ reason: 'shutdown' });

    let drained = false;
    const drainP = drain().then(() => {
      drained = true;
    });

    await sleep(5);
    expect(drained).toBe(false);

    first.resolve(new Response('done'));
    await (await p1).text();
    await drainP;
    expect(drained).toBe(true);
  });

  it('removes fallback combined-signal listeners after release', async () => {
    const originalAny = AbortSignal.any;
    Object.defineProperty(AbortSignal, 'any', {
      configurable: true,
      value: undefined,
    });

    try {
      const initController = new AbortController();
      const optionController = new AbortController();
      const initRemove = vi.spyOn(initController.signal, 'removeEventListener');
      const optionRemove = vi.spyOn(optionController.signal, 'removeEventListener');
      const fetchImpl = vi.fn<FetchLike>(async (_input, init) => {
        expect(init?.signal).not.toBe(initController.signal);
        expect(init?.signal).not.toBe(optionController.signal);
        return new Response('ok');
      });
      const bulkhead = createFetchBulkhead({ maxConcurrent: 1, fetch: fetchImpl });

      const response = await bulkhead.fetch(
        'https://example.test/combined-signal',
        { signal: initController.signal },
        { signal: optionController.signal },
      );
      await response.text();

      expect(initRemove).toHaveBeenCalledWith('abort', expect.any(Function));
      expect(optionRemove).toHaveBeenCalledWith('abort', expect.any(Function));
      expect(bulkhead.stats().inFlight).toBe(0);
    } finally {
      Object.defineProperty(AbortSignal, 'any', {
        configurable: true,
        value: originalAny,
      });
    }
  });

});
