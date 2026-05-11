import { createBulkhead, type RejectReason, type Stats } from 'async-bulkhead-ts';

export type FetchLike = (
  input: RequestInfo | URL,
  init?: RequestInit,
) => Promise<Response>;

export type FetchBulkheadReleaseOn = 'body' | 'headers';

export type FetchBulkheadRequestOptions = {
  /** Admission wait timeout only. Does not timeout the downstream HTTP request. */
  queueWaitTimeoutMs?: number;
  /** Optional extra signal for admission + downstream fetch. init.signal is also honored. */
  signal?: AbortSignal;
  /** Override the default release policy for this call. */
  releaseOn?: FetchBulkheadReleaseOn;
  /** Low-cardinality label for hooks/metrics, such as "stripe" or "GET /search". */
  label?: string;
  /** Request-scoped metadata for logs/traces. Avoid using high-cardinality values as metric labels. */
  metadata?: Record<string, unknown>;
};

export type FetchBulkheadEvent = {
  name?: string;
  label?: string;
  metadata?: Record<string, unknown>;
  inFlight: number;
  pending: number;
  maxConcurrent: number;
  maxQueue: number;
  closed: boolean;
};

export type FetchBulkheadRejectEvent = FetchBulkheadEvent & {
  reason: RejectReason;
};

export type FetchBulkheadReleaseEvent = FetchBulkheadEvent & {
  releaseOn: FetchBulkheadReleaseOn;
};

export type FetchBulkheadOptions = {
  name?: string;
  maxConcurrent: number;
  maxQueue?: number;
  /** Default admission wait timeout only. Does not timeout the downstream HTTP request. */
  queueWaitTimeoutMs?: number;
  /** Fetch implementation to wrap. Defaults to globalThis.fetch. */
  fetch?: FetchLike;
  /**
   * When to release capacity.
   *
   * - 'body' holds capacity until the response body is consumed, cancelled, or errors.
   * - 'headers' releases as soon as fetch resolves with response headers.
   */
  releaseOn?: FetchBulkheadReleaseOn;
  /** Low-cardinality label for hooks/metrics. Prefer dependency names over raw URLs. */
  label?: string | ((input: RequestInfo | URL, init?: RequestInit) => string | undefined);
  /** Request-scoped details for logs/traces. Avoid using metadata as metric labels. */
  metadata?: (
    input: RequestInfo | URL,
    init?: RequestInit,
  ) => Record<string, unknown> | undefined;
  onAdmit?: (event: FetchBulkheadEvent) => void | Promise<void>;
  onReject?: (event: FetchBulkheadRejectEvent) => void | Promise<void>;
  onRelease?: (event: FetchBulkheadReleaseEvent) => void | Promise<void>;
};

export type FetchBulkheadStats = Stats & {
  name?: string;
  hookErrors: number;
};

export type BulkheadFetch = (
  input: RequestInfo | URL,
  init?: RequestInit,
  options?: FetchBulkheadRequestOptions,
) => Promise<Response>;

export type FetchBulkhead = {
  fetch: BulkheadFetch;
  stats(): FetchBulkheadStats;
  close(): void;
  drain(): Promise<void>;
};

export class FetchBulkheadRejectedError extends Error {
  readonly code = 'FETCH_BULKHEAD_REJECTED' as const;

  constructor(readonly reason: RejectReason) {
    super(`Fetch bulkhead rejected: ${reason}`);
    this.name = 'FetchBulkheadRejectedError';
  }
}

function isPromiseLike(value: unknown): value is PromiseLike<unknown> {
  return (
    typeof value === 'object' &&
    value !== null &&
    'then' in value &&
    typeof (value as { then?: unknown }).then === 'function'
  );
}

function assertReleaseOn(value: unknown): asserts value is FetchBulkheadReleaseOn {
  if (value !== 'body' && value !== 'headers') {
    throw new Error("releaseOn must be 'body' or 'headers'");
  }
}

type SignalState = {
  signal?: AbortSignal;
  cleanup(): void;
};

function abortControllerFrom(source: AbortSignal, controller: AbortController) {
  try {
    controller.abort(source.reason);
  } catch {
    controller.abort();
  }
}

function getSignal(init?: RequestInit, options?: FetchBulkheadRequestOptions): SignalState {
  const initSignal = init?.signal ?? undefined;
  const optionSignal = options?.signal;

  if (!initSignal) return { signal: optionSignal, cleanup() {} };
  if (!optionSignal || optionSignal === initSignal) return { signal: initSignal, cleanup() {} };

  if (typeof AbortSignal !== 'undefined' && typeof AbortSignal.any === 'function') {
    return { signal: AbortSignal.any([initSignal, optionSignal]), cleanup() {} };
  }

  const controller = new AbortController();
  const abortFromInit = () => abortControllerFrom(initSignal, controller);
  const abortFromOption = () => abortControllerFrom(optionSignal, controller);

  if (initSignal.aborted) {
    abortControllerFrom(initSignal, controller);
    return { signal: controller.signal, cleanup() {} };
  }

  if (optionSignal.aborted) {
    abortControllerFrom(optionSignal, controller);
    return { signal: controller.signal, cleanup() {} };
  }

  initSignal.addEventListener('abort', abortFromInit, { once: true });
  optionSignal.addEventListener('abort', abortFromOption, { once: true });

  return {
    signal: controller.signal,
    cleanup() {
      initSignal.removeEventListener('abort', abortFromInit);
      optionSignal.removeEventListener('abort', abortFromOption);
    },
  };
}

function withSignal(init: RequestInit | undefined, signal: AbortSignal | undefined): RequestInit | undefined {
  if (!signal) return init;
  if (init?.signal === signal) return init;
  return { ...(init ?? {}), signal };
}

function safeLabel(
  label: FetchBulkheadOptions['label'],
  input: RequestInfo | URL,
  init: RequestInit | undefined,
): string | undefined {
  if (typeof label === 'string') return label;
  if (typeof label !== 'function') return undefined;
  try {
    return label(input, init);
  } catch {
    return undefined;
  }
}

function safeMetadata(
  metadata: FetchBulkheadOptions['metadata'],
  input: RequestInfo | URL,
  init: RequestInit | undefined,
): Record<string, unknown> | undefined {
  if (!metadata) return undefined;
  try {
    return metadata(input, init);
  } catch {
    return undefined;
  }
}

type BodyReleaseTracker = {
  addBranch(): () => void;
};

function createBodyReleaseTracker(release: () => void): BodyReleaseTracker {
  let activeBranches = 0;
  let settledBranches = 0;

  return {
    addBranch() {
      activeBranches++;
      let settled = false;

      return () => {
        if (settled) return;
        settled = true;
        settledBranches++;

        if (settledBranches >= activeBranches) {
          release();
        }
      };
    },
  };
}

function wrapBody(body: ReadableStream<Uint8Array>, releaseBranch: () => void): ReadableStream<Uint8Array> {
  const reader = body.getReader();

  return new ReadableStream<Uint8Array>({
    async pull(controller) {
      try {
        const { done, value } = await reader.read();
        if (done) {
          releaseBranch();
          controller.close();
          return;
        }
        controller.enqueue(value);
      } catch (err) {
        releaseBranch();
        controller.error(err);
      }
    },
    async cancel(reason) {
      try {
        await reader.cancel(reason);
      } finally {
        releaseBranch();
      }
    },
  });
}

function wrapResponseForBodyRelease(response: Response, tracker: BodyReleaseTracker): Response {
  const releaseBranch = tracker.addBranch();

  if (response.body === null) {
    releaseBranch();
    return response;
  }

  let wrappedBody: ReadableStream<Uint8Array> | undefined;
  const consumeMethods = new Set<PropertyKey>([
    'arrayBuffer',
    'blob',
    'bytes',
    'formData',
    'json',
    'text',
  ]);

  return new Proxy(response, {
    get(target, prop, receiver) {
      if (prop === 'body') {
        wrappedBody ??= wrapBody(target.body!, releaseBranch);
        return wrappedBody;
      }

      if (prop === 'clone') {
        return () => wrapResponseForBodyRelease(target.clone(), tracker);
      }

      if (consumeMethods.has(prop)) {
        const method = Reflect.get(target, prop, target);
        if (typeof method !== 'function') return method;
        return async (...args: unknown[]) => {
          try {
            return await method.apply(target, args);
          } finally {
            releaseBranch();
          }
        };
      }

      const value = Reflect.get(target, prop, receiver);
      return typeof value === 'function' ? value.bind(target) : value;
    },
  });
}

export function createFetchBulkhead(options: FetchBulkheadOptions): FetchBulkhead {
  if (options.queueWaitTimeoutMs !== undefined) {
    if (!Number.isFinite(options.queueWaitTimeoutMs) || options.queueWaitTimeoutMs < 0) {
      throw new Error('queueWaitTimeoutMs must be a finite number >= 0');
    }
  }

  if (options.releaseOn !== undefined) {
    assertReleaseOn(options.releaseOn);
  }

  const fetchImpl = options.fetch ?? globalThis.fetch;
  if (typeof fetchImpl !== 'function') {
    throw new Error('No fetch implementation available. Pass options.fetch or use Node.js 20+.');
  }

  let hookErrors = 0;
  const bulkhead = createBulkhead({
    name: options.name,
    maxConcurrent: options.maxConcurrent,
    maxQueue: options.maxQueue,
  });

  const callHook = <T>(hook: ((event: T) => void | Promise<void>) | undefined, event: T) => {
    if (!hook) return;
    try {
      const result = hook(event);
      if (isPromiseLike(result)) {
        result.catch(() => {
          hookErrors++;
        });
      }
    } catch {
      hookErrors++;
    }
  };

  const eventBase = (
    input: RequestInfo | URL,
    init: RequestInit | undefined,
    requestOptions: FetchBulkheadRequestOptions | undefined,
  ): FetchBulkheadEvent => {
    const s = bulkhead.stats();
    const optionLabel = requestOptions?.label;
    const resolvedLabel =
      optionLabel ?? safeLabel(options.label, input, init);
    const optionMetadata = requestOptions?.metadata;
    const resolvedMetadata =
      optionMetadata ?? safeMetadata(options.metadata, input, init);

    return {
      ...(options.name !== undefined ? { name: options.name } : {}),
      ...(resolvedLabel !== undefined ? { label: resolvedLabel } : {}),
      ...(resolvedMetadata !== undefined ? { metadata: resolvedMetadata } : {}),
      inFlight: s.inFlight,
      pending: s.pending,
      maxConcurrent: s.maxConcurrent,
      maxQueue: s.maxQueue,
      closed: s.closed,
    };
  };

  const wrappedFetch: BulkheadFetch = async (input, init, requestOptions) => {
    if (requestOptions?.releaseOn !== undefined) {
      assertReleaseOn(requestOptions.releaseOn);
    }

    const signalState = getSignal(init, requestOptions);
    const admissionSignal = signalState.signal;
    const timeoutMs = requestOptions?.queueWaitTimeoutMs ?? options.queueWaitTimeoutMs;
    const releaseOn = requestOptions?.releaseOn ?? options.releaseOn ?? 'body';

    const acquired = await bulkhead.acquire({
      ...(admissionSignal !== undefined ? { signal: admissionSignal } : {}),
      ...(timeoutMs !== undefined ? { timeoutMs } : {}),
    });

    if (!acquired.ok) {
      signalState.cleanup();
      callHook(options.onReject, {
        ...eventBase(input, init, requestOptions),
        reason: acquired.reason,
      });
      throw new FetchBulkheadRejectedError(acquired.reason);
    }

    callHook(options.onAdmit, eventBase(input, init, requestOptions));

    let released = false;
    let removeAbortRelease = () => {};
    const release = () => {
      if (released) return;
      released = true;
      removeAbortRelease();
      signalState.cleanup();
      acquired.token.release();
      callHook(options.onRelease, {
        ...eventBase(input, init, requestOptions),
        releaseOn,
      });
    };

    if (releaseOn === 'body' && admissionSignal !== undefined) {
      if (admissionSignal.aborted) {
        release();
      } else {
        admissionSignal.addEventListener('abort', release, { once: true });
        removeAbortRelease = () => admissionSignal.removeEventListener('abort', release);
      }
    }

    try {
      const response = await fetchImpl(input, withSignal(init, admissionSignal));

      if (releaseOn === 'headers') {
        release();
        return response;
      }

      return wrapResponseForBodyRelease(response, createBodyReleaseTracker(release));
    } catch (err) {
      release();
      throw err;
    }
  };

  const stats = (): FetchBulkheadStats => {
    const s = bulkhead.stats();
    return {
      ...(options.name !== undefined ? { name: options.name } : {}),
      ...s,
      hookErrors: (s.hookErrors ?? 0) + hookErrors,
    };
  };

  return {
    fetch: wrappedFetch,
    stats,
    close: () => bulkhead.close(),
    drain: () => bulkhead.drain(),
  };
}

export function createBulkheadFetch(options: FetchBulkheadOptions): BulkheadFetch {
  return createFetchBulkhead(options).fetch;
}
