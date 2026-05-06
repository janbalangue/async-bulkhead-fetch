const { createBulkhead } = require('async-bulkhead-ts');
class FetchBulkheadRejectedError extends Error {
    reason;
    code = 'FETCH_BULKHEAD_REJECTED';
    constructor(reason) {
        super(`Fetch bulkhead rejected: ${reason}`);
        this.reason = reason;
        this.name = 'FetchBulkheadRejectedError';
    }
}
function isPromiseLike(value) {
    return (typeof value === 'object' &&
        value !== null &&
        'then' in value &&
        typeof value.then === 'function');
}
function getSignal(init, options) {
    const initSignal = init?.signal ?? undefined;
    const optionSignal = options?.signal;
    if (!initSignal)
        return optionSignal;
    if (!optionSignal || optionSignal === initSignal)
        return initSignal;
    if (typeof AbortSignal !== 'undefined' && typeof AbortSignal.any === 'function') {
        return AbortSignal.any([initSignal, optionSignal]);
    }
    const controller = new AbortController();
    const abort = () => controller.abort();
    if (initSignal.aborted || optionSignal.aborted) {
        controller.abort();
        return controller.signal;
    }
    initSignal.addEventListener('abort', abort, { once: true });
    optionSignal.addEventListener('abort', abort, { once: true });
    return controller.signal;
}
function withSignal(init, signal) {
    if (!signal)
        return init;
    if (init?.signal === signal)
        return init;
    return { ...(init ?? {}), signal };
}
function safeLabel(label, input, init) {
    if (typeof label === 'string')
        return label;
    if (typeof label !== 'function')
        return undefined;
    try {
        return label(input, init);
    }
    catch {
        return undefined;
    }
}
function safeMetadata(metadata, input, init) {
    if (!metadata)
        return undefined;
    try {
        return metadata(input, init);
    }
    catch {
        return undefined;
    }
}
function wrapBody(body, release) {
    const reader = body.getReader();
    return new ReadableStream({
        async pull(controller) {
            try {
                const { done, value } = await reader.read();
                if (done) {
                    release();
                    controller.close();
                    return;
                }
                controller.enqueue(value);
            }
            catch (err) {
                release();
                controller.error(err);
            }
        },
        async cancel(reason) {
            try {
                await reader.cancel(reason);
            }
            finally {
                release();
            }
        },
    });
}
function wrapResponseForBodyRelease(response, release) {
    if (response.body === null) {
        release();
        return response;
    }
    let wrappedBody;
    const consumeMethods = new Set([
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
                wrappedBody ??= wrapBody(target.body, release);
                return wrappedBody;
            }
            if (prop === 'clone') {
                return () => wrapResponseForBodyRelease(target.clone(), release);
            }
            if (consumeMethods.has(prop)) {
                const method = Reflect.get(target, prop, target);
                if (typeof method !== 'function')
                    return method;
                return async (...args) => {
                    try {
                        return await method.apply(target, args);
                    }
                    finally {
                        release();
                    }
                };
            }
            const value = Reflect.get(target, prop, target);
            return typeof value === 'function' ? value.bind(target) : value;
        },
    });
}
function createFetchBulkhead(options) {
    if (options.queueWaitTimeoutMs !== undefined) {
        if (!Number.isFinite(options.queueWaitTimeoutMs) || options.queueWaitTimeoutMs < 0) {
            throw new Error('queueWaitTimeoutMs must be a finite number >= 0');
        }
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
    const callHook = (hook, event) => {
        if (!hook)
            return;
        try {
            const result = hook(event);
            if (isPromiseLike(result)) {
                result.catch(() => {
                    hookErrors++;
                });
            }
        }
        catch {
            hookErrors++;
        }
    };
    const eventBase = (input, init, requestOptions) => {
        const s = bulkhead.stats();
        const optionLabel = requestOptions?.label;
        const resolvedLabel = optionLabel ?? safeLabel(options.label, input, init);
        const optionMetadata = requestOptions?.metadata;
        const resolvedMetadata = optionMetadata ?? safeMetadata(options.metadata, input, init);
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
    const wrappedFetch = async (input, init, requestOptions) => {
        const admissionSignal = getSignal(init, requestOptions);
        const timeoutMs = requestOptions?.queueWaitTimeoutMs ?? options.queueWaitTimeoutMs;
        const releaseOn = requestOptions?.releaseOn ?? options.releaseOn ?? 'body';
        const acquired = await bulkhead.acquire({
            ...(admissionSignal !== undefined ? { signal: admissionSignal } : {}),
            ...(timeoutMs !== undefined ? { timeoutMs } : {}),
        });
        if (!acquired.ok) {
            callHook(options.onReject, {
                ...eventBase(input, init, requestOptions),
                reason: acquired.reason,
            });
            throw new FetchBulkheadRejectedError(acquired.reason);
        }
        callHook(options.onAdmit, eventBase(input, init, requestOptions));
        let released = false;
        const release = () => {
            if (released)
                return;
            released = true;
            acquired.token.release();
            callHook(options.onRelease, {
                ...eventBase(input, init, requestOptions),
                releaseOn,
            });
        };
        try {
            const response = await fetchImpl(input, withSignal(init, admissionSignal));
            if (releaseOn === 'headers') {
                release();
                return response;
            }
            return wrapResponseForBodyRelease(response, release);
        }
        catch (err) {
            release();
            throw err;
        }
    };
    const stats = () => {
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
        close: bulkhead.close,
        drain: bulkhead.drain,
    };
}
function createBulkheadFetch(options) {
    return createFetchBulkhead(options).fetch;
}
//# sourceMappingURL=index.js.map
module.exports = { createFetchBulkhead, createBulkheadFetch, FetchBulkheadRejectedError };
