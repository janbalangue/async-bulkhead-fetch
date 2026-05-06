import { type RejectReason, type Stats } from 'async-bulkhead-ts';
export type FetchLike = (input: RequestInfo | URL, init?: RequestInit) => Promise<Response>;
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
    metadata?: (input: RequestInfo | URL, init?: RequestInit) => Record<string, unknown> | undefined;
    onAdmit?: (event: FetchBulkheadEvent) => void | Promise<void>;
    onReject?: (event: FetchBulkheadRejectEvent) => void | Promise<void>;
    onRelease?: (event: FetchBulkheadReleaseEvent) => void | Promise<void>;
};
export type FetchBulkheadStats = Stats & {
    name?: string;
    hookErrors: number;
};
export type BulkheadFetch = (input: RequestInfo | URL, init?: RequestInit, options?: FetchBulkheadRequestOptions) => Promise<Response>;
export type FetchBulkhead = {
    fetch: BulkheadFetch;
    stats(): FetchBulkheadStats;
    close(): void;
    drain(): Promise<void>;
};
export declare class FetchBulkheadRejectedError extends Error {
    readonly reason: RejectReason;
    readonly code: "FETCH_BULKHEAD_REJECTED";
    constructor(reason: RejectReason);
}
export declare function createFetchBulkhead(options: FetchBulkheadOptions): FetchBulkhead;
export declare function createBulkheadFetch(options: FetchBulkheadOptions): BulkheadFetch;
//# sourceMappingURL=index.d.ts.map