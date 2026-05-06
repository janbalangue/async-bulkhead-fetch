# Changelog

All notable changes to this project will be documented in this file.

The format loosely follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/)
and adheres to [Semantic Versioning](https://semver.org/).

---

## [0.1.0] - 2026-05-06

### Added

* Initial release of **async-bulkhead-fetch**.
* Fail-fast admission control for outbound `fetch` calls.
* Optional bounded queueing with admission wait timeout.
* Typed `FetchBulkheadRejectedError` with base bulkhead rejection reasons.
* Default body-scoped capacity release, holding capacity until response body consumption, cancellation, or error.
* Optional `releaseOn: 'headers'` mode for callers that want capacity released as soon as response headers arrive.
* Caller `AbortSignal` support for queued admission and downstream fetch cancellation.
* Low-cardinality labels and metadata for observability hooks.
* `stats()`, `close()`, and `drain()` passthroughs for operational visibility and graceful shutdown.

### Notes

* This package does not implement retries, rate limiting, request timeouts, caching, or distributed coordination.
* Bulkheads are local to the Node.js process that creates them.
