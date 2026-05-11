# Changelog

All notable changes to this project will be documented in this file.

The format loosely follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/)
and adheres to [Semantic Versioning](https://semver.org/).

---

## [0.2.0] - 2026-05-11

### Added

* Runtime validation for `releaseOn` values on both bulkhead defaults and per-call overrides.
* Tests for queue overflow, per-call overrides, hook failures, null-body responses, body stream errors, response clones, abort-after-headers release, lifecycle method destructuring, and fallback signal cleanup.
* A CommonJS build helper used by `npm run build` so `npm run verify` produces both ESM and CJS package entry points.

### Changed

* Body-scoped release now tracks `Response.clone()` branches and releases capacity only after every created body branch has been consumed, cancelled, or errored.
* Caller aborts after response headers now release body-scoped capacity even if the caller never consumes the body.
* Returned `close()` and `drain()` methods are now bound wrappers, making destructured lifecycle methods safe to call.
* Documentation now explicitly warns that unread bodies hold capacity and includes a request-timeout composition example.

### Fixed

* Removed fallback combined-signal abort listeners after admission completes or capacity is released.
* Preserved abort reasons when combining signals without native `AbortSignal.any()` support.

---

## [0.1.0] - 2026-05-06

`### Added`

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
