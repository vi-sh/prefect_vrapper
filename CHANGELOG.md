# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.1.0] - 2025-11-29

### Added

**Core Decorators:**
- `@notify` - Webhook notifications for function/flow failures, timeouts, and success
- `@retry` - Automatic retries with configurable backoff strategies (fixed, exponential, linear)
- `@timeout` - Execution time limits with graceful cancellation and cleanup callbacks
- `@cache` - Flow-scoped result caching with TTL support and performance stats

**Notification Features:**
- Context-aware notifications (different labels for Prefect flows vs regular functions)
- Microsoft Teams Adaptive Card support
- Automatic failure detection with exception details
- Long-running alerts based on configurable timeout threshold
- Optional success notifications
- Custom metadata support via decorator kwargs
- Performance stats collection from other decorators (`include_stats=['retry', 'cache']`)
- Prefect UI deep linking (when in Prefect context)

**Retry Features:**
- Three backoff strategies: fixed, exponential, and linear
- Selective exception handling (retry_on, exclude)
- Detailed retry history tracking
- Async function support
- Integration with @notify for stats reporting

**Timeout Features:**
- Cross-platform support (Windows threading, Unix signals)
- Cleanup callbacks for resource management
- Async function support
- Configurable via environment variables or TimeoutConfig

**Cache Features:**
- Flow-scoped (thread-local) caching to avoid cross-flow contamination
- TTL (time-to-live) expiration support
- Custom cache key generation
- Automatic performance statistics tracking
- Cache hit rate monitoring
- Async function support
- Integration with @notify for performance metrics

**Configuration:**
- Environment variable support for all decorators
- Programmatic configuration via Config classes
- Global default configuration setters
- Per-decorator configuration override

**Compatibility:**
- Works with any Python function (not limited to Prefect flows)
- Prefect 2.x integration (when Prefect is installed)
- Graceful handling of missing Prefect context
- Async/await support across all decorators
- Class method support
- Python 3.8+ compatibility

**Documentation:**
- Comprehensive README with usage examples
- 20+ example files demonstrating all features
- Detailed API documentation in docstrings
- Quick start guide
- Production ETL pipeline example

**Testing:**
- 80 comprehensive unit tests
- 23 integration tests (standalone features)
- 100% test pass rate
- Async function testing
- Combined decorator testing
- Stats integration testing

**Package Quality:**
- MIT License
- Type hints throughout
- Logging integration
- Minimal dependencies (only requests and Prefect)
- Clean project structure with src/ layout

### Features
- Universal decorator compatibility - works with Prefect flows, regular functions, class methods, API handlers, etc.
- Decorator composition - stack multiple decorators for powerful workflow patterns
- Production-ready error handling and edge case coverage
- Extensible architecture for custom metadata and stats
- Zero-configuration quick start with sensible defaults
