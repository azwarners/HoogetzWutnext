# HoogetzWutnext

## Architecture snapshot — 2026-12-06

Independent priority-aware inference request scheduler and router for OpenAI-compatible endpoints. Profiles constrain eligible models; priority decides which waiting request receives capacity next, without interrupting active inference. It is not Redless's task queue.

**Current state:** Design only; MVP tracked in #1.

**Direction:** Implement authenticated multi-endpoint routing, bounded FIFO-within-priority scheduling and fake-backend tests (#1). Later evaluate streaming, cancellation, durable async retrieval, fairness and observability.

See [ROADMAP.md](ROADMAP.md) and [GitHub Issues](https://github.com/azwarners/HoogetzWutnext/issues). The snapshot distinguishes current capabilities from plans; it is not a release or deployment verification.

Development takes place on `dev`; `main` is reserved for accepted releases.
