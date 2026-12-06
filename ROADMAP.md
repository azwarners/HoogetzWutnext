# HoogetzWutnext — Living roadmap

**Reviewed:** 2026-12-06. Directional snapshot, not a delivery promise or authorization to execute. GitHub issues track actionable work; newer approved decisions supersede older proposals. Verify branch and implementation evidence before claiming completion.

## Responsibility

Independent priority-aware inference request scheduler and router for OpenAI-compatible endpoints. Profiles constrain eligible models; priority decides which waiting request receives capacity next, without interrupting active inference. It is not Redless's task queue.

## Current state

Design only; MVP tracked in #1.

## Next direction

Implement authenticated multi-endpoint routing, bounded FIFO-within-priority scheduling and fake-backend tests (#1). Later evaluate streaming, cancellation, durable async retrieval, fairness and observability.

## Open issue references

- [#1 — Define HoogetzWutnext and build the first priority-aware multi-endpoint inference scheduler](https://github.com/azwarners/HoogetzWutnext/issues/1)

## Maintenance

Update this overview when ownership, implementation status or direction changes. Keep the README concise, preserve detailed design documents, and mark superseded plans rather than silently treating them as current.
