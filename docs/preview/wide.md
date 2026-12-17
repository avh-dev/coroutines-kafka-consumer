---
search:
  exclude: true
title: Technical layout
layout: wide
hide:
  - navigation
  - toc
---

[Component gallery](index.md#page-widths) / Local preview

# Technical layout

This example uses the full content width for a comparison of CKC processing modes.

| Processing mode | Ordering scope | Offset tracking | When the queue is full | Delivery |
| --- | --- | --- | --- | --- |
| `AT_LEAST_ONCE_NO_ORDERING` | None | Contiguous frontier | Backpressure | At least once |
| `AT_LEAST_ONCE_KEY_ORDERING` | Key | Contiguous frontier | Backpressure | At least once |
| `AT_LEAST_ONCE_PARTITION_ORDERING` | Partition | Contiguous frontier | Backpressure | At least once |
| `FRESHNESS_FIRST_DROP_OLDEST` | None guaranteed | Latest accepted position | Drop the oldest buffered record | Lossy |
| `FRESHNESS_FIRST_REPLACE_PENDING_BY_KEY` | Pending record per key | Latest accepted position | Replace a pending record or drop a new key | Lossy |
