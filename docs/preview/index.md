---
search:
  exclude: true
title: Component gallery
template: gallery.html
groups:
  color-palette: Foundations
  buttons-and-badges: Components
  page-widths: Layout
icons:
  color-palette: palette
  typography: type
  buttons-and-badges: square-mouse-pointer
  code-blocks: code-xml
  tables: table-2
  callouts: circle-alert
  cards: panels-top-left
  figures: image
  page-widths: columns-2
---

## Color palette

<div class="swatches">
  <div class="ink">Ink</div>
  <div class="iris">Iris</div>
  <div class="mint">Mint</div>
  <div class="amber">Amber</div>
  <div class="coral">Coral</div>
</div>

## Typography

<div class="specimen">
  <div><small>Heading 1</small><h1>Processing modes</h1></div>
  <div><small>Heading 2</small><h2>Ordering by key</h2></div>
  <div><small>Heading 3</small><h3>Concurrent processing</h3></div>
  <div><small>Body</small><p>CKC processes records with different keys concurrently. Records with the <strong>same key</strong> run in order during normal processing.</p></div>
  <div><small>Inline code</small><p>Call <code>consumer.start()</code> to begin polling.</p></div>
  <div><small>Link</small><a href="#code-blocks">See the Kotlin example</a></div>
</div>

## Buttons and badges

<div class="ckc-row" markdown="1">

[View wide layout](wide.md){ .md-button .md-button--primary }
[Compare modes](#tables){ .md-button }

</div>

<div class="ckc-row">
  <span class="ckc-badge">Bare metal</span>
  <span class="ckc-badge" data-tone="accent">Autoscaling</span>
  <span class="ckc-badge" data-tone="success">Passed</span>
  <span class="ckc-badge" data-tone="warning">In progress</span>
  <span class="ckc-badge" data-tone="danger">Failed</span>
</div>

## Code blocks

```kotlin title="Consumer.kt"
import avh.ckc.core.coroutinesKafkaConsumer

val consumer = coroutinesKafkaConsumer<String, String>(kafkaProperties) {
    topics("orders")
    handle { record -> processOrder(record.value()) }
}
```

## Tables

| Processing mode | Ordering | Delivery |
| --- | --- | --- |
| No ordering | None | At least once |
| Key ordering | Per key | At least once |
| Partition ordering | Per partition | At least once |
| Drop oldest | None guaranteed | Freshness first |

## Callouts

!!! note "Offset tracking"

    In tracked modes, a record can finish early. Its offset only advances the commit frontier when all prior records have completed.

!!! warning "Replay after a failure"

    A record processed before the last commit can be delivered again if the commit did not include its completion. Design handlers to tolerate duplicates.

## Cards

<div class="ckc-cards" markdown="1">
  <div class="ckc-card" markdown="1">

  :lucide-code-xml:{ .ckc-icon }

  **Core consumer**

  Configure a consumer and supply a handler for incoming records.

  [View the example](#code-blocks)

  </div>
  <div class="ckc-card" markdown="1">

  :lucide-layers:{ .ckc-icon }

  **Processing modes**

  Choose the delivery and ordering guarantees your workload needs.

  [Compare modes](#tables)

  </div>
</div>

## Figures

<figure>
  <a href="offsets.svg"><img src="offsets.svg" width="728" height="168" alt="Offsets 8 and 9 are pending. Offsets 10 and 11 have finished. The safe commit position is 8."></a>
  <figcaption>Completed records beyond a gap must wait for earlier offsets.</figcaption>
</figure>

## Page widths

Regular articles keep prose within a readable column. Technical pages give comparative tables and diagrams more space.

[Inspect the wide layout](wide.md){ .md-button }
