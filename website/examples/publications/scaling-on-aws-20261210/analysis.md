## Comparing the scaling policies

Both targets processed the same synthetic load for 40 minutes. The baseline
scaled on CPU usage. The other target scaled on queue depth.

| Signal | Peak replicas | P99 latency |
| --- | ---: | ---: |
| HPA | 9 | 1.8 s |
| Queue depth | 7 | 1.2 s |

## Response during the run

Queue depth responded before CPU usage rose. This gave the queue-based
policy time to add capacity before the backlog grew.

<div class="analysis-figures">
  <figure class="analysis-figure">
    <a href="assets/replicas.png"><img src="assets/replicas.png" alt="Replica counts over 40 minutes. HPA peaks at nine and queue depth peaks at seven." width="800" height="440"></a>
    <figcaption>Replica counts for the two synthetic targets.</figcaption>
  </figure>
  <figure class="analysis-figure">
    <a href="assets/latency.png"><img src="assets/latency.png" alt="P99 latency over 40 minutes. HPA peaks at 1.8 seconds and queue depth peaks at 1.2 seconds." width="800" height="440"></a>
    <figcaption>P99 latency while both targets receive the same load.</figcaption>
  </figure>
</div>

### Comparing the exported series

The source data distinguishes the two series by target. For example, an
export with the target name in the first CSV column can be filtered with:

```bash
awk -F, '$1 == "Queue"' latency.csv
```
