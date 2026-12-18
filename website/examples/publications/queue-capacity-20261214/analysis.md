In this synthetic run, the larger queue absorbed the spike at the cost of a higher memory peak. Each recovery interval starts when the spike ends.

## Recovery after a traffic spike

![Synthetic queue backlog during the recovery interval, with the larger queue clearing sooner.](assets/recovery-profile/ "The same synthetic series, arranged for the available width and color scheme.")

## Comparing recovery time and memory use

<div class="analysis-figures" markdown="1">

![The small queue recovers in 48 seconds and the large queue in 32 seconds.](assets/recovery-time/ "Recovery time, with a light and dark variant.")

![Peak heap rises from 512 to 768 MiB.](assets/peak-heap/ "Peak heap, using a single light SVG as a fallback.")

</div>
