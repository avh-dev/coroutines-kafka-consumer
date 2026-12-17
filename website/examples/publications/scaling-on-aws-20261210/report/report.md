<style>table.comparison{border-collapse:collapse;width:100%}table.comparison .champion{color:#15803d;font-weight:600}</style>

<header class="report-header">
<p class="report-label">CKC Lab · Synthetic experiment report</p>
<h1>Scaling consumers under sustained load on AWS</h1>
<p class="report-badges"><span class="report-badge env-aws">AWS</span> <span class="report-badge execution-complete">COMPLETED</span></p>
<dl class="report-metadata">
<div><dt>Run ID</dt><dd>s-20261210-123000-27ba92</dd></div>
<div><dt>Load duration</dt><dd>40 min × 2 targets</dd></div>
<div><dt>Base load</dt><dd>50,000 messages/s</dd></div>
</dl>
</header>

## Experiment conditions

### Application target configurations

<table class="comparison">
<thead><tr><th></th><th>Baseline<br><span class="target-name">HPA</span></th><th><span class="target-name">Queue</span></th></tr></thead>
<tbody>
<tr class="section"><th colspan="3">Target configuration</th></tr>
<tr class="configuration-difference"><th scope="row">Scaling signal</th><td>CPU usage</td><td>Queue depth</td></tr>
<tr><th scope="row">Base load</th><td colspan="2">50,000 messages/s</td></tr>
</tbody></table>

## Results

### Full run

<table class="comparison">
<thead><tr><th>Metric</th><th>HPA</th><th>Queue</th></tr></thead>
<tbody>
<tr><th scope="row">Peak replicas</th><td>9<span class="metric-source source-p" title="Prometheus">P</span></td><td class="champion">7<span class="metric-source source-p" title="Prometheus">P</span></td></tr>
<tr><th scope="row">P99 latency</th><td>1.8 s<span class="metric-source source-a" title="Audit">A</span></td><td class="champion">1.2 s<span class="metric-source source-a" title="Audit">A</span></td></tr>
<tr><th scope="row">CPU time</th><td>Baseline</td><td>−14%<span class="metric-source source-p" title="Prometheus">P</span></td></tr>
</tbody></table>

<div class="metric-source-legend">
<div><span class="metric-source source-a">A</span> Audit</div>
<div><span class="metric-source source-p">P</span> Prometheus</div>
</div>

## Artifacts

[Report model](report-model.yaml)
