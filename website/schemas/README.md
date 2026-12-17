# Experiment publication contract, version 1

One directory describes one execution of one experiment definition. It can
contain several targets. The website must be able to build the publication
from Git alone, without the lab, the original report model or any downloads.

```text
docs/experiments/<publication-id>/
  experiment.yaml       required editorial metadata
  artifacts.json        required run facts and download metadata
  analysis.md           required article body
  assets/               optional article images
  report/
    report.md           optional generated report
    assets/             optional report images
```

Use the lowercase path for website publications. The existing
`docs/Experiments/README.md` is the legacy GitHub registry. Keep it outside
discovery. The synthetic [internal lab](../examples/publications/consumer-scaling-20261215/)
and [AWS](../examples/publications/aws-warmup-20261206/) examples appear only in the
local preview at `/preview/experiments/`. Their measurements, hashes and download URLs are illustrative.

## Identity and repeat runs

| Identifier | Source and scope |
| --- | --- |
| `publication_id` | Author chooses a unique, permanent URL slug in `experiment.yaml`. The directory must have exactly this name. |
| `experiment_id` | Stable definition name from the selected report's `name`, also recorded as `experiments[].experiment` in the run summary. |
| `experiment_set_id` | Original ID of the whole run from `summary.json`. Preserve the exact string, including case. |
| `target_run_id` | Original `targets[].run_id` in the report model. Each target has a distinct ID and name within the publication. |

The registry identifies a run by `(environment, experiment_id, experiment_set_id)`.
Reject a second publication of that tuple. Group related runs by `experiment_id`.
A new run keeps the definition name, gets its own run and target IDs, and
uses a new directory and slug. For example, a rerun of
`example-consumer-scaling` could use `consumer-scaling-20261217` alongside
`consumer-scaling-20261215`. An editorial correction keeps the existing slug,
original publication date and run identity.

Definition, set and target run IDs start with an ASCII letter or digit and
may also contain dots, underscores and hyphens. Preserve target display names
separately, including their original capitalization and spaces.
Local IDs such as `20261215T120000Z` and AWS IDs such as
`s-20261206-073320-a1b2c3` are opaque. Read dates from timestamps. A legacy
archive name or a timestamped publication name is insufficient to identify
the definition or recover the full run ID.

## Author input

[experiment.schema.json](experiment.schema.json) applies to `experiment.yaml`.
Every field in the table is required. Use single-line plain text without
surrounding whitespace in a JSON-compatible YAML mapping with unique keys.
Quote dates, numeric-looking strings and
values such as `"on"` that a YAML parser could convert to another type.

| Field | Meaning |
| --- | --- |
| `schema_version` | Integer `1` in both metadata files. |
| `publication_id` | Lowercase ASCII letters and digits, with single hyphens between words. |
| `title`, `summary` | Article title and short description for the catalog. |
| `category` | One display label for grouping, such as `Autoscaling`. |
| `tags` | Array of distinct free-form labels. Use `[]` for no tags. |
| `publication_date` | First publication date in UTC, quoted as `"YYYY-MM-DD"`. Must be on or after `run_date`. |
| `key_findings` | One or more ordered `{label, value}` pairs. Include units and comparison direction in the display value, e.g. `"6 → 4"`. |

Write the analysis in English in `analysis.md`. Start with the article body.
The website supplies the title, findings, technical details and links.
Reference article images relative to the article under `assets/`. Preserve
the generated report and its own relative `assets/` links unchanged.

## Recorded run facts

[artifacts.schema.json](artifacts.schema.json) applies to `artifacts.json`.
Local preparation extracts the following required fields from the selected
run and finalized files. Use the same schema for both environments.

| Field | Source or rule |
| --- | --- |
| `schema_version` | Publication contract version `1`, independent of the report model version. |
| `experiment_id`, `experiment_set_id` | Definition and run IDs described above. |
| `run_date` | UTC calendar date of the report's `started_at`, in `YYYY-MM-DD` form. |
| `environment` | Execution backend, either `internal-lab` or `aws`. An AWS cluster or session name is not an environment label. |
| `source_revision` | Full lowercase Git SHA from `provenance.revision.sha` of the tested code. Use `null` if no revision was recorded. |
| `workload` | `base_tps` and the ordered `phases` from the resolved test definition. See below. |
| `targets` | Nonempty array in report order. Each entry contains `name` and `target_run_id`. An optional `workload` replaces the common profile for that target in full. |
| `artifacts` | Both `evidence` and `audit` keys must be present. Each is a complete download object or `null`. |

Copy `test_definition.base_tps` and project each entry of
`test_definition.load_phases` to `duration_seconds`, `start_percent` and
`end_percent`. The percentages describe a linear ramp relative to the base
rate. Equal endpoints denote a hold. Phases are consecutive, so the end
percentage of one must equal the start of the next.

For each target, the report stores `targets[].test_definition.load_profile`
as a string. During local preparation, pass it to the shared
[`parse_load_profile()`](../../demo/infra/shared/experiment_report/analyze.py#L75)
and keep the same three fields from each returned phase. Pair these phases
with the target's `test_definition.base_tps`. If either the rate or the phases
differ from the common workload, write the complete `targets[].workload`
override. Otherwise omit it. Cross-check the sum of phase durations against
the target's `test_definition.load_duration_seconds` when available.
The website reads the prepared phases directly and needs no lab code.

Each download object contains a stable public HTTPS `url` ending in the
original `.tar.gz` basename, positive integer `size_bytes` and lowercase
64-digit hexadecimal `sha256` of the exact downloadable bytes. Use direct
URLs with a public DNS name and no credentials, queries or fragments.
Use `null` for an unavailable
archive, including one that was generated but never uploaded. The website
omits its download and checksum links. Never substitute zeroes or guess a hash.

## Website responsibilities

- Validate both files against JSON Schema Draft 2020-12 with format checks
  enabled. Reject duplicate mapping keys, unsupported versions and unknown
  fields. Verify directory identity, uniqueness, date order and phase continuity
  across the assembled data. These checks span more than one schema field.
- Require a nonempty article. A missing `report/` means no report link.
  If present, it must contain a nonempty `report.md`. Check referenced local
  files within their respective asset directories. Omit unused asset directories.
- Derive the article URL `/experiments/<publication-id>/`, optional report URL
  `/experiments/<publication-id>/report/`, related runs, target count and
  environment label (`Bare Metal` or `AWS`). Derive each archive basename
  from its URL, display size from bytes and checksum files from recorded hashes.
- Sum phase durations for each effective target workload. The local example
  gives `(1500 + 600) / 60 = 35` minutes per target, displayed as
  `35 min × 2 targets`. Show durations per target if they differ. Deployment,
  cleanup, collection and measurement windows do not define load duration.

## Check the examples

From the repository root, after [website setup](../README.md#local-development), run

```bash
website/.venv/bin/python -m unittest discover -s website/tests -v
```

The tests cover both schemas, [registry generation](../README.md#experiment-publications)
and a production build with a synthetic publication in an isolated checkout.
