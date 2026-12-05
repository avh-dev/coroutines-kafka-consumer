# AWS Infrastructure

![CKC AWS architecture](./architecture.svg)

`demo/infra/aws` is now split by responsibility instead of by historical module name.

## Layout

- `terraform/`
  Long-lived Terraform stacks managed from the local machine.
  This currently holds `runner/` and `ecr/`.

- `assets/`
  AWS-only files uploaded to the runner by `update-aws-lab`.
  This currently includes runner-side Terraform for disposable labs.

- `runner-assets/`
  Remote entrypoints that execute on the runner host.

- `../shared/`
  Test orchestration code, audit tooling, and Grafana assets reused by lab flows.

- `../experiments/`
  Self-contained experiment entrypoints shared by every environment they define.

- `scripts/`
  Git Bash-compatible local operator commands for creating, updating, and connecting to the runner.

## Model

- `scripts/run-experiment.sh`
  Runs one checkout-local AWS session from creation through verified teardown.

- `terraform/session-artifacts`
  Creates the encrypted, public-access-blocked S3 bucket deleted last in the session.

- `terraform/runner`
  Creates an ephemeral EC2 runner for one session. The runner stores temporary
  VictoriaMetrics, Grafana, audit, and report data while the lab exists.

- `terraform/ecr`
  Creates the only experiment workflow resources intentionally retained between
  sessions: ECR repositories for the three workload images.

- `assets/terraform`
  Defines the disposable AWS test lab. Terraform executes from the initiating
  checkout and keeps its state under `.demo-infra/experiments/aws/<session-id>`.

- `runner-assets`
  Contains remote scripts that execute on the runner and orchestrate AWS lab lifecycle.

- `../shared/experiment_orchestration`
  Resolves inline workloads and target overrides and calculates the same profile, topic,
  concurrency, replica, and resource plan used by internal-lab.

- `../shared/audit`
  Shared audit analysis code. AWS audit chunks can be downloaded from S3 and analyzed from any machine with Python and AWS CLI access.

## Checkout-local smoke

Run the workflow from any prepared checkout. The initiating host can be a
developer laptop, optilab, or a CI worker; no `/opt/ckc-lab` installation and no
pre-existing EC2 runner are required.

Prerequisites:

- Bash and Python 3;
- AWS CLI credentials for the target account;
- Terraform 1.8 or newer;
- Docker with Buildx when building the current checkout;
- the normal Gradle/JDK prerequisites for the demo distributions.

The preferred command builds linux/amd64 images, ensures the persistent ECR
repositories exist, resolves and materializes the shared experiment, runs its
targets sequentially in one immutable lab, downloads and verifies every target
result, and tears the session down:

```bash
demo/infra/run-experiment.sh demo/infra/experiments/aws-smoke.yaml --environment aws
```

The materialized resolved workload, implementation catalog, Terraform variables,
and deployment plan are generated internal hand-offs and retained as evidence.
Each target receives a separate run ID, audit analysis, and verified artifact
directory under `result/runs/`.

### Dedicated CKC warm-up Kafka

For an AWS experiment using MSK with TLS, add this configuration alongside
`lab` under `environments.aws`:

```yaml
warmup_kafka:
  enabled: true
  placement: warmup
```

This provisions one on-demand `t4g.small` with an Amazon Linux 2023 ARM64 AMI,
standard CPU credits, and a 20 GiB gp3 root volume. The broker defaults to a
512 MiB heap, 300m CPU and 768 MiB requests, and 1 CPU and 1 GiB limits. MSK
hosts the workload topics over TLS. The EKS broker hosts the four warm-up topics.
The runner waits for topic creation and broker prewarm before deploying CKC.
Set `enabled: false` to route warm-up traffic through the primary MSK for
targets with traffic warm-up enabled.

The normal build publishes `warmup-kafka:latest` to ECR as `linux/arm64` and
builds the other images as `linux/amd64`. With `--skip-build-images`, the
controller uses the digest of the previously published ARM image. The operator
needs permission to create the warm-up ECR repository on its first use.

For a live infrastructure check, use a copy of the EKS autoscaling smoke.
From the repository root, with the AWS credentials and build tools above:

```bash
mkdir -p .tmp
warmup_smoke_dir="$(mktemp -d .tmp/aws-arm-warmup-smoke.XXXXXX)"
python3 - "${warmup_smoke_dir}/aws-arm-warmup-smoke.yaml" <<'PY'
import sys
from pathlib import Path

import yaml

source = Path("demo/infra/experiments/aws-eks-1-35-autoscaling-smoke.yaml")
experiment = yaml.safe_load(source.read_text())
experiment["name"] = "aws-arm-warmup-smoke"
experiment["environments"]["aws"]["warmup_kafka"] = {"enabled": True, "placement": "warmup"}
Path(sys.argv[1]).write_text(yaml.safe_dump(experiment, sort_keys=False))
PY
demo/infra/run-experiment.sh "${warmup_smoke_dir}/aws-arm-warmup-smoke.yaml" --environment aws
```

The local session results live under `.demo-infra/experiments/aws/<session-id>/`.
Follow `commands.log` there while the session is running.
In the final evidence archive, the target deployment manifest records both Kafka
connections. `diagnostics/targets/<target>/warmup-kafka/` contains pod placement,
broker logs, and cAdvisor CPU and memory samples from preparation through the run.
The controller checks for both metric series from the first observed broker
container start through run end. Unverifiable first starts, missing samples,
and gaps longer than 60 seconds mark artifact collection incomplete. See
`metrics-coverage.json` in the same directory for the coverage status
independently of the workload status. An incomplete collection still archives
the available VictoriaMetrics snapshot and Grafana dashboard for restoration.
Check for `broker_prewarm_completed` in the broker log, a warm-up session in the
CKC application log, and normal processing in the audit. The report estimates
dedicated EC2 and EBS charges from launch or creation through the first observed
termination or deletion. The charge breakdown and session cleanup verification
are under `lab/`, including for failed runs. The estimate uses regional
on-demand EC2 and single-AZ gp3 rates and requires
`pricing:GetProducts` on the controller identity.

### Telegram lifecycle notifications

The checkout-local AWS controller uses the same high-signal lifecycle events as
the internal lab. By default it reads `~/.config/ckc-lab/telegram.env` when that
file defines `TELEGRAM_BOT_TOKEN` and `TELEGRAM_CHAT_ID`. The file remains on the
operator machine and is never copied to the runner, S3, or the disposable lab.

The start message includes the AWS region, Kafka shape, targets, and expected
workload duration. Report readiness, bundle readiness, and terminal completion
are sent only after their corresponding phase has finished; the terminal event
also reports verified AWS cleanup state. Use `--telegram-env PATH` to select a
different local secret file or `--notify-hook PATH` to provide another hook.

Every AWS session provisions a new Kafka runtime, so the controller runs the
same fixed three-minute, 10,000 records/s warm-up once after `create-lab` and
before the first target. It sends one warm-up-start notification and creates one
Grafana start annotation; there is deliberately no warm-up-end annotation
because the next target-start annotation supplies that boundary. After warm-up,
the runner starts a fresh VictoriaMetrics store, keeping warm-up samples out of
the downloaded evidence archive while retaining the Grafana annotation.

The managed-service capacity profile uses three non-burstable MSK brokers,
a two-node ElastiCache replication group, and three fixed EKS workers. Its
20-minute CKC definition deliberately runs the processing dispatcher on one
thread while retaining 100 coroutines per workload type and publishing 10,000
messages per second:

```bash
demo/infra/run-experiment.sh demo/infra/experiments/msk-elasticache-20min-10k.yaml \
  --environment aws \
  --skip-build-images
```

The CKC autoscaling qualification separates two fixed `m7i.xlarge` support
workers from a dedicated application group. HPA starts with one 850m-request pod
at 75% CPU and may scale to twelve, while Cluster Autoscaler independently grows
the tainted application group from one to eight `m7i.large` workers. Twelve
partitions per topic make every HPA replica useful at maximum scale and distribute
leaders evenly across the three brokers. Two application pods are expected to fit
on each worker; the qualification verifies that packing after Kubernetes and
DaemonSet reservations. Three `kafka.t3.small` MSK brokers receive 100 GiB each,
and the archived dashboard and report retain their minimum CPU-credit balance.
The audited load ramps from zero to 50,000 messages/s for 20 minutes, holds for
20 minutes, and cools down for 10 minutes:

```bash
demo/infra/run-experiment.sh demo/infra/experiments/aws-ckc-hpa-50k-ramp.yaml \
  --environment aws \
  --skip-build-images
```

Application, generator, stubs, and observability placement is enforced by node
labels, a `NoSchedule` application taint, required selectors, and the matching
application toleration. Archived metrics retain `node_role` and `node_group`
labels; generated reports show application pod/node scaling and separate
application and support node-hours for every measurement window.

While an AWS experiment is active, expose its runner Grafana only through the
optilab VPN interface. The helper selects the newest active checkout-local
session automatically, creates the SSM port forward, and stops it cleanly on
Ctrl+C:

```bash
AWS_PROFILE=ckc-lab-operator-process \
  demo/infra/aws/scripts/grafana-tunnel.py
```

Grafana is then available at `http://192.168.6.8:3002`. If that port is occupied
by a restored evidence bundle, the helper selects the next free port and prints
the resulting URL. Use `--session SESSION_ID` to select a specific live session
or `--bind-address` and `--port` to override the VPN endpoint.

Reuse existing `latest` images with `--skip-build-images`. Session state and
results stay below `.demo-infra/experiments/aws`; change the root with the global
`--work-dir` option before the `run` subcommand.

For long experiments, authenticate the IAM Identity Center profile immediately
before starting and pass its process wrapper to every command. The process
profile asks the AWS CLI to obtain fresh credentials through the SSO session on
each AWS operation; do not export a one-time access-key triplet into the shell:

```bash
aws sso login --profile ckc-lab-operator-sso --use-device-code
aws sts get-caller-identity --profile ckc-lab-operator-sso-process
AWS_PROFILE=ckc-lab-operator-sso-process \
  demo/infra/run-experiment.sh \
  demo/infra/experiments/aws-long-50k-tls-two-peaks.yaml \
  --environment aws \
  --skip-build-images \
  --max-session-hours 30
```

The IAM Identity Center interactive session must remain refreshable for the whole lifecycle,
including provisioning, the three targets, artifact export, and cleanup. A
temporary network outage can be tolerated while already-issued credentials are
valid; refreshing credentials after expiry still requires connectivity. User
background-session duration does not extend ordinary AWS CLI account access.
Use an interactive-session duration that covers the full lifecycle and verify
the process profile with `sts get-caller-identity` before a paid run.

SIGINT/SIGTERM and ordinary failures still enter the teardown path. If the
initiating machine loses power or the process is forcibly killed, inspect or
clean the recorded session from the same or a copied checkout-local work
directory:

```bash
./demo/infra/aws/scripts/run-experiment.sh status <session-id>
./demo/infra/aws/scripts/run-experiment.sh cleanup <session-id>
```

### Hourly CKC warm-up placement comparison

The candidate uses one CKC target with a 50-minute ramp and a 10-minute plateau
at 50,000 publications/s. The application uses native CPU HPA at 60%, 1–6 pods
and 850m CPU request per pod. It retains the 150-second warm-up with at most
300 in-flight delegations per donor. The dedicated Kafka broker uses the AWS
ARM configuration documented above. The control is the completed MSK warm-up
session `s-20261203-141332-9d5fce`.

From the repository root, authenticate the AWS process profile and run the
candidate with the normal image build. The first run publishes the ARM image.

```bash
AWS_PROFILE=ckc-lab-operator-sso-process demo/infra/run-experiment.sh \
  demo/infra/experiments/aws-ckc-hpa-50k-arm-warmup-60m.yaml --environment aws --build-images
```

Track provisioning and run phases in
`.demo-infra/experiments/aws/<candidate-session-id>/commands.log`. After the
session has exported evidence and verified cleanup, run the comparison from
the repository root. Set `CKC_CANDIDATE_SESSION` to the session ID printed by
the controller.

```bash
AWS_PROFILE=ckc-lab-operator-sso-process python3 demo/infra/aws/scripts/compare-warmup-placement.py \
  .demo-infra/experiments/aws/s-20261203-141332-9d5fce \
  ".demo-infra/experiments/aws/${CKC_CANDIDATE_SESSION:?set to the candidate session ID}" \
  --output .demo-infra/experiments/aws/warmup-placement-comparison --fetch-aws
```

The comparison reads the saved audit report and restores the metrics snapshot
locally. It reads uncached CloudWatch, CloudTrail and AWS Price List data with
the current AWS profile. Run it within the CloudWatch one-minute retention
window to capture the original broker sample times. The output directory
contains the Markdown report, machine-readable measurements and cached AWS
data. Omitting the candidate gives a control-only report. Omitting
`--fetch-aws` reuses cached values offline.

Check all three brokers for source timestamps and available samples, the six-pod
readiness time, the plateau publication rate and per-topic latency limits, the
audit, and the cleanup report. The comparison shows both the modeled plateau
capacity rate and the session cost amortized over one plateau hour once billing
data is available. If Cost Explorer is still pending, refresh the session cost
using the command below and regenerate the comparison. The doubled phase
durations and lower HPA target must be considered when interpreting any change
in MSK credits.

### Cost evidence

Every AWS session records its exact creation-to-collection interval and queries
Cost Explorer for `UnblendedCost`, grouped by service and filtered by its
`SessionId` tag. The query uses a day-aligned envelope because Cost Explorer
daily data cannot attribute a sub-day workload boundary exactly. The raw tag
inventory and Cost Explorer responses are retained under `cost/` in the result
and evidence bundle; the report labels an empty response as `pending`, never as
zero cost.

`SessionId` must be activated as a user-defined AWS cost-allocation tag in the
billing account before a session can be attributed. Billing data often arrives
after teardown, so refresh a completed session later without recreating any AWS
resources:

```bash
./demo/infra/aws/scripts/run-experiment.sh cost-evidence <session-id> --refresh-report
```

The command only reads Cost Explorer and regenerates local report/bundle files.
It requires credentials permitted to call `ce:ListCostAllocationTags` and
`ce:GetCostAndUsage` in the billing account.

Cleanup never keeps AWS resources merely because the test or export failed. It
first removes Kubernetes workloads and the managed EKS node group, deletes any
detached ENI that is explicitly owned by the cluster's Amazon VPC CNI, then destroys the lab, runner, and artifact
bucket, deletes the exact EKS CloudWatch log group, and finally queries AWS for
resources still carrying the session tag as well as that untagged log group.
The local `cleanup-report.json` records that independent check. After a clean
verification, downloaded Terraform provider/module caches are removed while
the small state files, command log, lifecycle metadata, and results are kept.

## Access Model

- The ephemeral runner has no inbound security-group rules and is controlled
  through AWS Systems Manager. It currently uses a public address for outbound
  bootstrap traffic without accepting inbound connections.
- Shell access uses AWS Systems Manager Session Manager.
- Grafana, VictoriaMetrics, and the compact audit receiver run on the runner.
- Outbound internet access from the runner uses its public subnet and internet gateway; its security group still has no inbound rules.
- The runner stores lab metrics outside the disposable EKS lab. Grafana keeps the datasource name/uid `Prometheus`, backed by a VictoriaMetrics-compatible remote-write receiver on the runner.
- `create-lab` installs a Grafana Alloy agent inside EKS. Alloy discovers application and load-generator pods, Kafka exporter, and kubelet cAdvisor through the Kubernetes API; it normalizes stable job labels and remote-writes application, producer, lag, thread, and pod-resource metrics to the runner.
- AWS labs expose Kafka consumer lag through `kafka_exporter` metrics for both in-cluster Kafka and MSK. MSK profiles also start a runner-side CloudWatch exporter for managed `AWS/Kafka` lag metrics such as `MaxOffsetLag`, `SumOffsetLag`, and `EstimatedMaxTimeLag`.
- The disposable lab Terraform creates same-account VPC peering, routes, and runner security-group ingress for the remote-write path. `destroy-lab` removes that networking with the lab.

## Result layout

The downloaded result contains run metadata, the resolved test, application and
load-test logs, compact audit chunks, packet-capture diagnostics when selected,
the environment-filtered shared dashboard, runner service logs, Loki-ready log records, and a stopped VictoriaMetrics data archive.
While each target runs, the runner exports closed one-minute Loki and
VictoriaMetrics windows as immutable S3 chunks. The controller prefetches both
streams every fifteen seconds and verifies their sizes and SHA-256 digests from
the final inventory. A normal final export still keeps the fast stopped
VictoriaMetrics archive; native metric chunks can rebuild that archive if the
runner-local copy is unavailable. Loki is assembled from the prefetched chunks
instead of issuing one large end-of-run range query.
The workload starts only after application, Kafka-exporter, thread, and cAdvisor
telemetry are all visible. `telemetry-readiness.json` and
`metrics-coverage.json` record that preflight and verify that the required metric
families begin near the actual workload start; a failed telemetry check fails
the run instead of silently producing a sparse dashboard.
`consumer-drain.json` separately records whether consumer lag reached zero.
Capacity/correctness definitions can keep drain mandatory, while intentional
overload and observability smokes can set `consumer_drain_required: false` and
retain the timeout as a reported result rather than a lifecycle failure.
`cluster-diagnostics/pod-health.json`, pod descriptions, Kubernetes events, and
previous-container logs make any workload restart a failed run with retained
evidence instead of allowing a degraded test to be reported as completed.
The transport-only `artifact-manifest.json` and `COMPLETE` must verify locally
before the artifact bucket can be considered safely disposable, but neither is
published in the evidence archive. Audit analysis runs locally only after AWS
teardown. The final session directory contains one named result directory with
`report/`, a named evidence archive, and a named audit archive. Evidence embeds
the shared offline restore kit, so viewing metrics and logs does not require the
original repository checkout.
The restored dashboard uses the same shared experiment summary as internal-lab:
its target names open their exact run ranges, the reset and Loki Explore links
preserve the archived time window, and run-start events are replayed as Grafana
annotations.

Open the archived metrics and logs with:

```bash
tar -xzf ckc-experiment-aws-smoke-20260905T0517Z-evidence.tar.gz
cd ckc-experiment-aws-smoke-20260905T0517Z
./start-grafana.sh
```

Grafana starts at `127.0.0.1:3002` by default. If that port or restore Loki's
default `3102` is occupied, the launcher selects the next available port and
prints the resolved dashboard URL. Explicit `CKC_RESTORE_GRAFANA_PORT` and
`CKC_RESTORE_LOKI_PORT` values remain strict and fail clearly when occupied.
The script reports each restore phase and leaves the local containers running
in the background. Grafana permits Explore and ad-hoc dashboard/query editing
through a bundle-local anonymous Editor session, without asking for a login or
password. Remove the containers explicitly with `./stop-grafana.sh`.

The older `create-runner-and-ecr.sh`, `update-aws-lab.sh`, and interactive runner
entrypoints remain available for manual infrastructure development. They are
not the lifecycle used by the ephemeral smoke command.

Test definitions can use the same `diagnostic_steps` packet-capture contract as
the internal lab. For AWS runs, both `application` and `load-test` targets are
captured through Kubernetes pod exec. The test charts grant `NET_RAW` and mount
a size-limited `/captures` volume only when at least one packet capture is
configured. Completed `.pcap.gz`, JSON metadata, tcpdump stderr, index, and
summary artifacts are written under
`/opt/ckc-runner/reports/<run-id>/diagnostics/tcpdump` on the runner.
The runner then analyzes the completed captures with tshark and writes both
machine-readable and human-readable results under the sibling
`diagnostics/pcap-analysis` directory. Generated experiment reports use those
results for paired producer/consumer Kafka wire-breakdown bars.

AWS chaos execution is intentionally not enabled by this refactoring. A target
that contains `chaos_steps` fails before deployment with an explicit capability
error, so a requested fault can never be silently skipped. The shared schema and
normalization are reused; provider-specific AWS chaos adapters remain separate
follow-up work.

See [terraform/README.md](terraform/README.md) and [assets/README.md](assets/README.md).

Before every experiment target, the runner recreates Kafka topics from the
shared run plan, flushes Redis, deploys the planned application profile, and
applies the same stub settings contract as internal-lab. `create-lab` also
performs the initial reset; if its definition is omitted, it uses the shared
smoke test as a safe bootstrap definition. The experiment target is then
materialized and applied before workload deployment.

## Audit Analysis

Audit-enabled targets stream immutable gzip chunks from the runner's Fluent Bit
collector to the session S3 bucket throughout the workload. The checkout-side
controller prefetches completed chunks every fifteen seconds, validates the
final stream inventory, and rejects an incomplete stream instead of relying on
a second uncompressed runner-local copy. Fluent Bit retains pending uploads in
a bounded on-disk buffer and retries them without a fixed attempt limit. A
runner-side write probe verifies S3 connectivity and `PutObject` permission
before the target starts. AWS cleanup runs after the complete stream has been
copied locally; the shared analyzer then runs on the controller host, outside
the disposable AWS lab.

Completed S3 audit streams remain location-independent and can also be
reanalyzed manually from a local machine or the internal lab:

```sh
./demo/infra/aws/audit/analyze-s3-audit.sh s3://bucket/prefix/run-id
```

Add `--upload-summary` to copy `summary.yaml` and `analyzer-progress.log` back to the same S3 prefix.
