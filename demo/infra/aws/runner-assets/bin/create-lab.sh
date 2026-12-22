#!/usr/bin/env bash

set -euo pipefail

REGION="${1:-us-east-1}"
ENVIRONMENT="${2:-dev}"
TEST_DEFINITION_PATH="${3:?create-lab requires a materialized experiment target}"
REPO_DIR="${CKC_RUNNER_REPO_DIR:-/opt/ckc-runner/assets/repo}"
RUNNER_HOME="${CKC_RUNNER_HOME:-/opt/ckc-runner}"
PROVISIONED_CONTEXT_PATH="${CKC_LOAD_LAB_PROVISIONED_CONTEXT_PATH:-}"
IMAGE_ENVIRONMENT="${CKC_AWS_IMAGE_ENVIRONMENT:-dev}"
TERRAFORM_DIR="${REPO_DIR}/demo/infra/aws/assets/terraform/load-lab"
CLUSTER_NAME="ckc-load-lab-${ENVIRONMENT}"
KUBECONFIG_PATH="${CKC_RUNNER_KUBECONFIG_PATH:-${RUNNER_HOME}/kubeconfig/${CLUSTER_NAME}.yaml}"
LAB_CONTEXT_PATH="${RUNNER_HOME}/config/load-lab-${ENVIRONMENT}.json"
TEMP_DIR="${RUNNER_HOME}/tmp"
LAB_EVIDENCE_DIR="${RUNNER_HOME}/config/lab-evidence"
HELM_EVIDENCE_DIR="${LAB_EVIDENCE_DIR}/helm"

mkdir -p "${RUNNER_HOME}/config" "$(dirname "${KUBECONFIG_PATH}")" "${TEMP_DIR}" "${HELM_EVIDENCE_DIR}"
find "${HELM_EVIDENCE_DIR}" -mindepth 1 -delete

infra_output() {
  local name="$1"
  if [ -n "${PROVISIONED_CONTEXT_PATH}" ]; then
    python3 - "${PROVISIONED_CONTEXT_PATH}" "${name}" <<'PY'
import json
import sys
from pathlib import Path

data = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))
value = data.get(sys.argv[2], "")
if isinstance(value, bool):
    print(str(value).lower())
elif isinstance(value, (dict, list)):
    print(json.dumps(value, separators=(",", ":")))
else:
    print(value)
PY
  else
    terraform -chdir="${TERRAFORM_DIR}" output -raw "${name}"
  fi
}

discover_service_name() {
  local namespace="$1"
  local selector="$2"
  local port="$3"
  shift 3
  local services_json
  services_json="$(kubectl get svc -n "${namespace}" -l "${selector}" -o json)"
  SERVICES_JSON="${services_json}" python3 - "$port" "$@" <<'PY'
import json
import os
import sys

port = int(sys.argv[1])
preferred = sys.argv[2:]
services = json.loads(os.environ["SERVICES_JSON"])
candidates = []
for item in services.get("items", []):
    spec = item.get("spec", {})
    if spec.get("clusterIP") == "None":
        continue
    if any(service_port.get("port") == port for service_port in spec.get("ports", [])):
        candidates.append(item["metadata"]["name"])
if not candidates:
    raise SystemExit("No matching service found.")
for token in preferred:
    for candidate in candidates:
        if token in candidate:
            print(candidate)
            raise SystemExit(0)
print(candidates[0])
PY
}

wait_for_cluster_readiness() {
  kubectl wait --for=condition=Ready nodes --all --timeout=15m
  kubectl -n kube-system rollout status daemonset/aws-node --timeout=10m
  kubectl -n kube-system rollout status daemonset/kube-proxy --timeout=10m
  kubectl -n kube-system rollout status deployment/coredns --timeout=10m
  kubectl -n kube-system rollout status deployment/metrics-server --timeout=10m
  local attempts=0
  until kubectl get --raw /apis/metrics.k8s.io/v1beta1/nodes >/dev/null 2>&1; do
    attempts=$((attempts + 1))
    if [ "${attempts}" -ge 60 ]; then
      echo "metrics-server API did not become ready within 5 minutes." >&2
      return 1
    fi
    sleep 5
  done
}

get_runner_private_ip() {
  local token
  token="$(curl -fsS -X PUT "http://169.254.169.254/latest/api/token" -H "X-aws-ec2-metadata-token-ttl-seconds: 21600" 2>/dev/null || true)"
  if [ -n "${token}" ]; then
    curl -fsS -H "X-aws-ec2-metadata-token: ${token}" "http://169.254.169.254/latest/meta-data/local-ipv4" 2>/dev/null && return
  fi
  hostname -I | awk '{print $1}'
}

deploy_observability_agent() {
  local remote_write_url="$1"
  local loki_write_url="$2"
  cat <<EOF | kubectl apply -f -
apiVersion: v1
kind: ServiceAccount
metadata:
  name: ckc-alloy
  namespace: ckc-observability
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: ckc-alloy-discovery
rules:
  - apiGroups: [""]
    resources: ["pods", "pods/log", "nodes", "nodes/proxy", "endpoints", "services"]
    verbs: ["get", "list", "watch"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata:
  name: ckc-alloy-discovery
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: ClusterRole
  name: ckc-alloy-discovery
subjects:
  - kind: ServiceAccount
    name: ckc-alloy
    namespace: ckc-observability
---
apiVersion: v1
kind: ConfigMap
metadata:
  name: ckc-alloy-config
  namespace: ckc-observability
data:
  config.alloy: |
    discovery.kubernetes "ckc_demo_pods" {
      role = "pod"

      namespaces {
        names = ["ckc-app"]
      }
    }

    discovery.relabel "ckc_demo" {
      targets = discovery.kubernetes.ckc_demo_pods.targets

      rule {
        source_labels = ["__meta_kubernetes_pod_label_app_kubernetes_io_name"]
        regex         = "ckc-demo(|-(order|batch|telemetry))"
        action        = "keep"
      }

      rule {
        source_labels = ["__meta_kubernetes_pod_container_port_number"]
        regex         = "8080"
        action        = "keep"
      }

      rule {
        source_labels = ["__meta_kubernetes_pod_name"]
        target_label  = "pod"
      }

      rule {
        source_labels = ["__meta_kubernetes_namespace"]
        target_label  = "namespace"
      }

      rule {
        source_labels = ["__meta_kubernetes_pod_node_name"]
        target_label  = "node"
      }

      rule {
        source_labels = ["__meta_kubernetes_pod_label_ckc_dev_test_run_id"]
        target_label  = "run_id"
      }

      rule {
        source_labels = ["__meta_kubernetes_pod_label_ckc_dev_profile"]
        target_label  = "profile"
      }

      rule {
        target_label = "environment"
        replacement  = "${ENVIRONMENT}"
      }

      rule {
        target_label = "job"
        replacement  = "ckc-demo"
      }
    }

    prometheus.scrape "ckc_demo" {
      targets      = discovery.relabel.ckc_demo.output
      metrics_path = "/actuator/prometheus"
      scrape_interval = "15s"
      forward_to   = [prometheus.remote_write.runner.receiver]
    }

    discovery.relabel "warmup_kafka_thread_stats" {
      targets = discovery.kubernetes.ckc_demo_pods.targets

      rule {
        source_labels = ["__meta_kubernetes_pod_label_app_kubernetes_io_name"]
        regex         = "ckc-warmup-kafka"
        action        = "keep"
      }

      rule {
        source_labels = ["__meta_kubernetes_pod_container_port_number"]
        regex         = "9404"
        action        = "keep"
      }

      rule {
        source_labels = ["__meta_kubernetes_pod_name"]
        target_label  = "pod"
      }

      rule {
        source_labels = ["__meta_kubernetes_namespace"]
        target_label  = "namespace"
      }

      rule {
        source_labels = ["__meta_kubernetes_pod_node_name"]
        target_label  = "node"
      }

      rule {
        source_labels = ["__meta_kubernetes_pod_label_ckc_dev_test_run_id"]
        target_label  = "run_id"
      }

      rule {
        source_labels = ["__meta_kubernetes_pod_label_ckc_dev_profile"]
        target_label  = "profile"
      }

      rule {
        source_labels = ["__meta_kubernetes_pod_label_ckc_test_definition"]
        target_label  = "test_definition"
      }

      rule {
        target_label = "environment"
        replacement  = "${ENVIRONMENT}"
      }

      rule {
        target_label = "job"
        replacement  = "ckc-warmup-kafka-thread-stats"
      }
    }

    prometheus.scrape "warmup_kafka_thread_stats" {
      targets      = discovery.relabel.warmup_kafka_thread_stats.output
      metrics_path = "/prometheus"
      scrape_interval = "15s"
      forward_to   = [prometheus.remote_write.runner.receiver]
    }

    discovery.kubernetes "ckc_load_test_pods" {
      role = "pod"

      namespaces {
        names = ["ckc-loadtest"]
      }
    }

    discovery.relabel "ckc_load_test" {
      targets = discovery.kubernetes.ckc_load_test_pods.targets

      rule {
        source_labels = ["__meta_kubernetes_pod_label_app_kubernetes_io_name"]
        regex         = "ckc-load-test"
        action        = "keep"
      }

      rule {
        source_labels = ["__meta_kubernetes_pod_container_port_number"]
        regex         = "9405"
        action        = "keep"
      }

      rule {
        source_labels = ["__meta_kubernetes_pod_name"]
        target_label  = "pod"
      }

      rule {
        source_labels = ["__meta_kubernetes_namespace"]
        target_label  = "namespace"
      }

      rule {
        source_labels = ["__meta_kubernetes_pod_node_name"]
        target_label  = "node"
      }

      rule {
        source_labels = ["__meta_kubernetes_pod_label_ckc_dev_test_run_id"]
        target_label  = "run_id"
      }

      rule {
        source_labels = ["__meta_kubernetes_pod_label_ckc_dev_profile"]
        target_label  = "profile"
      }

      rule {
        target_label = "environment"
        replacement  = "${ENVIRONMENT}"
      }

      rule {
        target_label = "job"
        replacement  = "ckc-load-test"
      }
    }

    prometheus.scrape "ckc_load_test" {
      targets      = discovery.relabel.ckc_load_test.output
      metrics_path = "/metrics"
      scrape_interval = "15s"
      forward_to   = [prometheus.remote_write.runner.receiver]
    }

    discovery.kubernetes "ckc_kafka_network_pods" {
      role = "pod"
    }
    discovery.relabel "ckc_kafka_network" {
      targets = discovery.kubernetes.ckc_kafka_network_pods.targets
      rule {
        source_labels = ["__meta_kubernetes_pod_container_port_number"]
        regex = "9406"
        action = "keep"
      }
      rule {
        source_labels = ["__meta_kubernetes_pod_name"]
        target_label = "pod"
      }
      rule {
        source_labels = ["__meta_kubernetes_namespace"]
        target_label = "namespace"
      }
      rule {
        source_labels = ["__meta_kubernetes_pod_node_name"]
        target_label = "node"
      }
      rule {
        source_labels = ["__meta_kubernetes_pod_label_ckc_dev_test_run_id"]
        target_label = "run_id"
      }
      rule {
        source_labels = ["__meta_kubernetes_pod_label_ckc_dev_profile"]
        target_label = "profile"
      }
      rule {
        source_labels = ["__meta_kubernetes_pod_label_ckc_dev_workload"]
        target_label = "workload"
      }
      // Network exporters run inside the producer Job and application pods.
      // Preserve this role at scrape time: reports and dashboards must not
      // infer it from a transient pod name.
      rule {
        source_labels = ["__meta_kubernetes_namespace"]
        regex = "ckc-loadtest"
        target_label = "role"
        replacement = "producer"
      }
      rule {
        source_labels = ["__meta_kubernetes_namespace", "__meta_kubernetes_pod_label_ckc_dev_component"]
        separator = ";"
        regex = "ckc-app;application"
        target_label = "role"
        replacement = "consumer"
      }
    }
    prometheus.scrape "ckc_kafka_network" {
      targets = discovery.relabel.ckc_kafka_network.output
      scrape_interval = "5s"
      scrape_timeout = "4s"
      forward_to = [prometheus.remote_write.runner.receiver]
    }

    discovery.kubernetes "kubernetes_nodes" {
      role = "node"
    }

    discovery.relabel "kubernetes_cadvisor" {
      targets = discovery.kubernetes.kubernetes_nodes.targets

      rule {
        target_label = "__address__"
        replacement  = "kubernetes.default.svc:443"
      }

      rule {
        target_label = "__scheme__"
        replacement  = "https"
      }

      rule {
        source_labels = ["__meta_kubernetes_node_name"]
        target_label  = "node"
      }

      rule {
        source_labels = ["__meta_kubernetes_node_label_ckc_dev_role"]
        target_label  = "node_role"
      }

      rule {
        source_labels = ["__meta_kubernetes_node_label_eks_amazonaws_com_nodegroup"]
        target_label  = "node_group"
      }

      rule {
        source_labels = ["__meta_kubernetes_node_name"]
        target_label  = "__metrics_path__"
        replacement   = "/api/v1/nodes/\$1/proxy/metrics/cadvisor"
      }

      rule {
        target_label = "environment"
        replacement  = "${ENVIRONMENT}"
      }

      rule {
        target_label = "job"
        replacement  = "kubernetes-cadvisor"
      }
    }

    prometheus.scrape "kubernetes_cadvisor" {
      targets           = discovery.relabel.kubernetes_cadvisor.output
      bearer_token_file = "/var/run/secrets/kubernetes.io/serviceaccount/token"
      scrape_interval   = "15s"
      forward_to        = [prometheus.remote_write.runner.receiver]

      tls_config {
        insecure_skip_verify = true
      }
    }

    prometheus.scrape "ckc_workload_state" {
      targets         = [{"__address__" = "ckc-warmup-kafka-state.ckc-app.svc.cluster.local:8080", "job" = "ckc-workload-state"}]
      scrape_interval = "15s"
      forward_to      = [prometheus.remote_write.runner.receiver]
    }

    discovery.kubernetes "kafka_exporter_pods" {
      role = "pod"

      namespaces {
        names = ["ckc-observability"]
      }
    }

    discovery.relabel "kafka_exporter" {
      targets = discovery.kubernetes.kafka_exporter_pods.targets

      rule {
        source_labels = ["__meta_kubernetes_pod_label_app_kubernetes_io_name"]
        regex         = "ckc-kafka-exporter"
        action        = "keep"
      }

      rule {
        source_labels = ["__meta_kubernetes_pod_container_port_number"]
        regex         = "9308"
        action        = "keep"
      }

      rule {
        source_labels = ["__meta_kubernetes_pod_name"]
        target_label  = "pod"
      }

      rule {
        source_labels = ["__meta_kubernetes_namespace"]
        target_label  = "namespace"
      }

      rule {
        source_labels = ["__meta_kubernetes_pod_node_name"]
        target_label  = "node"
      }

      rule {
        target_label = "environment"
        replacement  = "${ENVIRONMENT}"
      }

      rule {
        target_label = "job"
        replacement  = "ckc-kafka-exporter"
      }
    }

    prometheus.scrape "kafka_exporter" {
      targets    = discovery.relabel.kafka_exporter.output
      scrape_interval = "15s"
      forward_to = [prometheus.remote_write.runner.receiver]
    }

    discovery.kubernetes "workload_logs" {
      role = "pod"

      namespaces {
        names = ["ckc-app", "ckc-loadtest"]
      }
    }

    discovery.relabel "workload_logs" {
      targets = discovery.kubernetes.workload_logs.targets

      rule {
        source_labels = ["__meta_kubernetes_namespace"]
        target_label  = "namespace"
      }

      rule {
        source_labels = ["__meta_kubernetes_pod_name"]
        target_label  = "pod"
      }

      rule {
        source_labels = ["__meta_kubernetes_pod_container_name"]
        target_label  = "container"
      }

      rule {
        source_labels = ["__meta_kubernetes_pod_node_name"]
        target_label  = "node"
      }

      rule {
        source_labels = ["__meta_kubernetes_pod_label_app_kubernetes_io_name"]
        target_label  = "application"
      }

      rule {
        source_labels = ["__meta_kubernetes_pod_label_app_kubernetes_io_name"]
        target_label  = "app"
      }

      rule {
        source_labels = ["__meta_kubernetes_pod_label_ckc_test_definition"]
        target_label  = "test_definition"
      }

      rule {
        source_labels = ["__meta_kubernetes_pod_label_ckc_dev_test_run_id"]
        target_label  = "run_id"
      }

      rule {
        source_labels = ["__meta_kubernetes_pod_label_ckc_dev_profile"]
        target_label  = "profile"
      }

      rule {
        target_label = "environment"
        replacement  = "${ENVIRONMENT}"
      }

      rule {
        target_label = "job"
        replacement  = "kubernetes-pods"
      }
    }

    loki.source.kubernetes "workload_logs" {
      targets    = discovery.relabel.workload_logs.output
      forward_to = [loki.process.workload_logs.receiver]
    }

    loki.process "workload_logs" {
      stage.cri {}

      stage.static_labels {
        values = {
          lab = "aws",
        }
      }

      forward_to = [loki.write.runner.receiver]
    }

    loki.write "runner" {
      endpoint {
        url = "${loki_write_url}"
      }
    }

    prometheus.remote_write "runner" {
      endpoint {
        url = "${remote_write_url}"
      }
    }
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: ckc-alloy
  namespace: ckc-observability
spec:
  replicas: 1
  selector:
    matchLabels:
      app.kubernetes.io/name: ckc-alloy
  template:
    metadata:
      labels:
        app.kubernetes.io/name: ckc-alloy
    spec:
      serviceAccountName: ckc-alloy
      containers:
        - name: alloy
          image: grafana/alloy:v1.5.1
          args:
            - run
            - /etc/alloy/config.alloy
          volumeMounts:
            - name: config
              mountPath: /etc/alloy
          resources:
            requests:
              cpu: 100m
              memory: 512Mi
            limits:
              cpu: 500m
              memory: 2Gi
      volumes:
        - name: config
          configMap:
            name: ckc-alloy-config
EOF
  if [ "${DEDICATED_NODE_GROUPS:-false}" = "true" ]; then
    kubectl -n ckc-observability patch deployment ckc-alloy --type merge \
      -p '{"spec":{"template":{"spec":{"nodeSelector":{"ckc.dev/role":"support"}}}}}'
  fi
  kubectl -n ckc-observability rollout status deployment/ckc-alloy --timeout=5m
}

deploy_kafka_exporter() {
  local bootstrap="$1"
  local kafka_server_args=""
  IFS=',' read -r -a kafka_brokers <<< "${bootstrap}"
  for broker in "${kafka_brokers[@]}"; do
    kafka_server_args="${kafka_server_args}            - --kafka.server=${broker}
"
  done

  cat <<EOF | kubectl apply -f -
apiVersion: apps/v1
kind: Deployment
metadata:
  name: ckc-kafka-exporter
  namespace: ckc-observability
  labels:
    app.kubernetes.io/name: ckc-kafka-exporter
spec:
  replicas: 1
  selector:
    matchLabels:
      app.kubernetes.io/name: ckc-kafka-exporter
  template:
    metadata:
      labels:
        app.kubernetes.io/name: ckc-kafka-exporter
    spec:
      containers:
        - name: kafka-exporter
          image: danielqsj/kafka-exporter:v1.8.0
          args:
${kafka_server_args}            - --web.listen-address=:9308
            - --topic.filter=^(order|batch|cauldron)\\.events\\.v1$
            - --group.filter=^ckc-demo(|-(order|batch|telemetry))$
            - --offset.show-all
          ports:
            - name: metrics
              containerPort: 9308
          readinessProbe:
            httpGet:
              path: /metrics
              port: metrics
            initialDelaySeconds: 10
            periodSeconds: 10
            timeoutSeconds: 5
          resources:
            requests:
              cpu: 100m
              memory: 128Mi
            limits:
              cpu: 500m
              memory: 256Mi
---
apiVersion: v1
kind: Service
metadata:
  name: ckc-kafka-exporter
  namespace: ckc-observability
  labels:
    app.kubernetes.io/name: ckc-kafka-exporter
spec:
  selector:
    app.kubernetes.io/name: ckc-kafka-exporter
  ports:
    - name: metrics
      port: 9308
      targetPort: metrics
EOF
  if [ "${DEDICATED_NODE_GROUPS:-false}" = "true" ]; then
    kubectl -n ckc-observability patch deployment ckc-kafka-exporter --type merge \
      -p '{"spec":{"template":{"spec":{"nodeSelector":{"ckc.dev/role":"support"}}}}}'
  fi
  kubectl -n ckc-observability rollout status deployment/ckc-kafka-exporter --timeout=5m
}

deploy_cluster_autoscaler() {
  local image="$1"
  cat <<EOF | kubectl apply -f -
apiVersion: v1
kind: ServiceAccount
metadata:
  name: cluster-autoscaler
  namespace: kube-system
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: cluster-autoscaler
rules:
  - apiGroups: [""]
    resources: ["events", "endpoints"]
    verbs: ["create", "patch"]
  - apiGroups: [""]
    resources: ["pods/eviction"]
    verbs: ["create"]
  - apiGroups: [""]
    resources: ["pods/status"]
    verbs: ["update"]
  - apiGroups: [""]
    resources: ["endpoints"]
    resourceNames: ["cluster-autoscaler"]
    verbs: ["get", "update"]
  - apiGroups: [""]
    resources: ["nodes"]
    verbs: ["watch", "list", "get", "update"]
  - apiGroups: [""]
    resources: ["namespaces", "pods", "services", "replicationcontrollers", "persistentvolumeclaims", "persistentvolumes"]
    verbs: ["watch", "list", "get"]
  - apiGroups: ["apps"]
    resources: ["daemonsets", "replicasets", "statefulsets"]
    verbs: ["watch", "list", "get"]
  - apiGroups: ["batch"]
    resources: ["jobs"]
    verbs: ["watch", "list", "get"]
  - apiGroups: ["coordination.k8s.io"]
    resources: ["leases"]
    verbs: ["create"]
  - apiGroups: ["coordination.k8s.io"]
    resources: ["leases"]
    resourceNames: ["cluster-autoscaler"]
    verbs: ["get", "update"]
  - apiGroups: ["policy"]
    resources: ["poddisruptionbudgets"]
    verbs: ["watch", "list"]
  - apiGroups: ["storage.k8s.io"]
    resources: ["storageclasses", "csinodes", "csidrivers", "csistoragecapacities", "volumeattachments"]
    verbs: ["watch", "list", "get"]
  # Kubernetes 1.35 exposes these resource-capacity APIs to the autoscaler.
  - apiGroups: ["resource.k8s.io"]
    resources: ["resourceclaims", "resourceslices", "deviceclasses"]
    verbs: ["watch", "list", "get"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: cluster-autoscaler
  namespace: kube-system
rules:
  - apiGroups: [""]
    resources: ["configmaps"]
    verbs: ["create", "list", "watch"]
  - apiGroups: [""]
    resources: ["configmaps"]
    resourceNames: ["cluster-autoscaler-status", "cluster-autoscaler-priority-expander"]
    verbs: ["delete", "get", "update", "watch"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata:
  name: cluster-autoscaler
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: ClusterRole
  name: cluster-autoscaler
subjects:
  - kind: ServiceAccount
    name: cluster-autoscaler
    namespace: kube-system
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: cluster-autoscaler
  namespace: kube-system
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: Role
  name: cluster-autoscaler
subjects:
  - kind: ServiceAccount
    name: cluster-autoscaler
    namespace: kube-system
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: cluster-autoscaler
  namespace: kube-system
  labels:
    app.kubernetes.io/name: cluster-autoscaler
spec:
  replicas: 1
  selector:
    matchLabels:
      app.kubernetes.io/name: cluster-autoscaler
  template:
    metadata:
      labels:
        app.kubernetes.io/name: cluster-autoscaler
      annotations:
        cluster-autoscaler.kubernetes.io/safe-to-evict: "false"
    spec:
      serviceAccountName: cluster-autoscaler
      priorityClassName: system-cluster-critical
      securityContext:
        runAsNonRoot: true
        runAsUser: 65534
        fsGroup: 65534
        seccompProfile:
          type: RuntimeDefault
      nodeSelector:
        ckc.dev/role: support
      containers:
        - name: cluster-autoscaler
          image: ${image}
          imagePullPolicy: IfNotPresent
          command:
            - ./cluster-autoscaler
            - --cloud-provider=aws
            - --namespace=kube-system
            - --node-group-auto-discovery=asg:tag=k8s.io/cluster-autoscaler/enabled,k8s.io/cluster-autoscaler/${CLUSTER_NAME}
            - --expander=least-waste
            - --balance-similar-node-groups
            - --skip-nodes-with-local-storage=false
            - --stderrthreshold=info
            - --v=4
          env:
            - name: AWS_REGION
              value: ${REGION}
            - name: AWS_DEFAULT_REGION
              value: ${REGION}
          resources:
            requests:
              cpu: 100m
              memory: 300Mi
            limits:
              cpu: 500m
              memory: 600Mi
          securityContext:
            allowPrivilegeEscalation: false
            capabilities:
              drop: ["ALL"]
            readOnlyRootFilesystem: true
          volumeMounts:
            - name: ssl-certs
              mountPath: /etc/ssl/certs/ca-certificates.crt
              readOnly: true
      volumes:
        - name: ssl-certs
          hostPath:
            path: /etc/ssl/certs/ca-bundle.crt
EOF
  kubectl -n kube-system rollout status deployment/cluster-autoscaler --timeout=5m
  local attempts=0
  until kubectl -n kube-system get configmap cluster-autoscaler-status -o yaml 2>/dev/null | grep -q 'application'; do
    attempts=$((attempts + 1))
    if [ "${attempts}" -ge 60 ]; then
      kubectl -n kube-system logs deployment/cluster-autoscaler --tail=100 >&2 || true
      echo "cluster-autoscaler did not discover the application node group within 5 minutes." >&2
      return 1
    fi
    sleep 5
  done
}

stop_aws_cloudwatch_exporter() {
  docker rm -f ckc-aws-cloudwatch-exporter ckc-aws-cloudwatch-vmagent >/dev/null 2>&1 || true
}

configure_aws_cloudwatch_exporter() {
  local cluster_name="$1"
  local elasticache_member_clusters="$2"
  local config_dir="${RUNNER_HOME}/observability/cloudwatch"
  mkdir -p "${config_dir}"

  cat > "${config_dir}/cloudwatch-exporter.yml" <<EOF
---
region: ${REGION}
metrics:
  - aws_namespace: AWS/Kafka
    aws_metric_name: MaxOffsetLag
    aws_dimensions: ["Cluster Name", "Consumer Group", "Topic"]
    aws_dimension_select:
      "Cluster Name": ["${cluster_name}"]
    aws_statistics: [Maximum]
    period_seconds: 60
    range_seconds: 900
    delay_seconds: 120
  - aws_namespace: AWS/Kafka
    aws_metric_name: SumOffsetLag
    aws_dimensions: ["Cluster Name", "Consumer Group", "Topic"]
    aws_dimension_select:
      "Cluster Name": ["${cluster_name}"]
    aws_statistics: [Maximum]
    period_seconds: 60
    range_seconds: 900
    delay_seconds: 120
  - aws_namespace: AWS/Kafka
    aws_metric_name: EstimatedMaxTimeLag
    aws_dimensions: ["Cluster Name", "Consumer Group", "Topic"]
    aws_dimension_select:
      "Cluster Name": ["${cluster_name}"]
    aws_statistics: [Maximum]
    period_seconds: 60
    range_seconds: 900
    delay_seconds: 120
  - aws_namespace: AWS/Kafka
    aws_metric_name: RollingEstimatedTimeLagMax
    aws_dimensions: ["Cluster Name", "Consumer Group", "Topic"]
    aws_dimension_select:
      "Cluster Name": ["${cluster_name}"]
    aws_statistics: [Maximum]
    period_seconds: 60
    range_seconds: 900
    delay_seconds: 120
  - aws_namespace: AWS/Kafka
    aws_metric_name: CpuUser
    aws_dimensions: ["Cluster Name", "Broker ID"]
    aws_dimension_select: {"Cluster Name": ["${cluster_name}"]}
    aws_statistics: [Average, Maximum]
    period_seconds: 60
    range_seconds: 900
    delay_seconds: 120
  - aws_namespace: AWS/Kafka
    aws_metric_name: CpuSystem
    aws_dimensions: ["Cluster Name", "Broker ID"]
    aws_dimension_select: {"Cluster Name": ["${cluster_name}"]}
    aws_statistics: [Average, Maximum]
    period_seconds: 60
    range_seconds: 900
    delay_seconds: 120
  - aws_namespace: AWS/Kafka
    aws_metric_name: CPUCreditBalance
    aws_dimensions: ["Cluster Name", "Broker ID"]
    aws_dimension_select: {"Cluster Name": ["${cluster_name}"]}
    aws_statistics: [Minimum]
    period_seconds: 60
    range_seconds: 900
    delay_seconds: 120
  - aws_namespace: AWS/Kafka
    aws_metric_name: NetworkProcessorAvgIdlePercent
    aws_dimensions: ["Cluster Name", "Broker ID"]
    aws_dimension_select: {"Cluster Name": ["${cluster_name}"]}
    aws_statistics: [Average, Minimum]
    period_seconds: 60
    range_seconds: 900
    delay_seconds: 120
  - aws_namespace: AWS/Kafka
    aws_metric_name: RequestHandlerAvgIdlePercent
    aws_dimensions: ["Cluster Name", "Broker ID"]
    aws_dimension_select: {"Cluster Name": ["${cluster_name}"]}
    aws_statistics: [Average, Minimum]
    period_seconds: 60
    range_seconds: 900
    delay_seconds: 120
  - aws_namespace: AWS/Kafka
    aws_metric_name: BytesInPerSec
    aws_dimensions: ["Cluster Name", "Broker ID"]
    aws_dimension_select: {"Cluster Name": ["${cluster_name}"]}
    aws_statistics: [Average]
    period_seconds: 60
    range_seconds: 900
    delay_seconds: 120
  - aws_namespace: AWS/Kafka
    aws_metric_name: BytesOutPerSec
    aws_dimensions: ["Cluster Name", "Broker ID"]
    aws_dimension_select: {"Cluster Name": ["${cluster_name}"]}
    aws_statistics: [Average]
    period_seconds: 60
    range_seconds: 900
    delay_seconds: 120
  - aws_namespace: AWS/Kafka
    aws_metric_name: ProduceTotalTimeMsMean
    aws_dimensions: ["Cluster Name", "Broker ID"]
    aws_dimension_select: {"Cluster Name": ["${cluster_name}"]}
    aws_statistics: [Average, Maximum]
    period_seconds: 60
    range_seconds: 900
    delay_seconds: 120
  - aws_namespace: AWS/Kafka
    aws_metric_name: FetchConsumerTotalTimeMsMean
    aws_dimensions: ["Cluster Name", "Broker ID"]
    aws_dimension_select: {"Cluster Name": ["${cluster_name}"]}
    aws_statistics: [Average, Maximum]
    period_seconds: 60
    range_seconds: 900
    delay_seconds: 120
  - aws_namespace: AWS/Kafka
    aws_metric_name: ProduceThrottleTime
    aws_dimensions: ["Cluster Name", "Broker ID"]
    aws_dimension_select: {"Cluster Name": ["${cluster_name}"]}
    aws_statistics: [Average, Maximum]
    period_seconds: 60
    range_seconds: 900
    delay_seconds: 120
  - aws_namespace: AWS/Kafka
    aws_metric_name: FetchThrottleTime
    aws_dimensions: ["Cluster Name", "Broker ID"]
    aws_dimension_select: {"Cluster Name": ["${cluster_name}"]}
    aws_statistics: [Average, Maximum]
    period_seconds: 60
    range_seconds: 900
    delay_seconds: 120
  - aws_namespace: AWS/Kafka
    aws_metric_name: VolumeReadBytes
    aws_dimensions: ["Cluster Name", "Broker ID"]
    aws_dimension_select: {"Cluster Name": ["${cluster_name}"]}
    aws_statistics: [Sum]
    period_seconds: 60
    range_seconds: 900
    delay_seconds: 120
  - aws_namespace: AWS/Kafka
    aws_metric_name: VolumeWriteBytes
    aws_dimensions: ["Cluster Name", "Broker ID"]
    aws_dimension_select: {"Cluster Name": ["${cluster_name}"]}
    aws_statistics: [Sum]
    period_seconds: 60
    range_seconds: 900
    delay_seconds: 120
  - aws_namespace: AWS/Kafka
    aws_metric_name: KafkaDataLogsDiskUsed
    aws_dimensions: ["Cluster Name", "Broker ID"]
    aws_dimension_select: {"Cluster Name": ["${cluster_name}"]}
    aws_statistics: [Maximum]
    period_seconds: 60
    range_seconds: 900
    delay_seconds: 120
  - aws_namespace: AWS/Kafka
    aws_metric_name: UnderReplicatedPartitions
    aws_dimensions: ["Cluster Name", "Broker ID"]
    aws_dimension_select: {"Cluster Name": ["${cluster_name}"]}
    aws_statistics: [Maximum]
    period_seconds: 60
    range_seconds: 900
    delay_seconds: 120
  - aws_namespace: AWS/Kafka
    aws_metric_name: OfflinePartitionsCount
    aws_dimensions: ["Cluster Name"]
    aws_dimension_select: {"Cluster Name": ["${cluster_name}"]}
    aws_statistics: [Maximum]
    period_seconds: 60
    range_seconds: 900
    delay_seconds: 120
  - aws_namespace: AWS/ElastiCache
    aws_metric_name: EngineCPUUtilization
    aws_dimensions: ["CacheClusterId"]
    aws_dimension_select: {"CacheClusterId": ${elasticache_member_clusters}}
    aws_statistics: [Average, Maximum]
    period_seconds: 60
    range_seconds: 900
    delay_seconds: 120
  - aws_namespace: AWS/ElastiCache
    aws_metric_name: NetworkBytesIn
    aws_dimensions: ["CacheClusterId"]
    aws_dimension_select: {"CacheClusterId": ${elasticache_member_clusters}}
    aws_statistics: [Sum]
    period_seconds: 60
    range_seconds: 900
    delay_seconds: 120
  - aws_namespace: AWS/ElastiCache
    aws_metric_name: NetworkBytesOut
    aws_dimensions: ["CacheClusterId"]
    aws_dimension_select: {"CacheClusterId": ${elasticache_member_clusters}}
    aws_statistics: [Sum]
    period_seconds: 60
    range_seconds: 900
    delay_seconds: 120
  - aws_namespace: AWS/ElastiCache
    aws_metric_name: CurrConnections
    aws_dimensions: ["CacheClusterId"]
    aws_dimension_select: {"CacheClusterId": ${elasticache_member_clusters}}
    aws_statistics: [Maximum]
    period_seconds: 60
    range_seconds: 900
    delay_seconds: 120
  - aws_namespace: AWS/ElastiCache
    aws_metric_name: Evictions
    aws_dimensions: ["CacheClusterId"]
    aws_dimension_select: {"CacheClusterId": ${elasticache_member_clusters}}
    aws_statistics: [Sum]
    period_seconds: 60
    range_seconds: 900
    delay_seconds: 120
EOF

  cat > "${config_dir}/vmagent-prometheus.yml" <<EOF
global:
  scrape_interval: 60s
scrape_configs:
  - job_name: ckc-aws-cloudwatch
    static_configs:
      - targets: ["127.0.0.1:9106"]
        labels:
          environment: "${ENVIRONMENT}"
          msk_cluster_name: "${cluster_name}"
EOF

  stop_aws_cloudwatch_exporter
  docker run -d --name ckc-aws-cloudwatch-exporter --restart unless-stopped --network host \
    -v "${config_dir}/cloudwatch-exporter.yml:/config/config.yml:ro" \
    quay.io/prometheus/cloudwatch-exporter:v0.16.0 >/dev/null
  docker run -d --name ckc-aws-cloudwatch-vmagent --restart unless-stopped --network host \
    -v "${config_dir}/vmagent-prometheus.yml:/etc/vmagent/prometheus.yml:ro" \
    victoriametrics/vmagent:v1.102.1 \
    -promscrape.config=/etc/vmagent/prometheus.yml \
    -remoteWrite.url=http://127.0.0.1:9090/api/v1/write >/dev/null
}

if [ -z "${PROVISIONED_CONTEXT_PATH}" ]; then
  terraform -chdir="${TERRAFORM_DIR}" init
  terraform -chdir="${TERRAFORM_DIR}" apply -auto-approve \
    -var="aws_region=${REGION}" \
    -var="environment=${ENVIRONMENT}"
else
  CLUSTER_NAME="$(infra_output cluster_name)"
  if [ -z "${CLUSTER_NAME}" ]; then
    echo "Provisioned lab context does not contain cluster_name: ${PROVISIONED_CONTEXT_PATH}" >&2
    exit 1
  fi
  KUBECONFIG_PATH="${CKC_RUNNER_KUBECONFIG_PATH:-${RUNNER_HOME}/kubeconfig/${CLUSTER_NAME}.yaml}"
fi

aws eks update-kubeconfig --region "${REGION}" --name "${CLUSTER_NAME}" --kubeconfig "${KUBECONFIG_PATH}"
export KUBECONFIG="${KUBECONFIG_PATH}"

kubectl create namespace ckc-app --dry-run=client -o yaml | kubectl apply -f -
kubectl create namespace ckc-loadtest --dry-run=client -o yaml | kubectl apply -f -
kubectl create namespace ckc-observability --dry-run=client -o yaml | kubectl apply -f -
wait_for_cluster_readiness

helm repo add bitnami https://charts.bitnami.com/bitnami --force-update
helm repo add kedacore https://kedacore.github.io/charts --force-update
helm repo update

KAFKA_MODE="$(infra_output kafka_mode)"
KAFKA_TRANSPORT="$(infra_output kafka_transport)"
python3 "${REPO_DIR}/demo/infra/shared/result_bundle/dashboard.py" \
  "${REPO_DIR}/demo/infra/shared/grafana/dashboards/ckc-overview.json" \
  "${RUNNER_HOME}/observability/grafana/dashboards/ckc-overview.json" \
  --environment aws \
  --kafka-mode "${KAFKA_MODE}"
KUBERNETES_VERSION="$(infra_output kubernetes_version)"
NODE_INSTANCE_TYPES="$(infra_output node_instance_types)"
NODE_DESIRED_SIZE="$(infra_output node_desired_size)"
NODE_DISK_SIZE="$(infra_output node_disk_size)"
DEDICATED_NODE_GROUPS="$(infra_output dedicated_node_groups)"
NODE_GROUPS="$(infra_output node_groups)"
WARMUP_KAFKA_IMAGE_DIGEST="$(infra_output warmup_kafka_image_digest 2>/dev/null || true)"
CLUSTER_AUTOSCALER_IMAGE="$(infra_output cluster_autoscaler_image)"
CLUSTER_AUTOSCALER_VERSION="${CLUSTER_AUTOSCALER_IMAGE##*:}"
CLUSTER_AUTOSCALER_VERSION="${CLUSTER_AUTOSCALER_VERSION#v}"
RUNNER_INSTANCE_TYPE="$(infra_output runner_instance_type 2>/dev/null || true)"
RUNNER_INSTANCE_TYPE="${RUNNER_INSTANCE_TYPE:-unknown}"
RUNNER_ROOT_VOLUME_SIZE="$(infra_output runner_root_volume_size 2>/dev/null || true)"
RUNNER_ROOT_VOLUME_SIZE="${RUNNER_ROOT_VOLUME_SIZE:-0}"
if [ "${KAFKA_MODE}" = "kubernetes" ]; then
  KAFKA_BROKERS="$(infra_output kubernetes_kafka_brokers)"
  KAFKA_TOPIC_REPLICATION_FACTOR="${KAFKA_BROKERS}"
  if [ "${KAFKA_TOPIC_REPLICATION_FACTOR}" -gt 3 ]; then
    KAFKA_TOPIC_REPLICATION_FACTOR=3
  fi
  KAFKA_VALUES_FILE="${HELM_EVIDENCE_DIR}/kafka-values.yaml"
  cat > "${KAFKA_VALUES_FILE}" <<EOF
image:
  registry: docker.io
  repository: bitnamilegacy/kafka
  tag: 4.0.0-debian-12-r10
kraft:
  enabled: true
zookeeper:
  enabled: false
listeners:
  client:
    protocol: PLAINTEXT
  controller:
    protocol: PLAINTEXT
  interbroker:
    protocol: PLAINTEXT
extraEnvVars:
  - name: KAFKA_CFG_DEFAULT_REPLICATION_FACTOR
    value: "${KAFKA_TOPIC_REPLICATION_FACTOR}"
  - name: KAFKA_CFG_MIN_INSYNC_REPLICAS
    value: "1"
  - name: KAFKA_CFG_OFFSETS_TOPIC_REPLICATION_FACTOR
    value: "${KAFKA_TOPIC_REPLICATION_FACTOR}"
  - name: KAFKA_CFG_TRANSACTION_STATE_LOG_REPLICATION_FACTOR
    value: "${KAFKA_TOPIC_REPLICATION_FACTOR}"
  - name: KAFKA_CFG_TRANSACTION_STATE_LOG_MIN_ISR
    value: "1"
controller:
  replicaCount: ${KAFKA_BROKERS}
  # The Kubernetes Kafka lab is deliberately small.  Three controllers must
  # leave enough schedulable CPU for the load generator on a two-node smoke
  # cluster; 250m is ample for its control-plane-only smoke workload.
  resources:
    requests:
      cpu: 250m
      memory: 512Mi
      ephemeral-storage: 100Mi
    limits:
      cpu: 750m
      memory: 768Mi
      # Kafka's log segments and container stdout share the node's ephemeral
      # filesystem when persistence is disabled.  The chart default of 2Gi
      # caused broker eviction before even a 10 TPS smoke could run.
      ephemeral-storage: 10Gi
  persistence:
    enabled: false
broker:
  replicaCount: 0
  persistence:
    enabled: false
EOF
  printf '%s\n' 'helm upgrade --install ckc-kafka bitnami/kafka --namespace ckc-app --create-namespace -f kafka-values.yaml' > "${HELM_EVIDENCE_DIR}/commands.log"
  helm upgrade --install ckc-kafka bitnami/kafka --namespace ckc-app --create-namespace -f "${KAFKA_VALUES_FILE}"
  kubectl wait -n ckc-app --for=condition=Ready pod -l app.kubernetes.io/instance=ckc-kafka --timeout=20m
  KAFKA_SERVICE="$(discover_service_name ckc-app app.kubernetes.io/instance=ckc-kafka 9092 bootstrap kafka)"
  KAFKA_BOOTSTRAP="${KAFKA_SERVICE}.ckc-app.svc.cluster.local:9092"
else
  KAFKA_BOOTSTRAP_PLAINTEXT="$(infra_output msk_bootstrap_brokers)"
  KAFKA_BOOTSTRAP_TLS="$(infra_output msk_bootstrap_brokers_tls)"
  KAFKA_BOOTSTRAP="${KAFKA_BOOTSTRAP_PLAINTEXT}"
  MSK_CLUSTER_ARN="$(infra_output msk_cluster_arn)"
  MSK_BROKER_NODES="$(infra_output msk_number_of_broker_nodes)"
  MSK_KAFKA_VERSION="$(infra_output msk_kafka_version)"
  MSK_BROKER_INSTANCE_TYPE="$(infra_output msk_broker_instance_type)"
  MSK_EBS_VOLUME_SIZE="$(infra_output msk_ebs_volume_size)"
  KAFKA_TOPIC_REPLICATION_FACTOR="${MSK_BROKER_NODES}"
  if [ "${KAFKA_TOPIC_REPLICATION_FACTOR}" -gt 3 ]; then
    KAFKA_TOPIC_REPLICATION_FACTOR=3
  fi
fi

REDIS_MODE="$(infra_output elasticache_mode)"
ELASTICACHE_NODE_TYPE="$(infra_output elasticache_node_type)"
ELASTICACHE_ENGINE_VERSION="$(infra_output elasticache_engine_version)"
if [ "${REDIS_MODE}" = "kubernetes" ]; then
  REDIS_ARCHITECTURE="$(infra_output kubernetes_redis_architecture)"
  REDIS_REPLICA_COUNT="$(infra_output kubernetes_redis_replica_count)"
  REDIS_VALUES_FILE="${HELM_EVIDENCE_DIR}/redis-values.yaml"
  cat > "${REDIS_VALUES_FILE}" <<EOF
architecture: ${REDIS_ARCHITECTURE}
auth:
  enabled: false
master:
  persistence:
    enabled: false
  resources:
    requests:
      cpu: 100m
      memory: 512Mi
    limits:
      memory: 1Gi
replica:
  replicaCount: ${REDIS_REPLICA_COUNT}
  persistence:
    enabled: false
  resources:
    requests:
      cpu: 100m
      memory: 512Mi
    limits:
      memory: 1Gi
EOF
  printf '%s\n' 'helm upgrade --install ckc-redis bitnami/redis --namespace ckc-app --create-namespace -f redis-values.yaml' >> "${HELM_EVIDENCE_DIR}/commands.log"
  helm upgrade --install ckc-redis bitnami/redis --namespace ckc-app --create-namespace -f "${REDIS_VALUES_FILE}"
  kubectl wait -n ckc-app --for=condition=Ready pod -l app.kubernetes.io/instance=ckc-redis --timeout=15m
  REDIS_SERVICE="$(discover_service_name ckc-app app.kubernetes.io/instance=ckc-redis 6379 master redis)"
  REDIS_HOST="${REDIS_SERVICE}.ckc-app.svc.cluster.local"
else
  REDIS_HOST="$(infra_output elasticache_primary_endpoint)"
fi

python3 "${REPO_DIR}/demo/infra/shared/test-orchestration/flush-redis.py" \
  --host "${REDIS_HOST}"

ACCOUNT_ID="$(aws sts get-caller-identity --query Account --output text)"
REGISTRY="${ACCOUNT_ID}.dkr.ecr.${REGION}.amazonaws.com/ckc-load-lab-${IMAGE_ENVIRONMENT}"
RUNNER_PRIVATE_IP="$(get_runner_private_ip)"
REMOTE_WRITE_URL="http://${RUNNER_PRIVATE_IP}:8428/api/v1/write"
LOKI_WRITE_URL="http://${RUNNER_PRIVATE_IP}:3100/loki/api/v1/push"
AUDIT_TCP_HOST="${RUNNER_PRIVATE_IP}"

if [ "${DEDICATED_NODE_GROUPS}" = "true" ]; then
  deploy_cluster_autoscaler "${CLUSTER_AUTOSCALER_IMAGE}"
fi
deploy_kafka_exporter "${KAFKA_BOOTSTRAP}"
KEDA_VALUES_FILE="${HELM_EVIDENCE_DIR}/keda-values.yaml"
if [ "${DEDICATED_NODE_GROUPS}" = "true" ]; then
  cat > "${KEDA_VALUES_FILE}" <<EOF
nodeSelector:
  ckc.dev/role: support
EOF
else
  printf '%s\n' '{}' > "${KEDA_VALUES_FILE}"
fi
printf '%s\n' 'helm upgrade --install keda kedacore/keda --version 2.21.0 --namespace keda --create-namespace -f keda-values.yaml' >> "${HELM_EVIDENCE_DIR}/commands.log"
helm upgrade --install keda kedacore/keda --version 2.21.0 --namespace keda --create-namespace -f "${KEDA_VALUES_FILE}" --wait --timeout 10m

# Reuse the checkout lab's namespace-scoped workload state collector.
WORKLOAD_STATE_MANIFEST="${REPO_DIR}/demo/infra/internal-lab/assets/k8s/warmup-kafka-state.yaml"
if [ "${DEDICATED_NODE_GROUPS}" = "true" ]; then
  sed -e 's/ckc-perf/ckc-app/g' -e 's/ckc.dev\/role: controller/ckc.dev\/role: support/' "${WORKLOAD_STATE_MANIFEST}"
else
  sed -e 's/ckc-perf/ckc-app/g' -e '/^      nodeSelector:$/,+1d' "${WORKLOAD_STATE_MANIFEST}"
fi | kubectl apply -f -
kubectl -n ckc-app rollout status deployment/ckc-warmup-kafka-state --timeout=2m
deploy_observability_agent "${REMOTE_WRITE_URL}" "${LOKI_WRITE_URL}"


MSK_CLOUDWATCH_ENABLED=false
MSK_CLOUDWATCH_CLUSTER_NAME=""
ELASTICACHE_MEMBER_CLUSTERS="$(infra_output elasticache_member_clusters)"
if [ "${KAFKA_MODE}" = "msk" ]; then
  MSK_CLOUDWATCH_ENABLED=true
  MSK_CLOUDWATCH_CLUSTER_NAME="${CLUSTER_NAME}-msk"
  configure_aws_cloudwatch_exporter "${MSK_CLOUDWATCH_CLUSTER_NAME}" "${ELASTICACHE_MEMBER_CLUSTERS}"
else
  stop_aws_cloudwatch_exporter
fi

python3 - <<PY
import json
from pathlib import Path

context = {
    "environment": "${ENVIRONMENT}",
    "region": "${REGION}",
    "configuration_source": "experiment",
    "cluster_name": "${CLUSTER_NAME}",
    "kubeconfig_path": "${KUBECONFIG_PATH}",
    "kafka_mode": "${KAFKA_MODE}",
    "kafka_bootstrap": "${KAFKA_BOOTSTRAP}",
    "kafka_bootstrap_plaintext": "${KAFKA_BOOTSTRAP_PLAINTEXT:-${KAFKA_BOOTSTRAP}}",
    "kafka_bootstrap_tls": "${KAFKA_BOOTSTRAP_TLS:-${KAFKA_BOOTSTRAP}}",
    "kafka_topic_replication_factor": ${KAFKA_TOPIC_REPLICATION_FACTOR},
    "redis_mode": "${REDIS_MODE}",
    "redis_host": "${REDIS_HOST}",
    "registry": "${REGISTRY}",
    "warmup_kafka_image": (
        "${REGISTRY}/warmup-kafka@${WARMUP_KAFKA_IMAGE_DIGEST}"
        if "${WARMUP_KAFKA_IMAGE_DIGEST}" else None
    ),
    "prometheus_bridge_enabled": False,
    "remote_write_url": "${REMOTE_WRITE_URL}",
    "autoscaling_metrics_url": "http://${RUNNER_PRIVATE_IP}:8428",
    "audit_tcp_host": "${AUDIT_TCP_HOST}",
    "audit_tcp_port": 5170,
    "kafka_exporter_enabled": True,
    "application_node_selector": {"ckc.dev/role": "application"} if "${DEDICATED_NODE_GROUPS}" == "true" else None,
    "application_tolerations": ([{
        "key": "dedicated",
        "operator": "Equal",
        "value": "application",
        "effect": "NoSchedule",
    }] if "${DEDICATED_NODE_GROUPS}" == "true" else []),
    "support_node_selector": {"ckc.dev/role": "support"} if "${DEDICATED_NODE_GROUPS}" == "true" else None,
    "load_test_node_selector": {"ckc.dev/role": "support"} if "${DEDICATED_NODE_GROUPS}" == "true" else None,
    "msk_cloudwatch_enabled": "${MSK_CLOUDWATCH_ENABLED}" == "true",
    "msk_cloudwatch_cluster_name": "${MSK_CLOUDWATCH_CLUSTER_NAME}",
    "elasticache_member_clusters": json.loads('''${ELASTICACHE_MEMBER_CLUSTERS}'''),
    "environment_evidence": {
        "platform": "Amazon EKS",
        "provider": "AWS",
        "region": "${REGION}",
        "cluster_name": "${CLUSTER_NAME}",
        "kubernetes": {"version": "${KUBERNETES_VERSION}"},
        "worker_group": ({
            "desired_nodes": ${NODE_DESIRED_SIZE},
            "instance_types": json.loads('''${NODE_INSTANCE_TYPES}'''),
            "disk_gib": ${NODE_DISK_SIZE},
        } if "${DEDICATED_NODE_GROUPS}" != "true" else {}),
        "node_groups": json.loads('''${NODE_GROUPS}'''),
        "runner": {
            "instance_type": "${RUNNER_INSTANCE_TYPE}",
            "root_volume_gib": ${RUNNER_ROOT_VOLUME_SIZE},
            "host_roles": ["SSM agent", "orchestration", "artifact staging"],
            "container_runtime": "Docker",
        },
        "kafka": {
            "mode": "${KAFKA_MODE}",
            "transport": "${KAFKA_TRANSPORT}",
            "security_protocol": "PLAINTEXT",
            "brokers": ${KAFKA_BROKERS:-${MSK_BROKER_NODES:-0}},
            "kafka_version": "${MSK_KAFKA_VERSION:-}",
        "instance_type": "${MSK_BROKER_INSTANCE_TYPE:-}",
        "cluster_arn": "${MSK_CLUSTER_ARN:-}",
            "disk_gib": ${MSK_EBS_VOLUME_SIZE:-0},
        },
        "redis": {
            "mode": "${REDIS_MODE}",
            "node_type": "${ELASTICACHE_NODE_TYPE}",
            "engine_version": "${ELASTICACHE_ENGINE_VERSION}",
            "member_clusters": json.loads('''${ELASTICACHE_MEMBER_CLUSTERS}'''),
        },
        "observability": {
            "kubernetes": [
                {
                    "name": "Grafana Alloy",
                    "version": "1.5.1",
                    "role": "metrics and pod logs",
                    "replicas": 1,
                    "resources": {
                        "requests": {"cpu": "100m", "memory": "512Mi"},
                        "limits": {"cpu": "500m", "memory": "2Gi"},
                    },
                },
                {
                    "name": "Kafka exporter",
                    "version": "1.8.0",
                    "role": "Kafka offsets and consumer lag",
                    "replicas": 1,
                    "resources": {
                        "requests": {"cpu": "100m", "memory": "128Mi"},
                        "limits": {"cpu": "500m", "memory": "256Mi"},
                    },
                },
                *([{
                    "name": "Cluster Autoscaler",
                    "version": "${CLUSTER_AUTOSCALER_VERSION}",
                    "role": "application managed-node-group scaling",
                    "replicas": 1,
                    "resources": {
                        "requests": {"cpu": "100m", "memory": "300Mi"},
                        "limits": {"cpu": "500m", "memory": "600Mi"},
                    },
                }] if "${DEDICATED_NODE_GROUPS}" == "true" else []),
            ],
            "runner": [
                {"name": "VictoriaMetrics", "version": "1.102.1", "role": "metrics store"},
                {"name": "Loki", "version": "3.3.2", "role": "log store"},
                {"name": "Grafana", "version": "13.4.0", "role": "dashboards"},
                {"name": "Fluent Bit", "version": "4.2.3", "role": "audit stream"},
                {"name": "CloudWatch exporter", "version": "0.16.0", "role": "managed service metrics"},
                {"name": "vmagent", "version": "1.102.1", "role": "CloudWatch metrics relay"},
            ],
        },
    },
}
Path("${LAB_CONTEXT_PATH}").write_text(json.dumps(context, indent=2) + "\n", encoding="utf-8")
PY

echo "Lab is ready."
echo "  configuration=experiment"
echo "  test_definition=${TEST_DEFINITION_PATH}"
echo "  cluster_name=${CLUSTER_NAME}"
echo "  kafka_mode=${KAFKA_MODE}"
echo "  kafka_bootstrap=${KAFKA_BOOTSTRAP}"
echo "  redis_mode=${REDIS_MODE}"
echo "  redis_host=${REDIS_HOST}"
echo "  remote_write_url=${REMOTE_WRITE_URL}"
echo "  audit_tcp_host=${AUDIT_TCP_HOST}"
echo "  kafka_exporter_enabled=true"
echo "  msk_cloudwatch_enabled=${MSK_CLOUDWATCH_ENABLED}"
echo "  lab_context=${LAB_CONTEXT_PATH}"
