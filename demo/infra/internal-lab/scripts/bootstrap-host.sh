#!/usr/bin/env bash

set -euo pipefail

if [[ "$(id -u)" -ne 0 ]]; then
  echo "Run bootstrap-host.sh through sudo or as root." >&2
  exit 1
fi

RUNTIME_USER=""
LAB_ROOT=""
NODE_IP=""
AUTHORIZED_KEY_FILES=()
PERFORMANCE_CPU_KHZ=""
NODE_ROLE="server"
NODE_NAME=""
SERVER_ADDRESS=""
K3S_TOKEN_FILE=""
K3S_VERSION=""
NETWORK_PEER_ADDRESS=""
CHRONY_CLIENT_ADDRESS=""
CHECKOUT_CONTROLLER=0
CHECKOUT_WORKER=0

while [[ $# -gt 0 ]]; do
  case "$1" in
    --runtime-user) RUNTIME_USER="${2:?--runtime-user requires a value}"; shift 2 ;;
    --lab-root) LAB_ROOT="${2:?--lab-root requires a value}"; shift 2 ;;
    --node-ip) NODE_IP="${2:?--node-ip requires a value}"; shift 2 ;;
    --authorized-key-file) AUTHORIZED_KEY_FILES+=("${2:?--authorized-key-file requires a value}"); shift 2 ;;
    --performance-cpu-khz) PERFORMANCE_CPU_KHZ="${2:?--performance-cpu-khz requires a value}"; shift 2 ;;
    --node-role) NODE_ROLE="${2:?--node-role requires a value}"; shift 2 ;;
    --node-name) NODE_NAME="${2:?--node-name requires a value}"; shift 2 ;;
    --server-address) SERVER_ADDRESS="${2:?--server-address requires a value}"; shift 2 ;;
    --k3s-token-file) K3S_TOKEN_FILE="${2:?--k3s-token-file requires a value}"; shift 2 ;;
    --k3s-version) K3S_VERSION="${2:?--k3s-version requires a value}"; shift 2 ;;
    --network-peer-address) NETWORK_PEER_ADDRESS="${2:?--network-peer-address requires a value}"; shift 2 ;;
    --chrony-client-address) CHRONY_CLIENT_ADDRESS="${2:?--chrony-client-address requires a value}"; shift 2 ;;
    --checkout-controller) CHECKOUT_CONTROLLER=1; shift ;;
    --checkout-worker) CHECKOUT_WORKER=1; shift ;;
    *) echo "Unknown argument: $1" >&2; exit 1 ;;
  esac
done

if [[ ! "${RUNTIME_USER}" =~ ^[a-z_][a-z0-9_-]*[$]?$ ]]; then
  echo "Invalid runtime user: ${RUNTIME_USER}" >&2
  exit 1
fi
if [[ "${LAB_ROOT}" != /* || "${LAB_ROOT}" == "/" || ! "${LAB_ROOT}" =~ ^/[A-Za-z0-9._/-]+$ ]]; then
  echo "Lab root must be a non-root absolute path: ${LAB_ROOT}" >&2
  exit 1
fi
if [[ ! "${NODE_IP}" =~ ^[A-Za-z0-9._:-]+$ ]]; then
  echo "Invalid node address: ${NODE_IP}" >&2
  exit 1
fi
if [[ -z "${PERFORMANCE_CPU_KHZ}" ]]; then
  PERFORMANCE_CPU_KHZ=0
  if [[ "${NODE_ROLE}" == "agent" ]]; then
    PERFORMANCE_CPU_KHZ=2000000
  fi
fi
if [[ ! "${PERFORMANCE_CPU_KHZ}" =~ ^[0-9]+$ ]]; then
  echo "Performance CPU frequency must be a non-negative integer in kHz: ${PERFORMANCE_CPU_KHZ}" >&2
  exit 1
fi
if [[ "${NODE_ROLE}" != "server" && "${NODE_ROLE}" != "agent" ]]; then
  echo "Node role must be server or agent: ${NODE_ROLE}" >&2
  exit 1
fi
if [[ ! "${NODE_NAME}" =~ ^[a-z0-9]([a-z0-9.-]*[a-z0-9])?$ ]]; then
  echo "Invalid node name: ${NODE_NAME}" >&2
  exit 1
fi
if [[ ! "${SERVER_ADDRESS}" =~ ^[A-Za-z0-9._:-]+$ ]]; then
  echo "Invalid k3s server address: ${SERVER_ADDRESS}" >&2
  exit 1
fi
if [[ -n "${NETWORK_PEER_ADDRESS}" && ! "${NETWORK_PEER_ADDRESS}" =~ ^[A-Za-z0-9._:-]+$ ]]; then
  echo "Invalid network peer address: ${NETWORK_PEER_ADDRESS}" >&2
  exit 1
fi
CHRONY_CLIENT_ADDRESS="${CHRONY_CLIENT_ADDRESS:-${NETWORK_PEER_ADDRESS}}"
if [[ -n "${CHRONY_CLIENT_ADDRESS}" && ! "${CHRONY_CLIENT_ADDRESS}" =~ ^[A-Za-z0-9._:-]+$ ]]; then
  echo "Invalid chrony client address: ${CHRONY_CLIENT_ADDRESS}" >&2
  exit 1
fi
if [[ "${NODE_ROLE}" == "agent" && ! -s "${K3S_TOKEN_FILE}" ]]; then
  echo "A readable k3s token file is required for an agent node." >&2
  exit 1
fi
if [[ "${CHECKOUT_CONTROLLER}" -eq 1 ]]; then
  if [[ "${NODE_ROLE}" != "server" || "${RUNTIME_USER}" == "root" ]] || ! id "${RUNTIME_USER}" >/dev/null 2>&1; then
    echo "A checkout controller needs an existing non-root operator account." >&2
    exit 1
  fi
  if [[ -f /etc/ckc-lab/host.env ]] && ! grep -Fxq "LAB_ROOT=${LAB_ROOT}" /etc/ckc-lab/host.env; then
    echo "This host already has an internal lab with a different state directory." >&2
    exit 1
  fi
elif [[ "${CHECKOUT_WORKER}" -eq 1 ]]; then
  if [[ "${NODE_ROLE}" != "agent" ]] || ! id "${RUNTIME_USER}" >/dev/null 2>&1; then
    echo "A checkout worker needs an existing SSH account and the k3s agent role." >&2
    exit 1
  fi
  if [[ ! "${K3S_VERSION}" =~ ^v[0-9]+\.[0-9]+\.[0-9]+(-[A-Za-z0-9.-]+)?\+k3s[0-9]+$ ]]; then
    echo "An exact controller k3s release is required for a checkout worker." >&2
    exit 1
  fi
  if systemctl cat k3s-agent.service >/dev/null 2>&1 &&
     ! { grep -Fxq "CHECKOUT_WORKER_SERVER=${SERVER_ADDRESS}" /etc/ckc-lab/host.env &&
         grep -Fxq "CHECKOUT_WORKER_NODE=${NODE_NAME}" /etc/ckc-lab/host.env; }; then
    echo "This host already runs an agent for a different lab. Use an unconfigured Ubuntu worker." >&2
    exit 1
  fi
elif [[ "${#AUTHORIZED_KEY_FILES[@]}" -eq 0 ]]; then
  echo "At least one --authorized-key-file is required." >&2
  exit 1
fi
for authorized_key_file in "${AUTHORIZED_KEY_FILES[@]}"; do
  if [[ ! -s "${authorized_key_file}" ]]; then
    echo "SSH public key was not found: ${authorized_key_file}" >&2
    exit 1
  fi
done
if [[ ! -r /etc/os-release ]]; then
  echo "Ubuntu host detection failed: /etc/os-release is missing." >&2
  exit 1
fi
# shellcheck disable=SC1091
source /etc/os-release
if [[ "${ID:-}" != "ubuntu" ]]; then
  echo "Internal-lab bootstrap currently supports Ubuntu; detected ${ID:-unknown}." >&2
  exit 1
fi
if [[ "${NODE_ROLE}" == "agent" ]] && systemctl cat k3s.service >/dev/null 2>&1; then
  echo "This host is already configured as a k3s server; uninstall it before configuring an agent." >&2
  exit 1
fi

export DEBIAN_FRONTEND=noninteractive
apt-get update
apt-get install -y \
  ca-certificates curl ethtool gnupg iproute2 iptables lsb-release \
  linux-tools-common linux-tools-generic chrony

if [[ "${NODE_ROLE}" == "server" ]]; then
  if ! command -v helm >/dev/null 2>&1; then
    HELM_VERSION="v3.21.0"
    HELM_ARCHIVE="helm-${HELM_VERSION}-linux-amd64.tar.gz"
    HELM_TMP_DIR="$(mktemp -d)"
    curl -fsSL "https://get.helm.sh/${HELM_ARCHIVE}" -o "${HELM_TMP_DIR}/${HELM_ARCHIVE}"
    tar -xzf "${HELM_TMP_DIR}/${HELM_ARCHIVE}" -C "${HELM_TMP_DIR}"
    install -m 0755 "${HELM_TMP_DIR}/linux-amd64/helm" /usr/local/bin/helm
    rm -rf "${HELM_TMP_DIR}"
  fi
  apt-get install -y acl openjdk-21-jdk-headless python3-yaml rsync tcpdump tshark libcap2-bin
fi

if [[ "${NODE_ROLE}" == "server" ]] && ! command -v docker >/dev/null 2>&1; then
  install -m 0755 -d /etc/apt/keyrings
  curl -fsSL https://download.docker.com/linux/ubuntu/gpg -o /etc/apt/keyrings/docker.asc
  chmod a+r /etc/apt/keyrings/docker.asc
  echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.asc] https://download.docker.com/linux/ubuntu ${VERSION_CODENAME} stable" \
    > /etc/apt/sources.list.d/docker.list
  apt-get update
  apt-get install -y docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin
fi
if [[ "${CHECKOUT_CONTROLLER}" -eq 0 && "${CHECKOUT_WORKER}" -eq 0 ]]; then
  apt-get install -y openssh-server
  systemctl enable --now ssh
fi
if [[ "${NODE_ROLE}" == "server" ]]; then
  systemctl enable --now docker
fi
if [[ "${CHECKOUT_CONTROLLER}" -eq 1 ]]; then
  python3 "$(dirname -- "${BASH_SOURCE[0]}")/configure-registry.py" "${NODE_IP}:5000"
elif [[ "${CHECKOUT_WORKER}" -eq 1 ]]; then
  apt-get install -y python3-yaml
  python3 "$(dirname -- "${BASH_SOURCE[0]}")/configure-registry.py" "${SERVER_ADDRESS}:5000" --agent
fi

# E2E evidence compares a Kafka record timestamp created on the controller with
# a terminal audit timestamp created by the application node. k3s does not
# synchronize host clocks, so use one local clock hierarchy for split labs.
CHRONY_CONFIG=/etc/chrony/chrony.conf
if [[ "${NODE_ROLE}" == "server" ]]; then
  cat > "${CHRONY_CONFIG}" <<EOF
# Managed by CKC internal-lab bootstrap.
driftfile /var/lib/chrony/chrony.drift
pool ntp.ubuntu.com iburst maxsources 4
makestep 0.1 3
rtcsync
logdir /var/log/chrony
EOF
  if [[ -n "${CHRONY_CLIENT_ADDRESS}" ]]; then
    printf 'allow %s\n' "${CHRONY_CLIENT_ADDRESS}" >> "${CHRONY_CONFIG}"
  fi
else
  cat > "${CHRONY_CONFIG}" <<EOF
# Managed by CKC internal-lab bootstrap.
driftfile /var/lib/chrony/chrony.drift
server ${SERVER_ADDRESS} iburst prefer
makestep 0.1 3
rtcsync
logdir /var/log/chrony
EOF
fi
chmod 0644 "${CHRONY_CONFIG}"
systemctl disable --now systemd-timesyncd >/dev/null 2>&1 || true
systemctl enable --now chrony
systemctl restart chrony

if ! id "${RUNTIME_USER}" >/dev/null 2>&1; then
  useradd --system --create-home --home-dir "/var/lib/${RUNTIME_USER}" --shell /bin/bash "${RUNTIME_USER}"
fi
if [[ "${NODE_ROLE}" == "server" ]]; then
  usermod -aG docker "${RUNTIME_USER}"
fi
RUNTIME_HOME="$(getent passwd "${RUNTIME_USER}" | cut -d: -f6)"
RUNTIME_GROUP="$(id -gn "${RUNTIME_USER}")"

if [[ "${CHECKOUT_CONTROLLER}" -eq 0 && "${CHECKOUT_WORKER}" -eq 0 ]]; then
  install -d -m 0700 -o "${RUNTIME_USER}" -g "${RUNTIME_GROUP}" "${RUNTIME_HOME}/.ssh"
  touch "${RUNTIME_HOME}/.ssh/authorized_keys"
  for authorized_key_file in "${AUTHORIZED_KEY_FILES[@]}"; do
    while IFS= read -r authorized_key; do
      [[ -z "${authorized_key}" ]] && continue
      if ! grep -qxF "${authorized_key}" "${RUNTIME_HOME}/.ssh/authorized_keys"; then
        printf '%s\n' "${authorized_key}" >> "${RUNTIME_HOME}/.ssh/authorized_keys"
      fi
    done < "${authorized_key_file}"
  done
  chown "${RUNTIME_USER}:${RUNTIME_GROUP}" "${RUNTIME_HOME}/.ssh/authorized_keys"
  chmod 0600 "${RUNTIME_HOME}/.ssh/authorized_keys"
fi
if [[ "${CHECKOUT_CONTROLLER}" -eq 1 ]]; then
  loginctl enable-linger "${RUNTIME_USER}"
elif [[ "${CHECKOUT_WORKER}" -eq 0 ]]; then
  loginctl enable-linger "${RUNTIME_USER}" >/dev/null 2>&1 || true
fi

K3S_NETWORK_CONFIG=/etc/rancher/k3s/config.yaml.d/20-ckc-lab-network.yaml
K3S_NETWORK_CONFIG_CHANGED=false
FLANNEL_INTERFACE=""
if [[ -n "${NETWORK_PEER_ADDRESS}" ]]; then
  route="$(ip -o route get "${NETWORK_PEER_ADDRESS}" 2>/dev/null | head -n 1)"
  if [[ "${CHECKOUT_WORKER}" -eq 1 && " ${route} " == *" via "* ]]; then
    echo "The direct link to ${NETWORK_PEER_ADDRESS} routes through a gateway. Check the worker lab addresses." >&2
    exit 1
  fi
  FLANNEL_INTERFACE="$(awk '{for (field = 1; field <= NF; field++) if ($field == "dev") {print $(field + 1); exit}}' <<<"${route}")"
  if [[ -z "${FLANNEL_INTERFACE}" || ! "${FLANNEL_INTERFACE}" =~ ^[A-Za-z0-9_.:-]+$ ]] || ! ip link show "${FLANNEL_INTERFACE}" >/dev/null 2>&1; then
    echo "Unable to resolve the network interface used to reach ${NETWORK_PEER_ADDRESS}." >&2
    exit 1
  fi
  install -d -m 0755 "$(dirname "${K3S_NETWORK_CONFIG}")"
  temporary_network_config="$(mktemp "${K3S_NETWORK_CONFIG}.XXXXXX")"
  printf 'flannel-iface: %s\n' "${FLANNEL_INTERFACE}" > "${temporary_network_config}"
  chmod 0644 "${temporary_network_config}"
  if [[ ! -f "${K3S_NETWORK_CONFIG}" ]] || ! cmp -s "${temporary_network_config}" "${K3S_NETWORK_CONFIG}"; then
    mv "${temporary_network_config}" "${K3S_NETWORK_CONFIG}"
    K3S_NETWORK_CONFIG_CHANGED=true
  else
    rm -f "${temporary_network_config}"
  fi
elif [[ -f "${K3S_NETWORK_CONFIG}" ]]; then
  rm -f "${K3S_NETWORK_CONFIG}"
  K3S_NETWORK_CONFIG_CHANGED=true
fi

if [[ "${NODE_ROLE}" == "server" ]]; then
  if systemctl cat k3s-agent.service >/dev/null 2>&1; then
    echo "This host is already configured as a k3s agent; uninstall it before configuring a server." >&2
    exit 1
  fi
  K3S_JUST_INSTALLED=false
  if ! systemctl cat k3s.service >/dev/null 2>&1; then
    curl -sfL https://get.k3s.io | INSTALL_K3S_EXEC="server --disable traefik --disable servicelb --disable local-storage --disable metrics-server --write-kubeconfig-mode 600 --node-ip ${NODE_IP} --advertise-address ${NODE_IP} --node-name ${NODE_NAME} --node-label ckc.dev/role=controller" sh -
    K3S_JUST_INSTALLED=true
  elif [[ "${K3S_NETWORK_CONFIG_CHANGED}" == "true" ]]; then
    systemctl enable k3s
    systemctl restart k3s
  else
    systemctl enable --now k3s
  fi
  timeout 120 bash -c 'until k3s kubectl get node "$1" >/dev/null 2>&1; do sleep 2; done' _ "${NODE_NAME}"
  k3s kubectl label node "${NODE_NAME}" ckc.dev/role=controller --overwrite
  # On a fresh host k3s reads the registry config during its initial start.
  if [[ "${CHECKOUT_CONTROLLER}" -eq 1 && "${K3S_JUST_INSTALLED}" == true &&
        -f /etc/rancher/k3s/.registries.yaml.ckc-restart-pending ]]; then
    unlink /etc/rancher/k3s/.registries.yaml.ckc-restart-pending
  fi
fi

swapoff -a || true
if [[ -f /swap.img ]]; then
  sed -i '/^[[:space:]]*\/swap.img[[:space:]]/ s/^/# disabled for internal lab: /' /etc/fstab
fi

if [[ "${CHECKOUT_WORKER}" -eq 0 ]]; then
  install -d -m 0755 -o "${RUNTIME_USER}" -g "${RUNTIME_GROUP}" "${LAB_ROOT}"
  directories=(config docker grafana helpers load-test-runtime results state thread-stats)
  if [[ "${CHECKOUT_CONTROLLER}" -eq 0 ]]; then
    directories+=(k8s notify)
  fi
  for directory in "${directories[@]}"; do
    install -d -m 0755 -o "${RUNTIME_USER}" -g "${RUNTIME_GROUP}" "${LAB_ROOT}/${directory}"
  done
fi
if [[ "${NODE_ROLE}" == "server" ]]; then
  install -d -m 0755 -o 65534 -g 65534 "${LAB_ROOT}/prometheus"
  install -d -m 0755 -o 10001 -g 10001 "${LAB_ROOT}/loki"
  if [[ "${CHECKOUT_CONTROLLER}" -eq 1 ]]; then
    install -m 0600 -o "${RUNTIME_USER}" -g "${RUNTIME_GROUP}" /etc/rancher/k3s/k3s.yaml "${LAB_ROOT}/config/kubeconfig"
  else
    install -d -m 0700 -o "${RUNTIME_USER}" -g "${RUNTIME_GROUP}" "${RUNTIME_HOME}/.kube"
    sed "s#https://127.0.0.1:6443#https://${NODE_IP}:6443#" /etc/rancher/k3s/k3s.yaml > "${RUNTIME_HOME}/.kube/config"
    chown "${RUNTIME_USER}:${RUNTIME_GROUP}" "${RUNTIME_HOME}/.kube/config"
    chmod 0600 "${RUNTIME_HOME}/.kube/config"
  fi
  timeout 120 bash -c 'until test -s /var/lib/rancher/k3s/server/node-token; do sleep 2; done'
  install -m 0600 -o "${RUNTIME_USER}" -g "${RUNTIME_GROUP}" /var/lib/rancher/k3s/server/node-token "${LAB_ROOT}/config/k3s-join-token"
  if [[ "${CHECKOUT_CONTROLLER}" -eq 0 && ! -f "${RUNTIME_HOME}/.ssh/id_ed25519" ]]; then
    runuser -u "${RUNTIME_USER}" -- ssh-keygen -q -t ed25519 -N '' -f "${RUNTIME_HOME}/.ssh/id_ed25519"
  fi
fi

install -d -m 0755 /etc/ckc-lab /usr/local/libexec/ckc-lab
host_config="$(mktemp /etc/ckc-lab/host.env.XXXXXXXX)"
cat > "${host_config}" <<EOF
LAB_ROOT=${LAB_ROOT}
PERFORMANCE_CPU_KHZ=${PERFORMANCE_CPU_KHZ}
NODE_ROLE=${NODE_ROLE}
FLANNEL_INTERFACE=${FLANNEL_INTERFACE}
EOF
if [[ "${CHECKOUT_WORKER}" -eq 1 ]]; then
  printf 'CHECKOUT_WORKER_SERVER=%s\nCHECKOUT_WORKER_NODE=%s\n' "${SERVER_ADDRESS}" "${NODE_NAME}" >> "${host_config}"
fi
chmod 0644 "${host_config}"
mv -T "${host_config}" /etc/ckc-lab/host.env
if [[ "${CHECKOUT_CONTROLLER}" -eq 0 && "${CHECKOUT_WORKER}" -eq 0 ]]; then
  cat > /usr/local/libexec/ckc-lab/import-k3s-images <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
# shellcheck disable=SC1091
source /etc/ckc-lab/host.env
image_names=(
  docker.io/ckc-perf/demo:latest
  docker.io/ckc-perf/demo-stubs:latest
  docker.io/ckc-perf/load-test:latest
  docker.io/ckc-perf/kafka-network-exporter:latest
  docker.io/ckc-perf/warmup-kafka:latest
)

if [[ "$#" -eq 1 && "$1" == "--check" ]]; then
  available_images="$(k3s ctr --namespace k8s.io images ls -q)"
  for image_name in "${image_names[@]}"; do
    if ! grep -Fx -- "${image_name}" <<<"${available_images}" >/dev/null; then
      echo "K3s image is missing: ${image_name}" >&2
      exit 1
    fi
  done
  exit 0
fi
if [[ "$#" -ne 0 ]]; then
  echo "Usage: $0 [--check]" >&2
  exit 2
fi
archive="${LAB_ROOT}/state/images/ckc-lab-images.tar"
if [[ ! -f "${archive}" ]]; then
  echo "Image archive was not found: ${archive}" >&2
  exit 1
fi
# kubelet reads the CRI image store from the k8s.io namespace.  Importing into
# ctr's default namespace leaves the archive invisible to workload pods.
k3s ctr --namespace k8s.io images import "${archive}"
EOF
chmod 0755 /usr/local/libexec/ckc-lab/import-k3s-images
fi
cat > /usr/local/libexec/ckc-lab/cpu-policy-wait.sh <<'EOF'
# Linux CPUFreq applies limit changes asynchronously.
wait_for_cpu_policy() {
  local policy="$1" minimum="$2" maximum="$3" governor="$4"
  local actual_min actual_max actual_governor attempt
  for ((attempt = 0; attempt <= 40; attempt++)); do
    actual_min="$(<"${policy}/scaling_min_freq")"
    actual_max="$(<"${policy}/scaling_max_freq")"
    actual_governor="$(<"${policy}/scaling_governor")"
    if [[ "${actual_min}" == "${minimum}" && "${actual_max}" == "${maximum}" && "${actual_governor}" == "${governor}" ]]; then
      return 0
    fi
    if (( attempt < 40 )); then sleep 0.05; fi
  done
  echo "CPU policy ${policy}: expected min=${minimum}, max=${maximum}, governor=${governor}; read min=${actual_min}, max=${actual_max}, governor=${actual_governor}." >&2
  return 1
}
EOF
chmod 0644 /usr/local/libexec/ckc-lab/cpu-policy-wait.sh
cat > /usr/local/libexec/ckc-lab/cpu-performance-acquire <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
if [[ "$#" -ne 0 ]]; then
  echo "cpu-performance-acquire does not accept arguments." >&2
  exit 2
fi
# shellcheck disable=SC1091
source /etc/ckc-lab/host.env
# shellcheck disable=SC1091
source /usr/local/libexec/ckc-lab/cpu-policy-wait.sh
STATE_DIR=/run/ckc-lab
STATE_FILE=${STATE_DIR}/cpu-policy.snapshot
LOCK_FILE=${STATE_DIR}/cpu-policy.lock
install -d -m 0755 -o root -g root "${STATE_DIR}"
exec 9>"${LOCK_FILE}"
flock -x 9
if [[ -e "${STATE_FILE}" ]]; then
  echo "A CKC CPU performance lease is already active." >&2
  exit 1
fi
if [[ "${PERFORMANCE_CPU_KHZ}" -eq 0 ]]; then
  exit 0
fi
policies=(/sys/devices/system/cpu/cpufreq/policy*)
if [[ ! -e "${policies[0]}" ]]; then
  echo "CPU frequency policies are unavailable on this host." >&2
  exit 1
fi
temporary="${STATE_FILE}.tmp"
: > "${temporary}"
for policy in "${policies[@]}"; do
  minimum="$(<"${policy}/scaling_min_freq")"
  maximum="$(<"${policy}/scaling_max_freq")"
  governor="$(<"${policy}/scaling_governor")"
  hardware_minimum="$(<"${policy}/cpuinfo_min_freq")"
  hardware_maximum="$(<"${policy}/cpuinfo_max_freq")"
  if (( PERFORMANCE_CPU_KHZ < hardware_minimum || PERFORMANCE_CPU_KHZ > hardware_maximum )); then
    rm -f "${temporary}"
    echo "Requested ${PERFORMANCE_CPU_KHZ} kHz is outside ${policy} hardware range ${hardware_minimum}-${hardware_maximum}." >&2
    exit 1
  fi
  printf '%s|%s|%s|%s\n' "${policy}" "${minimum}" "${maximum}" "${governor}" >> "${temporary}"
done
mv "${temporary}" "${STATE_FILE}"
restore_on_error() {
  flock -u 9
  /usr/local/libexec/ckc-lab/cpu-performance-release || true
}
trap restore_on_error ERR
for policy in "${policies[@]}"; do
  printf '%s\n' performance > "${policy}/scaling_governor"
  hardware_minimum="$(<"${policy}/cpuinfo_min_freq")"
  printf '%s\n' "${hardware_minimum}" > "${policy}/scaling_min_freq"
  printf '%s\n' "${PERFORMANCE_CPU_KHZ}" > "${policy}/scaling_max_freq"
  printf '%s\n' "${PERFORMANCE_CPU_KHZ}" > "${policy}/scaling_min_freq"
  wait_for_cpu_policy "${policy}" "${PERFORMANCE_CPU_KHZ}" "${PERFORMANCE_CPU_KHZ}" performance
done
trap - ERR
echo "CKC CPU performance lease acquired at ${PERFORMANCE_CPU_KHZ} kHz."
EOF
chmod 0755 /usr/local/libexec/ckc-lab/cpu-performance-acquire
cat > /usr/local/libexec/ckc-lab/cpu-performance-release <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
if [[ "$#" -ne 0 ]]; then
  echo "cpu-performance-release does not accept arguments." >&2
  exit 2
fi
# shellcheck disable=SC1091
source /usr/local/libexec/ckc-lab/cpu-policy-wait.sh
STATE_DIR=/run/ckc-lab
STATE_FILE=${STATE_DIR}/cpu-policy.snapshot
LOCK_FILE=${STATE_DIR}/cpu-policy.lock
install -d -m 0755 -o root -g root "${STATE_DIR}"
exec 9>"${LOCK_FILE}"
flock -x 9
if [[ ! -e "${STATE_FILE}" ]]; then
  exit 0
fi
if grep -qxE 'disabled|unavailable' "${STATE_FILE}"; then
  rm -f "${STATE_FILE}"
  exit 0
fi
while IFS='|' read -r policy minimum maximum governor; do
  if [[ ! -d "${policy}" ]]; then
    echo "Cannot restore CPU policy: ${policy} is missing." >&2
    exit 1
  fi
  hardware_maximum="$(<"${policy}/cpuinfo_max_freq")"
  printf '%s\n' "${hardware_maximum}" > "${policy}/scaling_max_freq"
  printf '%s\n' "${minimum}" > "${policy}/scaling_min_freq"
  printf '%s\n' "${maximum}" > "${policy}/scaling_max_freq"
  printf '%s\n' "${governor}" > "${policy}/scaling_governor"
  wait_for_cpu_policy "${policy}" "${minimum}" "${maximum}" "${governor}"
done < "${STATE_FILE}"
rm -f "${STATE_FILE}"
echo "CKC CPU performance lease released and the previous policy restored."
EOF
chmod 0755 /usr/local/libexec/ckc-lab/cpu-performance-release
CPU_SUDO_COMMANDS=""
if [[ "${NODE_ROLE}" == "server" ]]; then
  CPU_SUDO_COMMANDS=', /usr/local/libexec/ckc-lab/cpu-performance-acquire "", /usr/local/libexec/ckc-lab/cpu-performance-release ""'
fi
if [[ "${CHECKOUT_CONTROLLER}" -eq 1 ]]; then
  cat > /etc/sudoers.d/ckc-lab <<EOF
${RUNTIME_USER} ALL=(root) NOPASSWD: /usr/local/libexec/ckc-lab/cpu-performance-acquire "", /usr/local/libexec/ckc-lab/cpu-performance-release ""
EOF
elif [[ "${CHECKOUT_WORKER}" -eq 0 ]]; then
  cat > /etc/sudoers.d/ckc-lab <<EOF
${RUNTIME_USER} ALL=(root) NOPASSWD: /usr/local/libexec/ckc-lab/import-k3s-images "", /usr/local/libexec/ckc-lab/import-k3s-images --check${CPU_SUDO_COMMANDS}
EOF
fi
if [[ "${CHECKOUT_WORKER}" -eq 0 ]]; then
  chmod 0440 /etc/sudoers.d/ckc-lab
  visudo -cf /etc/sudoers.d/ckc-lab >/dev/null
fi

if [[ "${NODE_ROLE}" == "server" ]]; then
  setcap cap_net_admin,cap_net_raw=eip "$(command -v tcpdump)"
else
  if systemctl cat k3s-agent.service >/dev/null 2>&1; then
    systemctl stop k3s-agent.service
  fi
  cat > /etc/systemd/system/ckc-worker-cpu.service <<'EOF'
[Unit]
Description=CKC dedicated worker CPU policy
After=systemd-modules-load.service

[Service]
Type=oneshot
ExecStart=/usr/local/libexec/ckc-lab/cpu-performance-acquire
ExecStopPost=/usr/local/libexec/ckc-lab/cpu-performance-release
RemainAfterExit=yes

[Install]
WantedBy=multi-user.target
EOF
  install -d -m 0755 /etc/systemd/system/k3s-agent.service.d
  cat > /etc/systemd/system/k3s-agent.service.d/20-ckc-worker-cpu.conf <<'EOF'
[Unit]
BindsTo=ckc-worker-cpu.service
After=ckc-worker-cpu.service
EOF
  systemctl daemon-reload
  systemctl enable ckc-worker-cpu.service
  systemctl restart ckc-worker-cpu.service
  installed_k3s_version=""
  installer_version=()
  if [[ -n "${K3S_VERSION}" ]]; then
    installed_k3s_version="$(k3s --version 2>/dev/null | awk 'NR == 1 { print $3 }' || true)"
    installer_version+=("INSTALL_K3S_VERSION=${K3S_VERSION}")
  fi
  if ! systemctl cat k3s-agent.service >/dev/null 2>&1 || [[ "${installed_k3s_version}" != "${K3S_VERSION}" ]]; then
    curl -sfL https://get.k3s.io | \
      K3S_URL="https://${SERVER_ADDRESS}:6443" K3S_TOKEN="$(<"${K3S_TOKEN_FILE}")" \
      INSTALL_K3S_EXEC="agent --node-ip ${NODE_IP} --node-name ${NODE_NAME} --node-label ckc.dev/role=application" \
      env "${installer_version[@]}" sh -
  else
    systemctl enable --now k3s-agent.service
  fi
  if [[ "${CHECKOUT_WORKER}" -eq 1 && -f /etc/rancher/k3s/.registries.yaml.ckc-restart-pending ]]; then
    unlink /etc/rancher/k3s/.registries.yaml.ckc-restart-pending
  fi
fi

echo "Internal-lab host bootstrap is complete."
echo "  runtime_user=${RUNTIME_USER}"
echo "  runtime_home=${RUNTIME_HOME}"
echo "  lab_root=${LAB_ROOT}"
echo "  node_ip=${NODE_IP}"
echo "  node_role=${NODE_ROLE}"
