#!/usr/bin/env bash
set -euo pipefail

lab_root="${1:?missing lab root}"
worker_ip="${2:?missing worker address}"
link="${3:?missing worker link}"
if [[ "$(id -u)" -ne 0 ]] || ! grep -Fxq "LAB_ROOT=${lab_root}" /etc/ckc-lab/host.env; then
  echo "Run this helper as root on the bootstrapped checkout controller." >&2
  exit 1
fi
if [[ ! "${worker_ip}" =~ ^[0-9.]+$ || ! "${link}" =~ ^(lan|direct)$ ]]; then
  echo "A worker IPv4 address and a lan or direct link are required." >&2
  exit 1
fi

if [[ "${link}" == direct ]]; then
  network_file=/etc/rancher/k3s/config.yaml.d/20-ckc-lab-network.yaml
  restart_pending="${network_file}.restart-pending"
  route="$(ip -o route get "${worker_ip}")"
  if [[ " ${route} " == *" via "* ]]; then
    echo "The direct link to ${worker_ip} routes through a gateway. Check the controller lab address." >&2
    exit 1
  fi
  interface="$(awk '{for (field = 1; field <= NF; field++) if ($field == "dev") {print $(field + 1); exit}}' <<<"${route}")"
  if [[ ! "${interface}" =~ ^[A-Za-z0-9_.:-]+$ ]] || ! ip link show "${interface}" >/dev/null 2>&1; then
    echo "Could not resolve the Flannel interface for ${worker_ip}." >&2
    exit 1
  fi
  install -d -m 0755 "$(dirname "${network_file}")"
  temporary="$(mktemp "${network_file}.XXXXXX")"
  trap 'unlink "${temporary}" 2>/dev/null || true' EXIT
  printf 'flannel-iface: %s\n' "${interface}" > "${temporary}"
  if ! cmp -s "${temporary}" "${network_file}"; then
    touch "${restart_pending}"
    chmod 0644 "${temporary}"
    mv -T "${temporary}" "${network_file}"
  fi
  if [[ -f "${restart_pending}" ]]; then
    echo "Restarting k3s.service with Flannel on ${interface}."
    systemctl restart k3s.service
    unlink "${restart_pending}"
  fi
fi

chrony_config=/etc/chrony/chrony.conf
if ! grep -Fxq "allow ${worker_ip}" "${chrony_config}"; then
  printf '\nallow %s\n' "${worker_ip}" >> "${chrony_config}"
fi
systemctl restart chrony.service
