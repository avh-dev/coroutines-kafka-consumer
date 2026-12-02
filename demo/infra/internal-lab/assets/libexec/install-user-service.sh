#!/usr/bin/env bash

set -euo pipefail

LAB_ROOT="${LAB_ROOT:-/opt/ckc-lab}"
LAB_KUBECONFIG="%h/.kube/config"
EXPERIMENT_SERVICE="${LAB_ROOT}/libexec/experiment-service.py"
if [[ -f "${LAB_ROOT}/config/kubeconfig" ]]; then
  LAB_KUBECONFIG="${LAB_ROOT}/config/kubeconfig"
  EXPERIMENT_SERVICE="${LAB_ROOT}/state/experiment/experiment-service.py"
fi
TEMPLATE="${LAB_ROOT}/systemd/ckc-experiment.service.in"
UNIT_DIR="${HOME}/.config/systemd/user"
UNIT_PATH="${UNIT_DIR}/ckc-experiment.service"
TELEGRAM_SERVICE_TEMPLATE="${LAB_ROOT}/systemd/ckc-telegram-dispatch.service.in"
TELEGRAM_TIMER_TEMPLATE="${LAB_ROOT}/systemd/ckc-telegram-dispatch.timer.in"
TELEGRAM_SERVICE_PATH="${UNIT_DIR}/ckc-telegram-dispatch.service"
TELEGRAM_TIMER_PATH="${UNIT_DIR}/ckc-telegram-dispatch.timer"

for required_template in "${TEMPLATE}" "${TELEGRAM_SERVICE_TEMPLATE}" "${TELEGRAM_TIMER_TEMPLATE}"; do
  if [[ ! -f "${required_template}" ]]; then
    echo "Managed user service template is missing: ${required_template}" >&2
    exit 1
  fi
done

mkdir -p "${UNIT_DIR}" "${LAB_ROOT}/logs" "${LAB_ROOT}/state/experiment" "${LAB_ROOT}/state/notifications/telegram"
if [[ -f "${LAB_ROOT}/config/kubeconfig" ]]; then
  # Install the queue service and its startup checks outside the mutable checkout.
  SERVICE_DIR="$(dirname "${EXPERIMENT_SERVICE}")"
  for module in checkout_git experiment_progress; do
    install -m 0644 "${LAB_ROOT}/helpers/${module}.py" "${SERVICE_DIR}/${module}.py.tmp"
    mv -T "${SERVICE_DIR}/${module}.py.tmp" "${SERVICE_DIR}/${module}.py"
  done
  install -m 0755 "${LAB_ROOT}/libexec/experiment-service.py" "${EXPERIMENT_SERVICE}.tmp"
  mv -T "${EXPERIMENT_SERVICE}.tmp" "${EXPERIMENT_SERVICE}"
fi
sed -e "s#@LAB_ROOT@#${LAB_ROOT}#g" -e "s#@KUBECONFIG@#${LAB_KUBECONFIG}#g" \
  -e "s#@EXPERIMENT_SERVICE@#${EXPERIMENT_SERVICE}#g" "${TEMPLATE}" > "${UNIT_PATH}.tmp"
mv "${UNIT_PATH}.tmp" "${UNIT_PATH}"
sed "s#@LAB_ROOT@#${LAB_ROOT}#g" "${TELEGRAM_SERVICE_TEMPLATE}" > "${TELEGRAM_SERVICE_PATH}.tmp"
mv "${TELEGRAM_SERVICE_PATH}.tmp" "${TELEGRAM_SERVICE_PATH}"
sed "s#@LAB_ROOT@#${LAB_ROOT}#g" "${TELEGRAM_TIMER_TEMPLATE}" > "${TELEGRAM_TIMER_PATH}.tmp"
mv "${TELEGRAM_TIMER_PATH}.tmp" "${TELEGRAM_TIMER_PATH}"
systemctl --user daemon-reload
systemctl --user enable --now ckc-telegram-dispatch.timer >/dev/null
systemctl --user start --no-block ckc-telegram-dispatch.service >/dev/null 2>&1 || true

echo "Managed experiment service installed: ${UNIT_PATH}"
echo "Telegram outbox timer installed: ${TELEGRAM_TIMER_PATH}"
