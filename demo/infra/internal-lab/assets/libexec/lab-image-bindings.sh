# Sourced by the target scripts after loading the lab configuration.
if [[ -f "${LAB_ROOT}/config/kubeconfig" ]]; then
  image_bindings="$(python3 "${LAB_ROOT}/helpers/registry_images.py" --root "${LAB_ROOT}" --node-ip "${LAB_NODE_IP}" bindings)"
  while IFS='=' read -r name reference; do
    printf -v "${name}" '%s' "${reference}"
  done <<< "${image_bindings}"
  unset image_bindings name reference
else
  LAB_IMAGE_APPLICATION=docker.io/ckc-perf/demo:latest
  LAB_IMAGE_STUBS=docker.io/ckc-perf/demo-stubs:latest
  LAB_IMAGE_LOAD_TEST=docker.io/ckc-perf/load-test:latest
  LAB_IMAGE_KAFKA_NETWORK_EXPORTER=docker.io/ckc-perf/kafka-network-exporter:latest
  LAB_IMAGE_WARMUP_KAFKA=docker.io/ckc-perf/warmup-kafka:latest
fi
