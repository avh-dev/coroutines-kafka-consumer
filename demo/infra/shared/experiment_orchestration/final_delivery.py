"""Stop application consumers before taking delivery evidence; keep dependencies alive."""
from __future__ import annotations

import json
import subprocess
import time
from pathlib import Path


def command(args: list[str]) -> str:
    return subprocess.run(args, check=True, text=True, capture_output=True, timeout=300).stdout


def parse_offsets(output: str) -> dict[str, dict[str, int]]:
    """Accept Kafka and rpk describe tables, including empty/uncommitted partitions."""
    columns = None
    result: dict[str, dict[str, int]] = {}
    for line in output.splitlines():
        fields = line.split()
        if 'TOPIC' in fields and 'PARTITION' in fields and 'CURRENT-OFFSET' in fields:
            columns = {name: fields.index(name) for name in ('TOPIC', 'PARTITION', 'CURRENT-OFFSET')}
            continue
        if columns and len(fields) > max(columns.values()):
            topic, partition, offset = (fields[columns[name]] for name in ('TOPIC', 'PARTITION', 'CURRENT-OFFSET'))
            if partition.isdigit() and offset.isdigit():
                result.setdefault(topic, {})[partition] = int(offset)
    return result


def finalize(namespace: str, groups: list[str], output: Path, describe, drain: dict) -> None:
    evidence = {'shutdown_started_ms': int(time.time() * 1000), 'drain': drain,
                'shutdown_completed': False, 'groups': {}, 'committed_offsets': {}, 'errors': []}
    output.write_text(json.dumps(evidence))
    selector = 'ckc.dev/component=application'
    try:
        command(['kubectl', '-n', namespace, 'delete', 'scaledobject', '-l', selector, '--ignore-not-found=true'])
    except subprocess.CalledProcessError as error:
        if "doesn't have a resource type" not in (error.stderr or ""):
            raise
    command(['kubectl', '-n', namespace, 'delete', 'hpa', '-l', selector, '--ignore-not-found=true'])
    deployments = command(['kubectl', '-n', namespace, 'get', 'deployment', '-l', selector, '-o', 'name']).split()
    for deployment in deployments:
        command(['kubectl', '-n', namespace, 'scale', deployment, '--replicas=0'])
    # Wait for deletion, including pods already terminating when scaling began.
    deadline = time.monotonic() + 300
    while command(['kubectl', '-n', namespace, 'get', 'pods', '-l', selector, '-o', 'name']).strip():
        if time.monotonic() >= deadline:
            raise TimeoutError('Consumer graceful shutdown did not finish within 300 s')
        time.sleep(1)
    evidence['shutdown_completed'] = True
    evidence['shutdown_completed_ms'] = int(time.time() * 1000)
    for group in groups:
        try:
            evidence['groups'][group] = parse_offsets(describe(group))
        except (subprocess.SubprocessError, OSError) as error:
            evidence['errors'].append(f'{group}: {error}')
    # A topic must have exactly one responsible group. Ambiguous ownership is N/A.
    topics = {topic for group in evidence['groups'].values() for topic in group}
    for topic in topics:
        owners = [group[topic] for group in evidence['groups'].values() if topic in group]
        if len(owners) == 1 and not evidence["errors"]:
            evidence['committed_offsets'][topic] = owners[0]
    output.write_text(json.dumps(evidence, indent=2) + '\n')
