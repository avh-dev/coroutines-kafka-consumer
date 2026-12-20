#!/usr/bin/env python3
import argparse
import json
from pathlib import Path
from checkout_imports import add_shared_import_path
add_shared_import_path()
from experiment_orchestration.final_delivery import command, finalize

parser = argparse.ArgumentParser()
parser.add_argument('--groups', required=True)
parser.add_argument('--container', required=True)
parser.add_argument('--implementation', required=True)
parser.add_argument('--run-dir', type=Path, required=True)
args = parser.parse_args()
def describe(group):
    if args.implementation == 'redpanda':
        return command(['docker', 'exec', args.container, 'rpk', '-X', 'brokers=localhost:9092', 'group', 'describe', group])
    return command(['docker', 'exec', args.container, 'env', 'KAFKA_OPTS=', '/opt/kafka/bin/kafka-consumer-groups.sh', '--bootstrap-server', 'localhost:9092', '--describe', '--group', group])
drain_path = args.run_dir / 'consumer-drain.json'
finalize('ckc-perf', args.groups.split(','), args.run_dir / 'final-delivery.json', describe,
         json.loads(drain_path.read_text()) if drain_path.exists() else {})
