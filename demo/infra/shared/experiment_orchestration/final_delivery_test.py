import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from .final_delivery import finalize, parse_offsets

class FinalDeliveryTest(unittest.TestCase):
    def test_parses_empty_and_uncommitted_offsets_without_inventing_zero(self):
        self.assertEqual({'orders': {'0': 14}}, parse_offsets('GROUP TOPIC PARTITION CURRENT-OFFSET LOG-END-OFFSET LAG\ng orders 0 14 20 6\ng orders 1 - 20 -'))

    def test_shutdown_precedes_offsets_and_keeps_dependencies(self):
        calls = []
        def execute(args):
            calls.append(args)
            if 'deployment' in args and 'get' in args:
                return 'deployment/consumer'
            return ''
        def describe(group):
            self.assertTrue(any('scale' in call for call in calls))
            self.assertEqual('get', calls[-1][3])
            return 'TOPIC PARTITION CURRENT-OFFSET\norders 0 4'
        with tempfile.TemporaryDirectory() as root, patch('experiment_orchestration.final_delivery.command', side_effect=execute):
            path = Path(root) / 'final-delivery.json'
            finalize('app', ['g'], path, describe, {'status': 'TIMEOUT'})
            evidence = json.loads(path.read_text())
            self.assertTrue(evidence['shutdown_completed'])
            self.assertEqual({'orders': {'0': 4}}, evidence['committed_offsets'])
            self.assertFalse(any('fluent-bit' in call or 'redis' in call for call in calls))

    def test_partial_group_snapshot_cannot_assign_topic_ownership(self):
        def describe(group):
            if group == 'bad':
                raise OSError('unavailable')
            return 'TOPIC PARTITION CURRENT-OFFSET\norders 0 4'
        with tempfile.TemporaryDirectory() as root, patch('experiment_orchestration.final_delivery.command', return_value=''):
            path = Path(root) / 'final-delivery.json'
            finalize('app', ['good', 'bad'], path, describe, {})
            self.assertEqual({}, json.loads(path.read_text())['committed_offsets'])
