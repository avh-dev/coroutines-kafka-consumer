import unittest
from types import SimpleNamespace

from .results_timeline import chaos_intervals
from .svg import pack_load_rows


class ChaosTimelineTest(unittest.TestCase):
    def test_actual_repetitions_and_recovery_boundaries(self):
        events = []

        def pair(kind, start, end, **details):
            for status, second in [('started', start), ('completed', end)]:
                events.append(dict(source='chaos', type=kind, status=status,
                                   timestamp='recorded', at_seconds=second, details=details))

        pair('sequence', 1, 50)
        pair('stubs_degradation', 2, 8, sequence='repeat', iteration=1, step=1)
        pair('delay', 8, 12, sequence='repeat', iteration=1, step=2)
        pair('stubs_degradation', 12, 19, sequence='repeat', iteration=2, step=1)
        pair('network_degradation', 4, 5, phase='start', target='kafka', scheduledAtSeconds=3)
        pair('network_degradation', 22, 24, phase='end', target='kafka', scheduledAtSeconds=20)
        pair('tcpdump', 1, 30)
        for event in events:
            if event['type'] == 'tcpdump':
                event['source'] = 'diagnostic'
        self.assertEqual([(2, 8, 'stubs_degradation'), (4, 24, 'network_degradation'),
                          (12, 19, 'stubs_degradation')], chaos_intervals(SimpleNamespace(events=events)))

    def test_overlapping_intervals_use_first_available_level(self):
        self.assertEqual([[0, 2], [1]], pack_load_rows([(0, 0, 10), (1, 5, 15), (2, 11, 20)]))
