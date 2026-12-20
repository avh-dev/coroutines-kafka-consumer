import unittest
from .markdown import delivery_count

class DeliveryCountTest(unittest.TestCase):
    def test_partial_loss_stays_visible_and_red(self):
        rendered = delivery_count({'lost_messages': 1, 'lost_messages_complete': False}, 'lost_messages')
        self.assertIn('audit-anomaly', rendered)
        self.assertIn('&ge; 1', rendered)
        self.assertNotIn('N/A', rendered)

    def test_partial_remainder_stays_visible_and_orange(self):
        rendered = delivery_count({'remaining_after_drain_timeout': 3, 'remaining_after_drain_timeout_complete': False}, 'remaining_after_drain_timeout')
        self.assertIn('#d97706', rendered)
        self.assertIn('&ge; 3', rendered)

    def test_exact_loss_does_not_depend_on_unknown_remainder(self):
        rendered = delivery_count({'lost_messages': 1, 'remaining_after_drain_timeout': None}, 'lost_messages')
        self.assertIn('>1<', rendered)
        self.assertNotIn('&ge;', rendered)


class DrainDescriptionTest(unittest.TestCase):
    def describe(self, **delivery):
        from types import SimpleNamespace
        from .results_timeline import drain_description
        return drain_description(SimpleNamespace(
            audit_timeline={"points": [{"second": 0, "published": 1}, {"second": 10, "processed": 1}]},
            delivery=delivery,
        ))

    def test_singular_and_plural_remainder(self):
        for count, noun in ((0, "messages"), (1, "message"), (2, "messages")):
            with self.subTest(count=count):
                self.assertIn(f"{count} {noun} remained", self.describe(remaining_after_drain_timeout=count))
        self.assertIn("At least 1 message remained", self.describe(
            remaining_after_drain_timeout=1, remaining_after_drain_timeout_complete=False))

    def test_unknown_remainder_does_not_disclaim_exact_losses(self):
        text = self.describe(missing_terminal=2, lost_messages=1, lost_messages_complete=True,
                             remaining_after_drain_timeout=None, classification_basis="final committed offsets")
        self.assertIn("Exact remainder classification is unavailable.", text)
        self.assertNotIn("Exact loss classification is unavailable", text)
        self.assertNotIn("audit closure", text)

    def test_unknown_losses_do_not_disclaim_known_remainder(self):
        text = self.describe(missing_terminal=3, lost_messages=None, remaining_after_drain_timeout=1,
                             classification_basis="final committed offsets")
        self.assertIn("Exact loss classification is unavailable.", text)
        self.assertNotIn("Exact remainder classification is unavailable", text)

    def test_historical_unknowns_keep_the_audit_boundary(self):
        text = self.describe(missing_terminal=2)
        self.assertIn("Exact remainder classification is unavailable.", text)
        self.assertIn("Exact loss classification is unavailable.", text)
        self.assertIn("Evidence ends at audit closure.", text)
