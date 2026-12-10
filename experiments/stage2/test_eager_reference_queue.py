import json
from pathlib import Path
import tempfile
import unittest
from experiments.stage2.eager_reference_queue import entries, worker


class QueueTests(unittest.TestCase):
    def test_pairs_match_and_order_balances(self):
        pairs = [entries(i, 'test') for i in range(1, 11)]
        self.assertEqual(sum(p[0]['mode'] == 'precopy' for p in pairs), 5)
        self.assertEqual(len({p[0]['seed'] for p in pairs}), 10)
        for pair in pairs:
            self.assertEqual(pair[0]['seed'], pair[1]['seed'])
            self.assertEqual(pair[0]['offset'], pair[1]['offset'])
            self.assertNotEqual(pair[0]['run_id'], pair[1]['run_id'])

    def test_failed_predecessor_never_starts_emulator(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            (root/'detached.exit').write_text('1')
            self.assertEqual(worker(dict(directory=temp,predecessor=temp)),1)
            self.assertEqual(json.loads((root/'queue-status.json').read_text())['status'],'needs_attention')

if __name__ == '__main__':
    unittest.main()
