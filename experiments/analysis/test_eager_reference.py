import sys
from pathlib import Path
import unittest
sys.path.insert(0,str(Path(__file__).resolve().parent))
from eager_reference import client_endpoints, paired_summary


class EagerReferenceTests(unittest.TestCase):
    def test_first_target_response_excludes_old_owner_and_failed_responses(self):
        rows=[dict(status='OK',completed_at_s='1',request_id='before'),
              dict(status='OK',completed_at_s='3',request_id='old-owner'),
              dict(status='DEADLINE_EXCEEDED',completed_at_s='4',request_id='failed'),
              dict(status='OK',completed_at_s='5',request_id='target')]
        self.assertEqual(client_endpoints(rows,100,102,{'failed','target'}),(101,105))

    def test_missing_success_before_commit_is_rejected(self):
        with self.assertRaises(ValueError):
            client_endpoints([dict(status='OK',completed_at_s='5',request_id='target')],100,102,{'target'})

    def test_pair_statistics_preserve_matching(self):
        # Preserve paired differences rather than independently sorting mechanisms.
        pairs=[dict(saved_s=9,reduction_pct=90),dict(saved_s=1,reduction_pct=1),
               dict(saved_s=-1,reduction_pct=-20)]
        result=paired_summary(pairs)
        self.assertEqual(result['median_paired_saved_s'],1)
        self.assertEqual(result['median_paired_reduction_pct'],1)
        self.assertEqual(result['precopy_shorter'],2)
        self.assertEqual(result['paired_saved_range_s'],[-1,9])
        self.assertEqual(result['bootstrap_median_saved_95pct_s'],[-1,9])


if __name__=='__main__':
    unittest.main()
