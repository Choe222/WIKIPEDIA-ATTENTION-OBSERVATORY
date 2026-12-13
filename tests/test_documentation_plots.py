"""Regression for the report's median baseline (the CSV carries a first-run baseline)."""
import unittest

from scripts.plot_documentation import scaleout_summary


class ScaleoutSummaryTest(unittest.TestCase):
    def test_recompute_speedup_from_medians_not_recorded_ratios(self):
        rows = [
            {'executors': str(n), 'elapsed_seconds': str(t), 'speedup': '999'}
            for n, times in [(1, [148, 182, 180]), (2, [124, 126, 125]), (4, [112, 114, 107])]
            for t in times
        ]
        summary = scaleout_summary(rows)
        self.assertEqual([r[2] for r in summary], [180, 125, 112])
        self.assertAlmostEqual(summary[1][3], 1.44)
        self.assertAlmostEqual(summary[2][4], 180 / (4 * 112))

    def test_missing_single_worker_baseline_fails(self):
        with self.assertRaises(KeyError):
            scaleout_summary([{'executors': '4', 'elapsed_seconds': '112'}])


if __name__ == '__main__':
    unittest.main()
