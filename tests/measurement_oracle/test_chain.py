"""The measurement-contract cases fail the test process when an assertion fails."""

import unittest

from tests.measurement_oracle.harness import run_all_cases


class MeasurementChainTests(unittest.TestCase):
    def test_oracle_cases(self):
        report = run_all_cases()
        broken = [row for row in report["assertions"] if not row["passed"]]
        self.assertFalse(
            broken,
            "\n".join(
                f"{row['name']}: expected {row['expected']!r} observed {row['observed']!r}"
                for row in broken
            ),
        )


if __name__ == "__main__":
    unittest.main()
