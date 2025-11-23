import unittest

from processing.telemetry_stream import (
    BatchMetrics,
    DiagnosticSampleBudget,
    ExecutionMetrics,
    build_parser,
)


class TelemetryStreamMetricsTests(unittest.TestCase):
    def test_defaults_use_new_validation_checkpoint_and_bounded_samples(self):
        args = build_parser().parse_args([])
        self.assertIn("telemetry-validation", args.checkpoint_location)
        self.assertEqual(args.sample_rows, 20)
        self.assertEqual(args.trigger_mode, "available-now")

    def test_zero_input_execution_has_zero_totals(self):
        metrics = ExecutionMetrics()
        self.assertEqual(
            metrics.snapshot(),
            {
                "batches": 0,
                "input_records": 0,
                "valid_records": 0,
                "invalid_records": 0,
                "validation_error_counts": {},
            },
        )

    def test_counts_multiple_batches_and_repeated_batch_ids_once(self):
        metrics = ExecutionMetrics()
        first = BatchMetrics(10, 8, 2, (("invalid_json", 1), ("missing_required_field", 2)))
        second = BatchMetrics(5, 5, 0, ())
        self.assertTrue(metrics.record_batch(0, first))
        self.assertFalse(metrics.record_batch(0, first))
        self.assertTrue(metrics.record_batch(1, second))
        self.assertEqual(
            metrics.snapshot(),
            {
                "batches": 2,
                "input_records": 15,
                "valid_records": 13,
                "invalid_records": 2,
                "validation_error_counts": {
                    "invalid_json": 1,
                    "missing_required_field": 2,
                },
            },
        )

    def test_repeated_batch_with_different_counts_is_an_error(self):
        metrics = ExecutionMetrics()
        metrics.record_batch(4, BatchMetrics(2, 2, 0, ()))
        with self.assertRaisesRegex(RuntimeError, "conflicting telemetry metrics"):
            metrics.record_batch(4, BatchMetrics(2, 1, 1, (("invalid_json", 1),)))

    def test_input_accounting_invariant_is_enforced(self):
        metrics = ExecutionMetrics()
        with self.assertRaisesRegex(RuntimeError, r"input = valid \+ invalid"):
            metrics.record_batch(0, BatchMetrics(2, 2, 1, ()))

    def test_diagnostic_sample_budget_is_total_and_bounded(self):
        budget = DiagnosticSampleBudget(3)
        self.assertEqual(budget.remaining(), 3)
        budget.consume(2)
        self.assertEqual(budget.remaining(), 1)
        budget.consume(1)
        self.assertEqual(budget.remaining(), 0)
        with self.assertRaisesRegex(RuntimeError, "budget was exceeded"):
            budget.consume(1)


if __name__ == "__main__":
    unittest.main()
