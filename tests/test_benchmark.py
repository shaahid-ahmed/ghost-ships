import unittest
from unittest.mock import patch

from ghost_ships.benchmark.run import measure, speedup


class Benchmark(unittest.TestCase):
    def test_materializes_inside_timer_and_separates_warmup(self):
        events = []

        def workload():
            events.append("consume")
            yield "b"
            yield "a"

        def clock():
            events.append("clock")
            return len(events)

        with patch("ghost_ships.benchmark.run.time.perf_counter", clock):
            result = measure(workload, ["a", "b"], repetitions=3)
        self.assertEqual(events, ["clock", "consume", "clock"] * 4)
        self.assertEqual(result["warmup_seconds"], 2)
        self.assertEqual(result["seconds"], [2, 2, 2])
        self.assertEqual(result["median_seconds"], 2)
        self.assertEqual(result["range_seconds"], 0)

    def test_each_run_checks_ids_and_multiplicity(self):
        for wrong in [["a", "c"], ["a", "b", "b"], ["a", "a"]]:
            runs = iter([["a", "b"], wrong])
            with self.assertRaisesRegex(ValueError, "parity"):
                measure(lambda: next(runs), ["a", "b"], repetitions=3)

    def test_failure_during_iteration_propagates(self):
        def failed():
            yield "a"
            raise TimeoutError("unfinished")

        with self.assertRaises(TimeoutError):
            measure(failed, ["a"], repetitions=3)

    def test_invalid_duration_has_no_speedup(self):
        for invalid in [0, -1, float("nan"), float("inf")]:
            with self.assertRaises(ValueError):
                speedup(1, invalid)
            with self.assertRaises(ValueError):
                speedup(invalid, 1)
        self.assertEqual(speedup(6, 2), 3)


class TrialReport(unittest.TestCase):
    def test_records_success_and_failure(self):
        from ghost_ships.benchmark.run import report
        result = report(lambda: ["a"], ["a"], repetitions=3, metadata={"engine":"fixture"})
        self.assertEqual(result["status"], "ok")
        self.assertGreaterEqual(result["driver_cpu_seconds"], 0)
        self.assertEqual(result["metadata"]["engine"], "fixture")
        failed = report(lambda: [], ["a"], repetitions=3, metadata={"engine":"fixture"})
        self.assertEqual(failed["status"], "failed")
        self.assertIn("parity", failed["error"])
        self.assertNotIn("timings", failed)
