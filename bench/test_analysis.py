import json
import unittest

import analysis as a


def batch(done, **offsets):
    return {"done": done, "offsets": {int(k[1:]): v for k, v in offsets.items()}}


def event(i, ms, country="US", track="t1", played=60_000):
    return {"event_id": i, "event_time_ms": ms, "country": country, "track_id": track, "ms_played": played}


class AnalysisTest(unittest.TestCase):
    records = [(1000, 0, 0, None), (2000, 0, 1, None), (1500, 1, 0, None), (9000, 0, 2, None)]
    batches = [batch(5000, p0=1, p1=1), batch(8000, p0=2, p1=1)]

    def test_each_record_waits_for_the_first_batch_that_includes_it(self):
        got = dict(a.latencies(self.records, self.batches))
        self.assertEqual(got, {1000: 4000, 1500: 3500, 2000: 6000, 9000: None})

    def test_lag_counts_sent_but_unfinished_records(self):
        lag = dict(a.lag_series(self.records, self.batches))
        self.assertEqual([lag[1000], lag[2000], lag[5000], lag[8000], lag[9000]], [1, 3, 1, 0, 1])

    def test_progress_is_read_from_a_noisy_log(self):
        p = {"name": "q", "timestamp": "2026-01-01T00:00:00.500Z", "batchId": 3, "numInputRows": 7,
             "durationMs": {"triggerExecution": 250}, "sources": [{"endOffset": {"topic": {"0": 4, "1": 3}}}]}
        log = f"noise {{\n12:00 INFO x: {a.MARK}{json.dumps(p, indent=2)}\nmore }} noise"
        b, = a.parse_progress(log)["q"]
        self.assertEqual((b["done"] - b["start"], b["offsets"], b["rows"]), (250, {0: 4, 1: 3}, 7))

    def test_dump_keeps_malformed_messages_as_offsets_without_an_event(self):
        rows = a.parse_dump(['CreateTime:5\tPartition:2\tOffset:9\t{"event_id":"x"}', "log line",
                             "CreateTime:6\tPartition:2\tOffset:10\tnot json"])
        self.assertEqual(rows, [(5, 2, 9, {"event_id": "x"}), (6, 2, 10, None)])

    def test_windows_count_each_qualified_event_once_in_ten_windows(self):
        t = 100 * a.MIN + 5
        records = [(0, 0, 0, event("a", t)), (0, 0, 1, event("a", t)), (0, 0, 2, event("b", t, track="t2")),
                   (0, 0, 3, event("c", t, played=29_999))]
        w = a.expected_windows(a.unique_events(records))
        self.assertEqual(w, {("US", m * a.MIN): [2, 2] for m in range(91, 101)})

    def test_day_ignores_other_dates(self):
        day = 86_400_000
        e = {i: event(i, ms) for i, ms in (("a", day + 1), ("b", day - 1), ("c", day + 2))}
        got = a.expected_day(e, "1970-01-02")
        self.assertEqual((got["streams"], got["tracks"], got["top"]["US"]), (2, 1, [("t1", 2)]))

    def test_percentile_is_nearest_rank(self):
        self.assertEqual([a.pct(range(1, 101), q) for q in (50, 95, 99)], [50, 95, 99])
        self.assertEqual(a.pct([7], 99), 7)


if __name__ == "__main__":
    unittest.main()
