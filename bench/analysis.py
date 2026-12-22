"""Turn a Kafka dump and the Spark job's log into latency, lag and the counts the tables should hold.

Every record carries its send time and offset. Every Spark micro-batch logs the offsets it finished and
when. Matching the two gives the delay of each record, not a sample.
"""
from __future__ import annotations

import json
from bisect import bisect_right
from collections import Counter, defaultdict
from datetime import datetime, timezone

MIN = 60_000
MARK = "Streaming query made progress: "


def parse_dump(lines):
    """kafka-console-consumer lines -> [(sent_ms, partition, offset, event or None)]"""
    out = []
    for line in lines:
        head = line.rstrip("\n").split("\t", 3)
        if len(head) != 4 or not head[0].startswith("CreateTime:"):
            continue
        try:
            event = json.loads(head[3])
            event = event if isinstance(event, dict) and event.get("event_id") else None
        except ValueError:
            event = None
        out.append((int(head[0][11:]), int(head[1][10:]), int(head[2][7:]), event))
    return out


def parse_progress(log):
    """Spark log -> {query name: [batch]}, in order of completion."""
    decoder, queries, at = json.JSONDecoder(), defaultdict(list), log.find(MARK)
    while at >= 0:
        p, _ = decoder.raw_decode(log, at + len(MARK))
        start = datetime.fromisoformat(p["timestamp"].replace("Z", "+00:00")).timestamp() * 1000
        end = p["sources"][0]["endOffset"] or {}
        took = p["durationMs"].get("triggerExecution", 0)
        queries[p["name"]].append({
            "id": p["batchId"], "start": start, "took": took, "done": start + took, "rows": p["numInputRows"],
            "offsets": {int(k): v for topic in end.values() for k, v in topic.items()}})
        at = log.find(MARK, at + len(MARK))
    return {name: sorted(b, key=lambda x: x["done"]) for name, b in queries.items()}


def latencies(records, batches):
    """[(sent_ms, delay_ms)] until the first finished batch that includes the record; None if none does."""
    by_partition = defaultdict(list)
    for sent, part, offset, _ in records:
        by_partition[part].append((offset, sent))
    out = []
    for part, rows in by_partition.items():
        rows.sort()
        i = 0
        for offset, sent in rows:
            while i < len(batches) and batches[i]["offsets"].get(part, 0) <= offset:
                i += 1
            out.append((sent, batches[i]["done"] - sent if i < len(batches) else None))
    return out


def lag_series(records, batches, step_ms=1000):
    """[(time_ms, records sent but not yet in a finished batch)]"""
    sent = sorted(r[0] for r in records)
    done = [b["done"] for b in batches]
    total = [sum(b["offsets"].values()) for b in batches]
    out, t = [], sent[0]
    stop = max(sent[-1], done[-1] if done else 0) + step_ms
    while t <= stop:
        k = bisect_right(done, t)
        out.append((t, max(0, bisect_right(sent, t) - (total[k - 1] if k else 0))))
        t += step_ms
    return out


def pct(values, q):
    """Nearest-rank percentile."""
    s = sorted(values)
    return s[max(0, -(-len(s) * q // 100) - 1)] if s else None


def unique_events(records):
    return {e["event_id"]: e for _, _, _, e in records if e}


def expected_windows(events):
    """(country, window start ms) -> [streams, distinct tracks], recounted without Spark."""
    minutes = defaultdict(Counter)
    for e in events.values():
        if e["ms_played"] >= 30_000:
            minutes[e["country"], e["event_time_ms"] // MIN * MIN][e["track_id"]] += 1
    out = {}
    for country, w in {(c, m - k * MIN) for c, m in minutes for k in range(10)}:
        inside = [minutes[key] for k in range(10) if (key := (country, w + k * MIN)) in minutes]
        out[country, w] = [sum(n.total() for n in inside), len(set().union(*inside))]
    return out


def expected_day(events, day):
    """What the daily batch should write for one UTC date."""
    streams, played, charts = Counter(), 0, defaultdict(Counter)
    for e in events.values():
        if datetime.fromtimestamp(e["event_time_ms"] / 1000, timezone.utc).date().isoformat() != day:
            continue
        good = e["ms_played"] >= 30_000
        streams[e["track_id"]] += good
        played += e["ms_played"]
        if good:
            charts[e["country"]][e["track_id"]] += 1
    top = {c: sorted(n.items(), key=lambda x: (-x[1], x[0]))[:200] for c, n in charts.items()}
    return {"tracks": len(streams), "streams": sum(streams.values()), "ms_played": played, "top": top}
