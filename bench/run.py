"""End-to-end checks and load test against the docker compose stack. Python standard library only.

    mvn -B package
    python bench/run.py e2e       # Kafka -> Spark -> Cassandra and lake -> daily batch, about 8 min
    python bench/run.py sessions  # Kafka -> Flink -> Kafka, about 5 min
    python bench/run.py load      # throughput steps, then kill and recover, about 30 min

Each run needs a fresh stack (docker compose --profile apps down -v) and writes bench/out/<name>.json.
"""
from __future__ import annotations

import json
import os
import platform
import re
import subprocess
import sys
import threading
import time
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

import analysis as a

ROOT = Path(__file__).resolve().parent.parent
COMPOSE = ["docker", "compose", "--profile", "apps"]
KAFKA = [*COMPOSE, "exec", "-T", "kafka"]
QUERIES = {"cassandra": "trending-to-cassandra", "lake": "raw-events-to-s3"}
DUMP = ["--property", "print.timestamp=true", "--property", "print.partition=true", "--property",
        "print.offset=true"]


def sh(*cmd, stdin=None, check=True, env=None) -> str:
    r = subprocess.run(cmd, cwd=ROOT, input=stdin, capture_output=True, text=True, encoding="utf-8",
                       errors="replace", env={**os.environ, **(env or {})})
    if check and r.returncode:
        raise RuntimeError(f"{' '.join(cmd)[:300]}\n{r.stdout[-3000:]}\n{r.stderr[-3000:]}")
    return r.stdout


def say(msg) -> None:
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


def wait(what, ready, timeout, every=5):
    say(f"waiting for {what}")
    end = time.time() + timeout
    while time.time() < end:
        if value := ready():
            return value
        time.sleep(every)
    raise TimeoutError(what)


def spark_log() -> str:
    cid = sh(*COMPOSE, "ps", "-aq", "spark-streaming").strip()
    r = subprocess.run(["docker", "logs", cid], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
                       encoding="utf-8", errors="replace", check=True)
    return r.stdout


def start_spark() -> None:
    sh(*COMPOSE, "up", "-d", "--build", "spark-streaming")
    # Both queries must have fixed their starting offsets before the first event is sent.
    wait("the streaming job", lambda: spark_log().count("Initial offsets") >= 2, 300)


def produce(rate, seconds, *extra) -> None:
    say(f"producing {rate}/s for {seconds}s")
    sh(*COMPOSE, "run", "--rm", "-T", "event-producer", "--rate", str(rate), "--duration-seconds", str(seconds), *extra)


def topic_size(topic="listening-events") -> int:
    out = sh(*KAFKA, "/opt/kafka/bin/kafka-get-offsets.sh", "--bootstrap-server", "localhost:9092", "--topic", topic)
    return sum(int(line.rsplit(":", 1)[1]) for line in out.split())


def committed() -> dict:
    progress = a.parse_progress(spark_log())
    return {k: sum(progress[q][-1]["offsets"].values()) if progress.get(q) else 0 for k, q in QUERIES.items()}


def drain(timeout=1200) -> None:
    size = topic_size()
    wait(f"both queries to finish {size} records", lambda: min(committed().values()) >= size, timeout, 10)


def read_topic(topic, *extra) -> list[str]:
    return sh(*KAFKA, "/opt/kafka/bin/kafka-console-consumer.sh", "--bootstrap-server", "localhost:9092", "--topic",
              topic, "--from-beginning", "--timeout-ms", "15000", *extra).splitlines()


def dump() -> list:
    """Every record of the main topic, parsed while it streams so the raw text never sits in memory."""
    cmd = [*KAFKA, "/opt/kafka/bin/kafka-console-consumer.sh", "--bootstrap-server", "localhost:9092", "--topic",
           "listening-events", "--from-beginning", "--timeout-ms", "15000", *DUMP]
    with subprocess.Popen(cmd, cwd=ROOT, stdout=subprocess.PIPE, text=True, encoding="utf-8") as p:
        return a.parse_dump(p.stdout)


def cql_rows(statements: list[str]) -> list[list[str]]:
    """Data rows of single-line results, in statement order."""
    out = sh(*COMPOSE, "exec", "-T", "cassandra", "cqlsh", "--request-timeout=120",
             stdin="PAGING OFF;\n" + "\n".join(statements) + "\n")
    blocks = re.split(r"^[-+]+$", out, flags=re.M)[1:]
    return [[c.strip() for c in line.split("|")] for b in blocks for line in b.split("\n(")[0].splitlines()
            if line.strip()]


def check_trending(events) -> dict:
    """Every (country, window) partition against the independent recount."""
    want = a.expected_windows(events)
    keys = sorted(want)
    rows = cql_rows([f"SELECT sum(streams), count(*) FROM music_analytics.track_window_counts "
                     f"WHERE country='{c}' AND window_start={w};" for c, w in keys])
    got = [[int(v) if v.isdigit() else v for v in r] for r in rows]
    if len(got) != len(keys):
        raise RuntimeError(f"asked for {len(keys)} partitions, read {len(got)}")
    wrong = [(k, want[k], g) for k, g in zip(keys, got) if want[k] != g]
    return {"partitions": len(keys), "wrong_partitions": len(wrong), "streams_expected": sum(v[0] for v in want.values()),
            "streams_found": sum(g[0] for g in got), "examples": [str(x) for x in wrong[:3]]}


def check_lake(records) -> dict:
    out = sh(*COMPOSE, "run", "--rm", "-T", "--no-deps", "spark-streaming", "/opt/spark/bin/spark-shell", "--master",
             "local[2]", "--conf", "spark.hadoop.fs.s3a.endpoint=http://minio:9000", "--conf",
             "spark.hadoop.fs.s3a.path.style.access=true",
             stdin='val d = spark.read.parquet("s3a://music-lake/raw/listening_events")\n'
                   'println(s"LAKE ${d.count} ${d.select("event_id").distinct.count}")\n:quit\n')
    found = re.search(r"LAKE (\d+) (\d+)", out)
    if not found:
        raise RuntimeError("could not count the lake\n" + out[-2000:])
    parsed = [r for r in records if r[3]]
    return {"events_expected": len(parsed), "events_found": int(found[1]),
            "unique_expected": len(a.unique_events(records)), "unique_found": int(found[2])}


def check_daily(events) -> dict:
    """Run the batch twice; the tables must match the recount both times."""
    days = sorted({datetime.fromtimestamp(e["event_time_ms"] / 1000, timezone.utc).date().isoformat()
                   for e in events.values()})
    result = {}
    for day in days:
        want = a.expected_day(events, day)
        for attempt in ("first run", "second run"):
            sh(*COMPOSE, "run", "--rm", "-T", "--no-deps", "spark-batch", day)
            stats, = cql_rows([f"SELECT count(*), sum(streams), sum(total_ms_played) FROM "
                               f"music_analytics.daily_track_stats WHERE event_date='{day}' ALLOW FILTERING;"])
            tops = {c: cql_rows([f"SELECT track_id, streams FROM music_analytics.daily_top_tracks "
                                 f"WHERE country='{c}' AND event_date='{day}';"]) for c in want["top"]}
            ok = ([int(x) for x in stats] == [want["tracks"], want["streams"], want["ms_played"]]
                  and all([(t, int(n)) for t, n in tops[c]] == want["top"][c] for c in tops))
            result[f"{day}, {attempt}"] = {"ok": ok, "tracks": want["tracks"], "streams": want["streams"],
                                           "countries": len(tops)}
    return result


def finish(name, result, ok) -> None:
    result = {"ok": ok, "commit": os.environ.get("GITHUB_SHA", ""), "run": os.environ.get("RUN_URL", ""),
              "utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
              "machine": {"cpus": os.cpu_count(), "system": platform.platform(),
                          "docker_memory_gib": round(int(sh("docker", "info", "-f", "{{.MemTotal}}")) / 2**30, 1)},
              **result}
    out = ROOT / "bench" / "out"
    out.mkdir(exist_ok=True)
    text = json.dumps(result, indent=1)
    (out / f"{name}.json").write_text(text, "utf-8")
    print(text)
    if summary := os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(summary, "a", encoding="utf-8") as f:
            f.write(f"### {name}: {'passed' if ok else 'FAILED'}\n```json\n{text}\n```\n")
    if not ok:
        sys.exit(f"{name}: the pipeline's output does not match the recount")


def e2e() -> None:
    start_spark()
    sh(*KAFKA, "/opt/kafka/bin/kafka-console-producer.sh", "--bootstrap-server", "localhost:9092", "--topic",
       "listening-events", stdin="not json\n{\"half\": \n")
    produce(500, 60, "--users", "5000", "--tracks", "2000")
    drain()
    records = dump()
    events = a.unique_events(records)
    result = {"records": len(records), "malformed": sum(r[3] is None for r in records), "unique_events": len(events),
              "trending": check_trending(events), "lake": check_lake(records), "daily": check_daily(events)}
    lake = result["lake"]
    finish("e2e", result, len(records) == topic_size() and result["malformed"] == 2
           and len(events) < len(records) - 2 and not result["trending"]["wrong_partitions"]
           and lake["events_expected"] == lake["events_found"] and lake["unique_expected"] == lake["unique_found"]
           and all(d["ok"] for d in result["daily"].values()))


def sessions() -> None:
    """One closed session with a duplicate and a skip, then an event too late to join it."""
    topic = "sessions-e2e"
    sh(*COMPOSE, "up", "-d", "--build", "kafka-init")
    wait("topics", lambda: "listening-events-late" in sh(*KAFKA, "/opt/kafka/bin/kafka-topics.sh",
                                                         "--bootstrap-server", "localhost:9092", "--list"), 120)
    sh(*KAFKA, "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "localhost:9092", "--create", "--topic", topic,
       "--partitions", "12")
    sh(*COMPOSE, "up", "-d", "--build", "flink-sessions",
       env={"FLINK_ARGS": f"--input-topic {topic} --session-gap-minutes 1"})
    wait("the Flink job", lambda: "(RUNNING)" in sh(*COMPOSE, "exec", "-T", "flink-sessions", "bin/flink", "list", "-r",
                                                    check=False), 180)
    time.sleep(20)  # the source fixes its "latest" starting offsets just after the job starts
    t0 = int(time.time() * 1000) - 3 * 3_600_000

    def send(*rows):
        lines = [user + "|" + json.dumps({
            "event_id": i, "user_id": user, "track_id": "t1", "artist_id": "a1", "country": "US", "platform": "IOS",
            "event_time_ms": ms, "ms_played": played, "track_duration_ms": 200_000, "end_reason": why})
            for i, user, ms, played, why in rows]
        sh(*KAFKA, "/opt/kafka/bin/kafka-console-producer.sh", "--bootstrap-server", "localhost:9092", "--topic", topic,
           "--property", "parse.key=true", "--property", "key.separator=|", stdin="\n".join(lines) + "\n")

    def read(out):
        return [json.loads(x) for x in read_topic(out, "--isolation-level", "read_committed") if x.startswith("{")]

    send(("e1", "alice", t0, 200_000, "COMPLETED"), ("e2", "alice", t0 + 20_000, 40_000, "PAUSED"),
         ("e2", "alice", t0 + 20_000, 40_000, "PAUSED"), ("e3", "alice", t0 + 40_000, 5_000, "SKIPPED"),
         ("b1", "bob", t0 + 7_200_000, 200_000, "COMPLETED"))
    # Event time only advances while something is sending: idle partitions are skipped after a minute, but if all of
    # them are idle the clock stops. So bob keeps listening.
    time.sleep(75)
    send(("b2", "bob", t0 + 7_201_000, 200_000, "COMPLETED"))
    got = wait("the closed session", lambda: read("user-sessions"), 240)
    send(("e4", "alice", t0 + 10_000, 100_000, "COMPLETED"))
    late = wait("the late event", lambda: read("listening-events-late"), 240)
    want = {"user_id": "alice", "session_start_ms": t0, "session_end_ms": t0 + 100_000, "plays": 3, "skips": 1,
            "qualified_streams": 2, "total_ms_played": 245_000, "skip_rate": 1 / 3}
    finish("sessions", {"sessions": got, "late_events": [e["event_id"] for e in late]},
           got == [want] and [e["event_id"] for e in late] == ["e4"])


class Memory(threading.Thread):
    """Container memory and CPU every few seconds, as docker reports them."""

    def __init__(self):
        super().__init__(daemon=True)
        self.rows, self.on = [], True

    def run(self):
        unit = {"KiB": 1 / 1024, "MiB": 1, "GiB": 1024}
        while self.on:
            for line in sh("docker", "stats", "--no-stream", "--format", "{{.Name}} {{.MemUsage}} {{.CPUPerc}}",
                           check=False).splitlines():
                m = re.match(r"\S*?(kafka|cassandra|minio|spark-streaming)-1 ([\d.]+)(KiB|MiB|GiB) .* ([\d.]+)%", line)
                if m:
                    self.rows.append((time.time() * 1000, m[1], float(m[2]) * unit[m[3]], float(m[4])))
            time.sleep(3)

    def peak(self, t0, t1):
        out = defaultdict(lambda: [0, 0])
        for t, name, mib, cpu in self.rows:
            if t0 <= t <= t1:
                out[name] = [max(out[name][0], round(mib)), max(out[name][1], round(cpu))]
        return {k: {"memory_mib": v[0], "cpu_percent": v[1]} for k, v in sorted(out.items())}


def load(rates=(500, 1000, 2000, 4000), seconds=180) -> None:
    start_spark()
    memory = Memory()
    memory.start()
    steps = []
    for rate in rates:
        t0 = time.time() * 1000
        produce(rate, seconds)
        t1 = time.time() * 1000
        drain()
        steps.append((rate, t0, t1, time.time() * 1000))

    say("recovery: kill the Spark job in the middle of a steady load")
    cid = sh(*COMPOSE, "ps", "-aq", "spark-streaming").strip()
    r0 = time.time() * 1000
    background = threading.Thread(target=produce, args=(1000, 330))
    background.start()
    time.sleep(125)
    killed = time.time() * 1000
    sh("docker", "kill", "--signal", "KILL", cid)
    time.sleep(30)
    restarted = time.time() * 1000
    sh("docker", "start", cid)
    background.join()
    r1 = time.time() * 1000
    drain()
    memory.on = False

    say("reading everything back")
    progress = a.parse_progress(spark_log())
    sh(*COMPOSE, "stop", "spark-streaming")
    records = dump()
    wait_for = {k: a.latencies(records, progress[q]) for k, q in QUERIES.items()}
    lag = {k: a.lag_series(records, progress[q]) for k, q in QUERIES.items()}

    def describe(t0, t1, until):
        out = {}
        for k, q in QUERIES.items():
            d = [x[1] for x in wait_for[k] if t0 <= x[0] < t1]
            took = [b["took"] for b in progress[q] if t0 <= b["start"] < until and b["rows"]]
            busy = [b for b in progress[q] if t0 <= b["start"] < until and b["rows"]]
            out[k] = {**{f"p{p}_s": round(a.pct(d, p) / 1000, 1) for p in (50, 95, 99)},
                      "max_s": round(max(d) / 1000, 1),
                      "max_lag_records": max(n for t, n in lag[k] if t0 <= t <= until),
                      "batches": len(took), "longest_batch_s": round(max(took) / 1000, 1),
                      "records_per_busy_second": round(sum(b["rows"] for b in busy) / (sum(took) / 1000))}
        return out

    result = {"steps": [], "trigger_s": {"cassandra": 30, "lake": 60}}
    for rate, t0, t1, until in steps:
        n = [r[0] for r in records if t0 <= r[0] < t1]
        out = describe(t0, t1, until)
        result["steps"].append({
            "target_per_s": rate, "sent": len(n), "achieved_per_s": round(len(n) / ((max(n) - min(n)) / 1000)), **out,
            "keeps_up": out["cassandra"]["longest_batch_s"] <= 30 and out["lake"]["longest_batch_s"] <= 60,
            "peak": memory.peak(t0, until)})
    recovery = {"rate_per_s": 1000, "down_s": round((restarted - killed) / 1000, 1)}
    for k, q in QUERIES.items():
        normal = max(n for t, n in lag[k] if r0 <= t < killed)
        after = [b["done"] for b in progress[q] if b["done"] > restarted and b["rows"]]
        worst = max(n for t, n in lag[k] if t >= killed)
        back = min(t for t in after if next(n for u, n in reversed(lag[k]) if u <= t + 1000) <= normal)
        recovery[k] = {"max_lag_before": normal, "max_lag_after_kill": worst,
                       "restart_to_first_batch_s": round((min(after) - restarted) / 1000, 1),
                       "restart_to_normal_lag_s": round((back - restarted) / 1000, 1)}
    recovery["latency_whole_run"] = describe(r0, r1, time.time() * 1000)
    events = a.unique_events(records)
    result.update({"recovery": recovery, "records": len(records), "unique_events": len(events),
                   "trending_check": check_trending(events), "lake_check": check_lake(records)})
    lake = result["lake_check"]
    finish("load", result, len(records) == topic_size() and not result["trending_check"]["wrong_partitions"]
           and lake["events_expected"] == lake["events_found"] and lake["unique_expected"] == lake["unique_found"])


if __name__ == "__main__":
    commands = {"e2e": e2e, "sessions": sessions, "load": load}
    if len(sys.argv) != 2 or sys.argv[1] not in commands:
        sys.exit(__doc__)
    commands[sys.argv[1]]()
