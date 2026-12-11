"""Generate synthetic Spark event logs for trying sparkhealth out.

Writes four runs of a `daily_sales_etl` app. Runs 1-3 are healthy; in run 4
spark.sql.shuffle.partitions was cut from 400 to 50 and one join key became
hot, so the join stage spills, skews and spends more time in GC.

    python examples/generate_sample_logs.py examples/eventlogs
"""

from __future__ import annotations

import gzip
import json
import random
import sys
from pathlib import Path

DAY_MS = 86_400_000
T0 = 1_765_000_000_000  # an early-December 2025 timestamp


def task_end(stage_id, task_id, launch, dur, *, gc=0, inp=0, sread=0, swrite=0, spill_mem=0, spill_disk=0,
             failed=False, executor="1"):
    return {
        "Event": "SparkListenerTaskEnd", "Stage ID": stage_id, "Stage Attempt ID": 0, "Task Type": "ResultTask",
        "Task End Reason": {"Reason": "ExceptionFailure" if failed else "Success"},
        "Task Info": {"Task ID": task_id, "Executor ID": executor, "Launch Time": launch,
                      "Finish Time": launch + dur, "Failed": failed, "Killed": False, "Speculative": False},
        "Task Metrics": {
            "Executor Deserialize Time": 5, "Executor Run Time": dur - 10,
            "Executor CPU Time": int((dur - 10 - gc) * 0.8 * 1_000_000), "Result Size": 2000,
            "JVM GC Time": gc, "Memory Bytes Spilled": spill_mem, "Disk Bytes Spilled": spill_disk,
            "Peak Execution Memory": 64 * 2**20 + spill_mem // 4,
            "Input Metrics": {"Bytes Read": inp, "Records Read": inp // 100},
            "Output Metrics": {"Bytes Written": 0, "Records Written": 0},
            "Shuffle Read Metrics": {"Remote Blocks Fetched": 10, "Local Blocks Fetched": 2, "Fetch Wait Time": dur // 50,
                                     "Remote Bytes Read": int(sread * 0.8), "Local Bytes Read": int(sread * 0.2),
                                     "Total Records Read": sread // 100},
            "Shuffle Write Metrics": {"Shuffle Bytes Written": swrite, "Shuffle Write Time": 1000,
                                      "Shuffle Records Written": swrite // 100},
        },
    }


def make_run(run_no: int, regressed: bool, rng: random.Random) -> list[dict]:
    app_id = f"application_1765000000000_{run_no:04d}"
    start = T0 + run_no * DAY_MS
    partitions = 50 if regressed else 400
    growth = 1 + 0.03 * run_no  # gentle data growth
    ev = [
        {"Event": "SparkListenerLogStart", "Spark Version": "3.5.1"},
        {"Event": "SparkListenerEnvironmentUpdate", "Spark Properties": {
            "spark.app.name": "daily_sales_etl", "spark.master": "yarn", "spark.submit.deployMode": "cluster",
            "spark.executor.memory": "8g", "spark.executor.cores": "4", "spark.executor.instances": "10",
            "spark.sql.shuffle.partitions": str(partitions), "spark.sql.adaptive.enabled": "true",
            "spark.sql.adaptive.skewJoin.enabled": "false", "spark.serializer": "org.apache.spark.serializer.KryoSerializer",
        }},
        {"Event": "SparkListenerApplicationStart", "App Name": "daily_sales_etl", "App ID": app_id,
         "Timestamp": start, "User": "etl"},
    ]
    for e in range(10):
        ev.append({"Event": "SparkListenerExecutorAdded", "Timestamp": start + 2000, "Executor ID": str(e + 1),
                   "Executor Info": {"Host": f"worker-{e}", "Total Cores": 4}})

    t = start + 5000
    task_id = 0
    stages = [
        (0, "parquet at SalesJob.scala:42 (scan orders)", 200, "scan"),
        (1, "parquet at SalesJob.scala:48 (scan customers)", 40, "scan"),
        (2, "join at SalesJob.scala:63 (orders x customers)", partitions, "join"),
        (3, "groupBy at SalesJob.scala:77 (daily aggregates)", partitions, "agg"),
        (4, "save at SalesJob.scala:91 (write parquet)", 20, "write"),
    ]
    ev.append({"Event": "SparkListenerJobStart", "Job ID": 0, "Submission Time": t, "Stage IDs": [s[0] for s in stages]})
    for sid, name, ntasks, kind in stages:
        sub = t
        ends = []
        total_shuffle = int(40 * 2**30 * growth)
        for i in range(ntasks):
            per = total_shuffle // ntasks
            if kind == "scan":
                dur = int(rng.gauss(8000, 800) * growth)
                kw = dict(inp=int(250 * 2**20 * growth), swrite=total_shuffle // (ntasks * 2))
            elif kind == "join":
                hot = regressed and i == 0
                factor = 25 if hot else 1
                base = 2400 * (400 / partitions) * growth
                dur = int(rng.gauss(base, base * 0.1) * factor)
                spill = per * 2 if regressed else 0
                kw = dict(sread=per * factor, swrite=per // 2, gc=int(dur * (0.35 if regressed else 0.04)),
                          spill_mem=spill * 3 * factor, spill_disk=spill * factor)
            elif kind == "agg":
                base = 900 * (400 / partitions) * growth
                dur = int(rng.gauss(base, base * 0.1))
                kw = dict(sread=per // 2, gc=int(dur * (0.12 if regressed else 0.03)))
            else:
                dur = int(rng.gauss(6000, 500) * growth)
                kw = dict(sread=int(2 * 2**30 * growth) // ntasks)
            slot = i % 40
            launch = sub + (i // 40) * 0 + slot * 3
            if ends and len(ends) >= 40:
                launch = sorted(ends)[i - 40]
            ev.append(task_end(sid, task_id, launch, max(dur, 50), executor=str(slot // 4 + 1), **kw))
            ends.append(launch + max(dur, 50))
            task_id += 1
        comp = max(ends) + 50
        ev.append({"Event": "SparkListenerStageCompleted", "Stage Info": {
            "Stage ID": sid, "Stage Attempt ID": 0, "Stage Name": name, "Number of Tasks": ntasks,
            "Submission Time": sub, "Completion Time": comp}})
        t = comp + 100
    ev.append({"Event": "SparkListenerJobEnd", "Job ID": 0, "Completion Time": t, "Job Result": {"Result": "JobSucceeded"}})
    ev.append({"Event": "SparkListenerApplicationEnd", "Timestamp": t + 3000})
    return ev


def main(out_dir: str) -> None:
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    rng = random.Random(7)
    for n in range(1, 5):
        events = make_run(n, regressed=(n == 4), rng=rng)
        name = f"application_1765000000000_{n:04d}"
        payload = "\n".join(json.dumps(e) for e in events) + "\n"
        if n == 2:  # show compressed logs work too
            with gzip.open(out / f"{name}.gz", "wt") as fh:
                fh.write(payload)
        else:
            (out / name).write_text(payload)
    print(f"Wrote 4 event logs to {out}")


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "examples/eventlogs")
