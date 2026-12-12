"""Command-line interface: ``sparkhealth <command>``."""

from __future__ import annotations

import argparse
import json
import logging
import sys
import time
from pathlib import Path

from .analysis import analyze_run, load_rules
from .parser import UnsupportedCodecError, find_event_logs, is_in_progress, parse_event_log
from .store import RunStore

log = logging.getLogger("sparkhealth")


def log_metrics_once(store: RunStore, path: Path, summary: dict, health: str) -> bool:
    """Append exactly one JSON line of key metrics per run, including its health status.

    Re-analysing a run (``analyze``) or re-running ``ingest``/``run`` never writes a second
    line, so shipping the file to Datadog/ELK/Prometheus doesn't double-count runs.
    """
    if not store.mark_metrics_logged(summary["app_id"]):
        return False
    record = {"event": "spark_run_metrics", "logged_at": time.time(), "health": health, **summary}
    with path.open("a") as fh:
        fh.write(json.dumps(record) + "\n")
    return True


def ingest(store: RunStore, paths: list[str]) -> list[str]:
    """Parse and store every new event log under ``paths``. Returns new app IDs."""
    new_ids: list[str] = []
    for root in paths:
        for logfile in find_event_logs(root):
            if is_in_progress(logfile):
                log.info("skip %s: the run is still writing its event log", logfile)
                continue
            if store.has_source(str(logfile)):
                continue
            try:
                run = parse_event_log(logfile)
            except UnsupportedCodecError as exc:
                log.warning("%s", exc)
                continue
            if run.app_id == "unknown":
                log.warning("skip %s: no SparkListenerApplicationStart event", logfile)
                continue
            if store.has_run(run.app_id):
                continue
            store.save_run(run)
            log.info("ingested %s (%s), duration %.1fs, %d tasks", run.app_id, run.app_name,
                     run.duration_ms / 1000, run.tasks_total)
            new_ids.append(run.app_id)
    return new_ids


def analyze(store: RunStore, app_id: str, args) -> str:
    from .graph import review_run

    rules = load_rules(args.rules)
    report, mode, analysis = review_run(
        store, app_id, rules, use_llm=not args.no_llm, model=args.model, effort=args.effort
    )
    store.save_report(app_id, mode, report)
    log_metrics_once(store, Path(args.metrics_log), analysis.summary, analysis.health)

    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    out = out_dir / f"{analysis.summary['app_name']}__{app_id}.md"
    out.write_text(report)
    log.info("%s: %s, report written to %s", app_id, analysis.health, out)
    return report


def cmd_ingest(store, args):
    ids = ingest(store, args.paths)
    # No report here, but still log each new run once, with its rule-based health.
    rules = load_rules(args.rules)
    for app_id in ids:
        analysis = analyze_run(store, app_id, rules)
        log_metrics_once(store, Path(args.metrics_log), analysis.summary, analysis.health)
    print(f"Ingested {len(ids)} new run(s).")


def cmd_analyze(store, args):
    app_id = args.app_id
    if args.latest:
        app_id = store.latest_app_id(args.latest)
        if not app_id:
            sys.exit(f"No runs recorded for app {args.latest!r}")
    if not app_id:
        sys.exit("Give an APP_ID or --latest APP_NAME")
    print(analyze(store, app_id, args))


def cmd_run(store, args):
    """Ingest new logs, then analyse each new run (oldest first so baselines build up)."""
    ids = ingest(store, args.paths)
    if not ids:
        print("No new runs.")
    ids.sort(key=lambda i: store.get_summary(i)["start_time_ms"])
    for app_id in ids:
        print(analyze(store, app_id, args))


def cmd_watch(store, args):
    log.info("watching %s every %ss", ", ".join(args.paths), args.interval)
    while True:
        cmd_run(store, args)
        time.sleep(args.interval)


def cmd_history(store, args):
    rows = store.history(args.app_name, args.limit)
    if not rows:
        print(f"No runs for {args.app_name!r}. Known apps: {', '.join(store.app_names()) or 'none'}")
        return
    print(f"{'app_id':<36} {'start (UTC)':<17} {'duration':>9} {'tasks':>7} {'gc%':>6} {'spill GiB':>9} {'skew':>6}")
    for r in rows:
        start = time.strftime("%Y-%m-%d %H:%M", time.gmtime(r["start_time_ms"] / 1000))
        print(f"{r['app_id']:<36} {start:<17} {r['duration_ms'] / 1000:>8.0f}s {r['tasks_total']:>7} "
              f"{r['gc_ratio'] * 100:>5.1f}% {r['disk_bytes_spilled'] / 2**30:>9.2f} {r['max_stage_skew_ratio']:>6.1f}")


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="sparkhealth", description="Agentic Spark job health monitor")
    p.add_argument("--db", default="sparkhealth.db", help="SQLite history file (default: %(default)s)")
    p.add_argument("--metrics-log", default="metrics.jsonl", help="JSON-lines metrics log (default: %(default)s)")
    p.add_argument("-v", "--verbose", action="store_true")
    sub = p.add_subparsers(dest="command", required=True)

    def analysis_opts(sp):
        sp.add_argument("--rules", help="Rules YAML (defaults to the packaged rules)")
        sp.add_argument("--no-llm", action="store_true", help="Rule-based report only, no Claude call")
        sp.add_argument("--model", default="claude-opus-5-5")
        sp.add_argument("--effort", default="high", choices=["low", "medium", "high", "xhigh", "max"])
        sp.add_argument("--out-dir", default="reports")

    sp = sub.add_parser("ingest", help="Parse event logs into the history store")
    sp.add_argument("paths", nargs="+", help="Event log files or directories (spark.eventLog.dir)")
    sp.add_argument("--rules", help="Rules YAML used for the health status in the metrics log")
    sp.set_defaults(func=cmd_ingest)

    sp = sub.add_parser("analyze", help="Analyse one stored run")
    sp.add_argument("app_id", nargs="?")
    sp.add_argument("--latest", metavar="APP_NAME", help="Analyse the most recent run of this app")
    analysis_opts(sp)
    sp.set_defaults(func=cmd_analyze)

    sp = sub.add_parser("run", help="Ingest new logs and analyse each new run (for cron)")
    sp.add_argument("paths", nargs="+")
    analysis_opts(sp)
    sp.set_defaults(func=cmd_run)

    sp = sub.add_parser("watch", help="Poll a log directory and analyse new runs as they finish")
    sp.add_argument("paths", nargs="+")
    sp.add_argument("--interval", type=int, default=300, help="Seconds between scans")
    analysis_opts(sp)
    sp.set_defaults(func=cmd_watch)

    sp = sub.add_parser("history", help="Show recent runs of an app")
    sp.add_argument("app_name")
    sp.add_argument("--limit", type=int, default=20)
    sp.set_defaults(func=cmd_history)
    return p


def main(argv: list[str] | None = None) -> None:
    args = build_parser().parse_args(argv)
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO,
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s", stream=sys.stderr)
    store = RunStore(args.db)
    try:
        args.func(store, args)
    finally:
        store.close()


if __name__ == "__main__":
    main()
