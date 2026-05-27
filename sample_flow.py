from __future__ import annotations

from datetime import datetime, timezone
from random import randint
from time import sleep

from prefect import flow, get_run_logger, task


@task(retries=2, retry_delay_seconds=5)
def extract_numbers(n: int) -> list[int]:
    logger = get_run_logger()
    logger.info("Extracting %s random numbers", n)
    sleep(0.5)
    return [randint(1, 100) for _ in range(n)]


@task
def compute_stats(values: list[int]) -> dict[str, float]:
    logger = get_run_logger()
    logger.info("Computing stats for %s values", len(values))
    sleep(0.3)
    total = sum(values)
    return {
        "count": float(len(values)),
        "min": float(min(values)) if values else 0.0,
        "max": float(max(values)) if values else 0.0,
        "avg": (float(total) / float(len(values))) if values else 0.0,
    }


@task
def format_report(stats: dict[str, float]) -> str:
    timestamp = datetime.now(timezone.utc).isoformat(timespec="seconds")
    return (
        f"Report @ {timestamp}\n"
        f"- count: {int(stats['count'])}\n"
        f"- min:   {stats['min']:.0f}\n"
        f"- max:   {stats['max']:.0f}\n"
        f"- avg:   {stats['avg']:.2f}\n"
    )


@task
def write_report(report: str, path: str) -> str:
    logger = get_run_logger()
    logger.info("Writing report to %s", path)
    with open(path, "w", encoding="utf-8") as f:
        f.write(report)
    logger.info(report)
    return path


@flow(name="sample-prefect-flow")
def sample_flow(n: int = 10, out_path: str = "report.txt") -> str:
    """
    A minimal Prefect example flow:
    - extract random data
    - compute basic stats
    - write a small report to disk
    """
    values = extract_numbers(n)
    stats = compute_stats(values)
    report = format_report(stats)
    return write_report(report, out_path)


if __name__ == "__main__":
    # Run locally:
    #   python sample_flow.py
    #
    # Or override parameters:
    #   python sample_flow.py  (then edit n/out_path below)
    sample_flow(n=25, out_path="report.txt")
