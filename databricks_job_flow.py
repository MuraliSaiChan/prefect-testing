from __future__ import annotations

import os
from uuid import uuid4

from prefect import flow, get_run_logger
from prefect_databricks import DatabricksCredentials
from prefect_databricks.flows import jobs_runs_submit_by_id_and_wait_for_completion


def _get_required_env(name: str) -> str:
    value = os.getenv(name)
    if not value:
        raise ValueError(
            f"Missing required environment variable {name!r}. "
            f"Set it before running this flow."
        )
    return value


@flow(name="run-databricks-job")
def run_databricks_job_flow(
    job_id: int,
    databricks_host: str | None = None,
    databricks_token: str | None = None,
    poll_frequency_seconds: int = 10,
    max_wait_seconds: int = 60 * 60,
    idempotency_token: str | None = None,
) -> dict:
    """
    Runs an existing Databricks Job (by `job_id`) using token authentication.

    Auth options:
    - Pass `databricks_host` and `databricks_token` as parameters, OR
    - Set env vars `DATABRICKS_HOST` and `DATABRICKS_TOKEN`.
    """
    logger = get_run_logger()

    host = databricks_host or _get_required_env("DATABRICKS_HOST")
    token = databricks_token or _get_required_env("DATABRICKS_TOKEN")

    # Keep token out of logs.
    logger.info("Submitting Databricks job run for job_id=%s on host=%s", job_id, host)

    creds = DatabricksCredentials(databricks_instance=host, token=token)

    # If you retry this flow, using a stable token prevents duplicate runs.
    idem = idempotency_token or str(uuid4())

    run = jobs_runs_submit_by_id_and_wait_for_completion(
        databricks_credentials=creds,
        job_id=job_id,
        idempotency_token=idem,
        poll_frequency_seconds=poll_frequency_seconds,
        max_wait_seconds=max_wait_seconds,
    )

    logger.info("Databricks run finished (see returned payload for details).")
    return run


if __name__ == "__main__":
    # Example:
    #   setx DATABRICKS_HOST "https://<your-workspace>.cloud.databricks.com"
    #   setx DATABRICKS_TOKEN "<your-pat>"
    #   python databricks_job_flow.py
    #
    # Update JOB_ID before running:
    JOB_ID = 1234567890
    run_databricks_job_flow(job_id=JOB_ID)
