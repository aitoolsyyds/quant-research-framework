"""Mirror accepted local research results to a dedicated MLflow tracking store."""

import fcntl
import json
from math import isfinite
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import unquote, urlsplit

from mlflow.tracking import MlflowClient

from domains.research_integrations.tracking_source import read_source


EXPERIMENT = "Portal non-factor research"
ARTIFACT = "accepted-artifact.json"
TRACKED_METRICS = ("compounded_return_pct", "max_drawdown_magnitude_pct", "observations",
                   "rows_validated", "native_closing_nav", "native_fees")


def record_values(identifier, operation, sha, artifact):
    receipt = artifact["receipt"]
    params = {
        "source_job_id": identifier,
        "source_operation": operation,
        "source_artifact_sha256": sha,
        "source_receipt_sha256": artifact["receipt_sha256"],
        "source_tool_version": receipt["upstream"]["commit"],
        "source_input_sha256": receipt["input_sha256"],
    }
    reference = receipt["native_reference"]
    params.update({key: reference[key] for key in ("report_id", "ledger_id", "source_run_id") if key in reference})
    result = artifact["result"]
    metrics = {key: float(result[key]) for key in TRACKED_METRICS if key in result}
    if "fixed_path_scenarios" in result:
        metrics["scenario_count"] = len(result["fixed_path_scenarios"])
    if not metrics or not all(isfinite(value) for value in metrics.values()):
        raise ValueError("TRACKING_METRICS_INVALID")
    return params, metrics


def local_artifact_root(value, artifacts):
    uri = urlsplit(value)
    path = Path(unquote(uri.path))
    if (uri.scheme != "file" or uri.netloc or not path.is_absolute()
            or not path.resolve().is_relative_to(artifacts)):
        raise ValueError("TRACKING_ARTIFACT_LOCATION_INVALID")
    return path


def check_artifact_path(run, artifacts):
    path = local_artifact_root(run.info.artifact_uri, artifacts) / ARTIFACT
    if path.is_symlink() or (path.exists() and not path.is_file()):
        raise ValueError("TRACKING_ARTIFACT_LOCATION_INVALID")


def readback(client, run, artifacts, work, archived, params, metrics):
    check_artifact_path(run, artifacts)
    if run.data.params != params or run.data.metrics != metrics:
        raise ValueError("TRACKING_METRICS_READBACK_MISMATCH")
    with TemporaryDirectory(dir=work) as directory:
        restored = client.download_artifacts(run.info.run_id, ARTIFACT, directory)
        if json.loads(Path(restored).read_bytes()) != archived:
            raise ValueError("TRACKING_ARTIFACT_READBACK_MISMATCH")


def archive(_project, request, work):
    identifier = request["source_job_id"]
    jobs_root = work.parents[1]
    source_operation, sha, archived = read_source(jobs_root, identifier)
    params, metrics = record_values(identifier, source_operation, sha, archived)
    root = jobs_root / "mlflow"
    artifacts = root / "artifacts"
    database = root / "tracking.sqlite3"
    lock = root / ".tracking.lock"
    if any(path.is_symlink() for path in (root, artifacts, database, lock)):
        raise ValueError("TRACKING_STORE_MUST_BE_LOCAL")
    artifacts.mkdir(mode=0o700, parents=True, exist_ok=True)
    with lock.open("a") as guard:
        fcntl.flock(guard, fcntl.LOCK_EX)
        client = MlflowClient(tracking_uri=f"sqlite:///{database}")
        experiment = client.get_experiment_by_name(EXPERIMENT)
        if experiment:
            local_artifact_root(experiment.artifact_location, artifacts)
        experiment_id = (experiment.experiment_id if experiment
                         else client.create_experiment(EXPERIMENT, artifact_location=artifacts.as_uri()))
        tags = {"portal_source_job": identifier, "portal_source_artifact_sha256": sha}
        matches = client.search_runs([experiment_id], filter_string=f"tags.portal_source_job = '{identifier}'")
        if len(matches) > 1 or (matches and matches[0].data.tags.get("portal_source_artifact_sha256") != sha):
            raise ValueError("TRACKING_DUPLICATE_OR_CHANGED_SOURCE")
        run = matches[0] if matches else client.create_run(experiment_id, tags=tags, run_name=source_operation)
        check_artifact_path(run, artifacts)
        run_id = run.info.run_id
        if run.info.status != "FINISHED":
            for key, value in params.items():
                if run.data.params.get(key) != value:
                    client.log_param(run_id, key, value)
            for key, value in metrics.items():
                if run.data.metrics.get(key) != value:
                    client.log_metric(run_id, key, value)
            client.log_dict(run_id, archived, ARTIFACT)
            readback(client, client.get_run(run_id), artifacts, work, archived, params, metrics)
            client.set_terminated(run_id, status="FINISHED")
        run = client.get_run(run_id)
        readback(client, run, artifacts, work, archived, params, metrics)
    return {**params, "mlflow_run_id": run_id, "experiment_id": experiment_id, "run_status": run.info.status,
            "metrics": metrics, "artifact_path": ARTIFACT, "readback_verified": True}
