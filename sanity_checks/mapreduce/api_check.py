"""Runs a word_count job with HTTP requests only, without the client.

A client, a master and workers can agree on an API that is different from the
statement. This check finds those differences.
"""
import http.client
import json
import logging
import time
import urllib.error
import urllib.request
import uuid
from collections.abc import Callable
from pathlib import Path
from typing import Any

MASTER_URL = "http://localhost:8000"
WORKER1_URL = "http://localhost:8001"
WORKER2_URL = "http://localhost:8002"
# The URL that the other containers use to read the map output of worker 1
WORKER1_INTERNAL_URL = "http://worker1:80"
APP_NAME = "word_count"
DATA_PATH = "./data/small-text"
REDUCE_PARTITIONS = 3
SNAPSHOT_PATH = Path(__file__).parent / "snapshot"

REQUEST_TIMEOUT_SECONDS = 30
TASK_TIMEOUT_SECONDS = 30
JOB_TIMEOUT_SECONDS = 100
POLL_INTERVAL_SECONDS = 0.5


def check_api(results_path: str) -> None:
    snapshots = [_read_lines(SNAPSHOT_PATH / str(i)) for i in range(REDUCE_PARTITIONS)]
    all_lines = sorted(line for lines in snapshots for line in lines)
    _check_worker(Path(results_path), all_lines)
    _check_master(Path(results_path), snapshots)
    logging.info("API check passed")


def send_request(method: str, url: str, body: dict[str, Any] | None = None) -> tuple[int, bytes]:
    """Return the status and the body of the response, also for error statuses."""
    data = None if body is None else json.dumps(body).encode()
    headers = {} if body is None else {"Content-Type": "application/json"}
    request = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(request, timeout=REQUEST_TIMEOUT_SECONDS) as response:
            return response.status, response.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()
    except (OSError, http.client.HTTPException) as e:
        raise RuntimeError(f"{method} {url} got no response: {e}") from e


def _check_worker(results_path: Path, expected_lines: list[str]) -> None:
    """Run one map task in worker 1, and one reduce task in worker 2."""
    job_id = str(uuid.uuid4())
    query = f"map-output?job_id={job_id}&map_partition=0&reduce_partition=0"

    _start_task("POST /map", f"{WORKER1_URL}/map", {
        "job_id": job_id,
        "app_name": APP_NAME,
        "data_path": DATA_PATH,
        "map_partition": 0,
        "reduce_partitions": 1,
    })
    _wait_for("GET /map-output", (200, _map_output(expected_lines)), lambda: _get_json(f"{WORKER1_URL}/{query}"))

    _start_task("POST /reduce", f"{WORKER2_URL}/reduce", {
        "job_id": job_id,
        "app_name": APP_NAME,
        "reduce_partition": 0,
        "intermediate_partitions": [f"{WORKER1_INTERNAL_URL}/{query}"],
    })
    result_file = results_path / job_id / "0"
    _wait_for(f"{result_file} after POST /reduce", expected_lines, lambda: _read_lines(result_file))


def _check_master(results_path: Path, snapshots: list[list[str]]) -> None:
    job_id = _create_job()
    _wait_until_completed(job_id)
    for partition, expected_lines in enumerate(snapshots):
        result_file = results_path / job_id / str(partition)
        _expect(str(result_file), "lines", expected_lines, _read_lines(result_file))


def _start_task(endpoint: str, url: str, body: dict[str, Any]) -> None:
    status, response = send_request("POST", url, body)
    _expect_status_in(endpoint, (200, 202), status)
    _expect(endpoint, "body", {"status": "in-progress"}, _parse_json(response))


def _create_job() -> str:
    endpoint = "POST /jobs"
    status, response = send_request("POST", f"{MASTER_URL}/jobs", {
        "app_name": APP_NAME,
        "data_path": DATA_PATH,
        "map_partitions": 1,
        "reduce_partitions": REDUCE_PARTITIONS,
    })
    _expect_status_in(endpoint, (200, 201), status)
    job = _parse_json(response)
    _check_job(endpoint, job)
    _expect(endpoint, "status in the body", "in-progress", job["status"])
    idle_reducers = [{"worker": None, "status": "idle", "partition": i} for i in range(REDUCE_PARTITIONS)]
    _expect(endpoint, "reducers", idle_reducers, job["reducers"])
    return job["job_id"]


def _wait_until_completed(job_id: str) -> None:
    endpoint = "GET /jobs/{job_id}"
    deadline = time.monotonic() + JOB_TIMEOUT_SECONDS
    while True:
        status, job = _get_json(f"{MASTER_URL}/jobs/{job_id}")
        _expect(endpoint, "status", 200, status)
        _check_job(endpoint, job)
        _expect(endpoint, "job_id", job_id, job["job_id"])
        if job["status"] == "completed":
            break
        if time.monotonic() > deadline:
            raise RuntimeError(f"{endpoint}: the job did not complete in {JOB_TIMEOUT_SECONDS} seconds: {job!r}")
        time.sleep(POLL_INTERVAL_SECONDS)

    task_statuses = {task["status"] for task in job["mappers"] + job["reducers"]}
    _expect(endpoint, "task statuses of a completed job", {"completed"}, task_statuses)


def _wait_for(what: str, expected: Any, read: Callable[[], Any]) -> None:
    """Read until the value is the expected one. The task runs in the background."""
    deadline = time.monotonic() + TASK_TIMEOUT_SECONDS
    actual = read()
    while actual != expected:
        if time.monotonic() > deadline:
            raise RuntimeError(f"{what}: expected {expected!r} in {TASK_TIMEOUT_SECONDS} seconds, got {actual!r}")
        time.sleep(POLL_INTERVAL_SECONDS)
        actual = read()


def _check_job(endpoint: str, job: Any) -> None:
    """Check the documented structure of a job, but not the task statuses."""
    try:
        _expect(endpoint, "app_name", APP_NAME, job["app_name"])
        _expect(endpoint, "data_path", DATA_PATH, job["data_path"])
        _expect(endpoint, "map_partitions", 1, job["map_partitions"])
        _expect(endpoint, "reduce_partitions", REDUCE_PARTITIONS, job["reduce_partitions"])
        _expect(endpoint, "version of the job_id UUID", 4, uuid.UUID(job["job_id"]).version)
        for tasks, count in (("mappers", 1), ("reducers", REDUCE_PARTITIONS)):
            _expect(endpoint, f"{tasks} partitions", list(range(count)), [task["partition"] for task in job[tasks]])
            _expect(endpoint, f"{tasks} fields", [{"worker", "status", "partition"}] * count, [set(task) for task in job[tasks]])
        _ = job["status"]
    except (KeyError, TypeError, ValueError, AttributeError) as e:
        raise RuntimeError(f"{endpoint}: the body does not have the documented structure: {job!r}") from e


def _get_json(url: str) -> tuple[int, Any]:
    status, response = send_request("GET", url)
    return status, _parse_json(response)


def _map_output(lines: list[str]) -> dict[str, list[str]]:
    """Return the map output that gives these word counts."""
    counts = [line.rsplit(" ", 1) for line in lines]
    return {word: ["1"] * int(count) for word, count in counts}


def _read_lines(path: Path) -> list[str] | None:
    """Return the sorted lines of a file, or None if it does not exist yet."""
    if not path.is_file():
        return None
    return sorted(line.strip() for line in path.read_text().splitlines() if line.strip())


def _parse_json(body: bytes) -> Any:
    """Return the text itself if it is not JSON, so that errors can show it."""
    try:
        return json.loads(body)
    except ValueError:
        return body.decode(errors="replace")


def _expect_status_in(endpoint: str, expected: tuple[int, ...], status: int) -> None:
    if status not in expected:
        raise RuntimeError(f"{endpoint}: expected status {' or '.join(map(str, expected))}, got {status}")


def _expect(endpoint: str, what: str, expected: Any, actual: Any) -> None:
    if actual != expected:
        raise RuntimeError(f"{endpoint}: expected {what} {expected!r}, got {actual!r}")
