"""Exercises the documented Kafka API directly, without using the client.

A client and a server can agree on an API that is different from the statement.
This check finds those differences.
"""
from __future__ import annotations

import http.client
import json
import logging
import urllib.error
import urllib.request
import uuid
from typing import Any

BROKER_IDS = [str(broker_id) for broker_id in range(1, 6)]
BROKER_URLS = {broker_id: f"http://localhost:{8000 + int(broker_id)}" for broker_id in BROKER_IDS}
TIMEOUT_SECONDS = 30


def check_api() -> None:
    topic_name = f"api_check_{uuid.uuid4().hex}"
    leader_url = _leader_url()
    topic = _create_topic(leader_url, topic_name)
    _check_topic_list(leader_url, topic_name, topic)

    records = [
        {"key": "sanity-key-1", "payload": "sanity-payload-1"},
        {"key": "sanity-key-2", "payload": "sanity-payload-2"},
    ]
    for record in records:
        _produce(leader_url, topic_name, record)
    _check_consumed_records(leader_url, topic_name, records)

    _delete_topic(leader_url, topic_name)
    _check_topic_absent(leader_url, topic_name)
    logging.info("Kafka API check passed")


def send_request(
    method: str, url: str, body: dict[str, Any] | None = None
) -> tuple[int, bytes]:
    """Return the response status and body, including for HTTP error statuses."""
    data = None if body is None else json.dumps(body).encode()
    headers = {} if body is None else {"Content-Type": "application/json"}
    request = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(request, timeout=TIMEOUT_SECONDS) as response:
            return response.status, response.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()
    except (OSError, http.client.HTTPException) as e:
        raise RuntimeError(f"{method} {url} got no response: {e}") from e


def _leader_url() -> str:
    endpoint = "GET /healthcheck"
    status, body = send_request("GET", f"{BROKER_URLS['1']}/healthcheck")
    _expect(endpoint, "status", 200, status)
    health = _parse_json(endpoint, body)
    if not isinstance(health, dict):
        raise RuntimeError(f"{endpoint}: expected a JSON object, got {health!r}")
    _expect(endpoint, "status field", "up", health.get("status"))
    _expect(endpoint, "broker_id", "1", health.get("broker_id"))

    leader_id = health.get("leader_broker_id")
    if not isinstance(leader_id, str) or leader_id not in BROKER_URLS:
        raise RuntimeError(f"{endpoint}: expected leader_broker_id from {BROKER_IDS}, got {leader_id!r}")
    return BROKER_URLS[leader_id]


def _create_topic(leader_url: str, topic_name: str) -> dict[str, Any]:
    endpoint = "POST /admin/v1/topics"
    status, body = send_request(
        "POST",
        f"{leader_url}/admin/v1/topics",
        {"topic_name": topic_name, "partition_count": 2},
    )
    _expect(endpoint, "status", 201, status)

    expected = {
        "topic_name": topic_name,
        "partitions": [
            {"id": f"{topic_name}-{number}", "replica_brokers": BROKER_IDS}
            for number in range(1, 3)
        ],
    }
    _expect(endpoint, "body", expected, _parse_json(endpoint, body))
    return expected


def _check_topic_list(leader_url: str, topic_name: str, expected_topic: dict[str, Any]) -> None:
    endpoint = "GET /admin/v1/topics"
    status, body = send_request("GET", f"{leader_url}/admin/v1/topics")
    _expect(endpoint, "status", 200, status)
    response = _parse_json(endpoint, body)
    if not isinstance(response, dict) or not isinstance(response.get("topics"), list):
        raise RuntimeError(f"{endpoint}: expected a JSON object with a topics array, got {response!r}")
    matches = [
        topic for topic in response["topics"]
        if isinstance(topic, dict) and topic.get("topic_name") == topic_name
    ]
    _expect(endpoint, "matching topic count", 1, len(matches))
    _expect(endpoint, "topic", expected_topic, matches[0])


def _produce(leader_url: str, topic_name: str, record: dict[str, str]) -> None:
    endpoint = "POST /data/v1/produce"
    status, _ = send_request(
        "POST",
        f"{leader_url}/data/v1/produce",
        {
            "topic_partition": f"{topic_name}-1",
            "key": record["key"],
            "payload": record["payload"],
            "acks": "all",
        },
    )
    _expect(endpoint, "status", 204, status)


def _check_consumed_records(
    leader_url: str, topic_name: str, records: list[dict[str, str]]
) -> None:
    endpoint = "POST /data/v1/consume"
    status, body = send_request(
        "POST",
        f"{leader_url}/data/v1/consume",
        {
            "topic_partition": f"{topic_name}-1",
            "last_offset": -1,
            "max_batch_size": 100,
            "follower_broker_id": None,
        },
    )
    _expect(endpoint, "status", 200, status)
    expected = {
        "last_offset": len(records) - 1,
        "records": [
            {"offset": offset, **record}
            for offset, record in enumerate(records)
        ],
    }
    _expect(endpoint, "body", expected, _parse_json(endpoint, body))


def _delete_topic(leader_url: str, topic_name: str) -> None:
    endpoint = "DELETE /admin/v1/topics/{topic_name}"
    status, _ = send_request("DELETE", f"{leader_url}/admin/v1/topics/{topic_name}")
    _expect(endpoint, "status", 204, status)


def _check_topic_absent(leader_url: str, topic_name: str) -> None:
    endpoint = "GET /admin/v1/topics"
    status, body = send_request("GET", f"{leader_url}/admin/v1/topics")
    _expect(endpoint, "status", 200, status)
    response = _parse_json(endpoint, body)
    if not isinstance(response, dict) or not isinstance(response.get("topics"), list):
        raise RuntimeError(f"{endpoint}: expected a JSON object with a topics array, got {response!r}")
    names = [
        topic.get("topic_name")
        for topic in response["topics"]
        if isinstance(topic, dict)
    ]
    if topic_name in names:
        raise RuntimeError(f"{endpoint}: deleted topic {topic_name!r} is still listed")


def _parse_json(endpoint: str, body: bytes) -> Any:
    try:
        return json.loads(body)
    except ValueError as e:
        raise RuntimeError(f"{endpoint}: expected a JSON body, got {body[:200]!r}") from e


def _expect(endpoint: str, what: str, expected: Any, actual: Any) -> None:
    if actual != expected:
        raise RuntimeError(f"{endpoint}: expected {what} {expected!r}, got {actual!r}")
