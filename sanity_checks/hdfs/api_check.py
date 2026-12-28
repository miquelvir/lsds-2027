"""Uploads and downloads a file with HTTP requests only, without the client.

A client and a server can agree on an API that is different from the statement.
This check finds those differences.
"""
import http.client
import json
import logging
import urllib.error
import urllib.request
import uuid
from pathlib import Path
from typing import Any

NAMENODE_URL = "http://localhost:8000"
TIMEOUT_SECONDS = 30
BLOCK_SIZE_BYTES = 1000000
CREATED_STATUSES = (200, 201)
DATANODES = [
    {"id": "1", "host": "localhost", "port": 8001},
    {"id": "2", "host": "localhost", "port": 8002},
    {"id": "3", "host": "localhost", "port": 8003},
]
DATANODE_URLS = {d["id"]: f"http://{d['host']}:{d['port']}" for d in DATANODES}


def check_api(test_file: str) -> None:
    file_name = f"api-check-{uuid.uuid4().hex}.jpg"
    content = Path(test_file).read_bytes()
    blocks = [content[i:i + BLOCK_SIZE_BYTES] for i in range(0, len(content), BLOCK_SIZE_BYTES)]

    _check_datanodes()
    _check_create(file_name)
    for number, data in enumerate(blocks):
        _upload_block(file_name, number, data)
    if _download(file_name, len(blocks)) != content:
        raise RuntimeError("The blocks downloaded from the datanodes do not match the uploaded file")
    logging.info("API check passed")


def send_request(
    method: str, url: str, body: bytes | None = None, content_type: str = "application/json"
) -> tuple[int, bytes]:
    """Return the status and the body of the response, also for error statuses."""
    headers = {} if body is None else {"Content-Type": content_type}
    request = urllib.request.Request(url, data=body, headers=headers, method=method)
    try:
        with urllib.request.urlopen(request, timeout=TIMEOUT_SECONDS) as response:
            return response.status, response.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()
    except (OSError, http.client.HTTPException) as e:
        raise RuntimeError(f"{method} {url} got no response: {e}") from e


def _check_datanodes() -> None:
    status, body = send_request("GET", f"{NAMENODE_URL}/datanodes")
    _expect("GET /datanodes", "status", 200, status)
    _expect("GET /datanodes", "body", {"datanodes": DATANODES}, _parse_json("GET /datanodes", body))


def _check_create(file_name: str) -> None:
    request_body = json.dumps({"file_name": file_name}).encode()
    status, body = send_request("POST", f"{NAMENODE_URL}/files", request_body)
    _expect_created("POST /files", status)
    expected = {"file_name": file_name, "block_size_bytes": BLOCK_SIZE_BYTES, "blocks": []}
    _expect("POST /files", "body", expected, _parse_json("POST /files", body))


def _upload_block(file_name: str, number: int, data: bytes) -> None:
    endpoint = "POST /files/{filename}/blocks"
    status, body = send_request("POST", f"{NAMENODE_URL}/files/{file_name}/blocks", b"{}")
    _expect_created(endpoint, status)
    replica = _first_replicas(endpoint, body, file_name, number + 1)[number]

    status = _put_block(f"{DATANODE_URLS[replica]}/files/{file_name}/blocks/{number}", data)
    _expect_created("PUT /files/{filename}/blocks/{block_number}", status)


def _download(file_name: str, block_count: int) -> bytes:
    endpoint = "GET /files/{filename}"
    status, body = send_request("GET", f"{NAMENODE_URL}/files/{file_name}")
    _expect(endpoint, "status", 200, status)

    content = b""
    for number, replica in enumerate(_first_replicas(endpoint, body, file_name, block_count)):
        status, data = send_request("GET", f"{DATANODE_URLS[replica]}/files/{file_name}/blocks/{number}")
        _expect("GET /files/{filename}/blocks/{block_number}", "status", 200, status)
        content += data
    return content


def _put_block(url: str, data: bytes) -> int:
    boundary = uuid.uuid4().hex
    head = (
        f"--{boundary}\r\n"
        'Content-Disposition: form-data; name="file"; filename="block"\r\n'
        "Content-Type: application/octet-stream\r\n\r\n"
    )
    body = head.encode() + data + f"\r\n--{boundary}--\r\n".encode()
    status, _ = send_request("PUT", url, body, f"multipart/form-data; boundary={boundary}")
    return status


def _first_replicas(endpoint: str, body: bytes, file_name: str, block_count: int) -> list[str]:
    """Check the file metadata and return the first replica of each block."""
    metadata = _parse_json(endpoint, body)
    try:
        _expect(endpoint, "file_name", file_name, metadata["file_name"])
        _expect(endpoint, "block_size_bytes", BLOCK_SIZE_BYTES, metadata["block_size_bytes"])
        numbers = [block["number"] for block in metadata["blocks"]]
        replicas = [block["replicas"][0] for block in metadata["blocks"]]
    except (KeyError, IndexError, TypeError) as e:
        raise RuntimeError(f"{endpoint}: the body does not have the documented structure: {metadata!r}") from e
    _expect(endpoint, "block numbers", list(range(block_count)), numbers)
    for replica in replicas:
        if replica not in DATANODE_URLS:
            raise RuntimeError(f"{endpoint}: expected replica ids from {list(DATANODE_URLS)}, got {replica!r}")
    return replicas


def _expect_created(endpoint: str, status: int) -> None:
    if status not in CREATED_STATUSES:
        raise RuntimeError(f"{endpoint}: expected status 200 or 201, got {status}")


def _parse_json(endpoint: str, body: bytes) -> Any:
    try:
        return json.loads(body)
    except ValueError as e:
        raise RuntimeError(f"{endpoint}: expected a JSON body, got {body[:200]!r}") from e


def _expect(endpoint: str, what: str, expected: Any, actual: Any) -> None:
    if actual != expected:
        raise RuntimeError(f"{endpoint}: expected {what} {expected!r}, got {actual!r}")
