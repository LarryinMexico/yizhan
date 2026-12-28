"""Drive a separate copy of the compose stack for end-to-end tests."""

import inspect
import os
import subprocess
import time
import uuid
from pathlib import Path

import httpx

from yizhan.delivery import worker

ROOT = Path(__file__).resolve().parents[2]
PROJECT = "yizhan-e2e"  # its own containers, ports and volumes; never the developer's stack
PORTS = {
    "API_PORT": "28000",
    "POSTGRES_PORT": "25432",
    "REDIS_PORT": "26379",
    "KAFKA_PORT": "49092",
    "RECEIVER_PORT": "29000",
}


def worker_is_written() -> bool:
    source = inspect.getsource(worker.handle_record) + inspect.getsource(worker.run)
    return "raise NotImplementedError" not in source


class Stack:
    api_url = f"http://localhost:{PORTS['API_PORT']}"
    receiver_url = f"http://localhost:{PORTS['RECEIVER_PORT']}"
    kafka_bootstrap = f"localhost:{PORTS['KAFKA_PORT']}"

    def __init__(self, **settings: str) -> None:
        self.environment = {
            **os.environ,
            **PORTS,
            "ALLOW_INSECURE_ENDPOINTS": "true",
            "RATE_LIMIT_SIGNUPS_PER_HOUR": "1000",
            **settings,
        }
        self.api = httpx.Client(base_url=self.api_url, timeout=10)
        self.receiver = httpx.Client(base_url=self.receiver_url, timeout=10)

    def compose(self, *args: str) -> None:
        command = ["docker", "compose", "-p", PROJECT, "--profile", "dev", "--profile", "worker"]
        result = subprocess.run(
            [*command, *args], cwd=ROOT, env=self.environment, capture_output=True, text=True
        )
        if result.returncode != 0:
            raise RuntimeError(f"compose {' '.join(args)} failed:\n{result.stderr[-4000:]}")

    def up(self) -> None:
        self.compose("up", "-d", "--build", "--wait")

    def down(self) -> None:
        self.compose("down", "-v")

    # --- a small client for the public API ---

    def endpoint(self, behaviour: dict | None = None) -> tuple[dict[str, str], str]:
        """A new tenant with one endpoint on the mock receiver. Returns (headers, name)."""
        name = uuid.uuid4().hex[:12]
        if behaviour:
            self.receiver.post(f"/_control/{name}", json=behaviour).raise_for_status()
        key = self.api.post("/v1/applications", json={"name": name}).raise_for_status().json()
        headers = {"Authorization": f"Bearer {key['api_key']}"}
        self.api.post(
            "/v1/endpoints", json={"url": f"http://mock-receiver:9000/hook/{name}"}, headers=headers
        ).raise_for_status()
        return headers, name

    def send(self, headers: dict[str, str], count: int = 1) -> None:
        for number in range(count):
            body = {"event_type": "load.test", "payload": {"number": number}}
            self.api.post("/v1/messages", json=body, headers=headers).raise_for_status()

    def deliveries(self, headers: dict[str, str]) -> list[dict]:
        found, before = [], None
        while True:
            params = {"limit": 100} | ({"before": before} if before else {})
            page = self.api.get("/v1/deliveries", params=params, headers=headers).json()
            found += page["data"]
            before = page["next_before"]
            if before is None:
                return found

    def attempts(self, headers: dict[str, str], delivery_id: str) -> list[dict]:
        return self.api.get(f"/v1/deliveries/{delivery_id}", headers=headers).json()["attempts"]

    def received(self, name: str) -> list[dict]:
        return self.receiver.get(f"/_received/{name}").json()

    def wait_for_status(
        self, headers: dict[str, str], status: str, count: int, *, within: float = 90
    ) -> list[dict]:
        deadline = time.monotonic() + within
        while True:
            deliveries = self.deliveries(headers)
            matching = [d for d in deliveries if d["status"] == status]
            if len(matching) >= count:
                return matching
            if time.monotonic() > deadline:
                states = sorted(d["status"] for d in deliveries)
                raise AssertionError(f"wanted {count} {status}, have {states}")
            time.sleep(0.5)
