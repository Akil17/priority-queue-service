"""Tiny JSON client for the HTTP service, standard library only."""

from __future__ import annotations

import json
import urllib.error
import urllib.request


class Client:
    def __init__(self, base_url: str) -> None:
        self.base = base_url.rstrip("/")

    def call(self, method: str, path: str, body: dict | None = None) -> tuple[int, dict | None]:
        data = None if body is None else json.dumps(body).encode()
        req = urllib.request.Request(self.base + path, data=data, method=method, headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                text = resp.read()
                return resp.status, (json.loads(text) if text else None)
        except urllib.error.HTTPError as err:
            return err.code, json.loads(err.read() or b"null")

    def ensure_queue(self, name: str, **settings: object) -> None:
        status, body = self.call("POST", "/queues", {"name": name, **settings})
        if status not in (201, 409):
            raise RuntimeError(f"could not create queue {name}: {status} {body}")
