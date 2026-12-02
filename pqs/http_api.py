"""A thin HTTP/JSON layer over QueueService, using only the standard library.

    GET   /healthz
    GET   /metrics                              Prometheus text format
    GET   /queues                               {"queues": [names]}
    POST  /queues                               {"name", settings...}        -> 201 settings
    PATCH /queues/{q}                           {settings...}                -> 200 settings
    GET   /queues/{q}/metrics                   JSON snapshot
    GET   /queues/{q}/dead-letters?limit=N      {"dead_letters": [...]}  read-only: waiting and held letters, no receipts
    POST  /queues/{q}/messages                  {"payload", "payload_encoding", "priority", "ttl_seconds"} -> 201 {"message_id"}
                                                payload_encoding is optional; "base64" sends payload as base64 text of bytes
    POST  /queues/{q}/dequeue                   {"wait_seconds"}             -> 200 delivery, 204 if none
    POST  /queues/{q}/messages/{id}/ack         {"receipt"}                  -> 200
    POST  /queues/{q}/messages/{id}/nack        {"receipt"}                  -> 200 {"outcome"}
                                                receipt is required: the one from the delivery; a missing or non-string one gives 400
    POST  /queues/{q}/dead-letters/dequeue      {"wait_seconds"}             -> 200 dead letter with a receipt, 204 if none
                                                (204 too while workers hold max_dead_letters letters)
    POST  /queues/{q}/dead-letters/{id}/ack     {"receipt"}                  -> 200
    POST  /queues/{q}/dead-letters/{id}/nack    {"receipt"}                  -> 200 {"outcome"}
                                                dead letters are consumed like messages: a lease, then ack, or nack / timeout puts it back

Errors come back as {"error": <type>, "message": <text>} with 400, 404, 409, 413 or 429 (queue full, or too many queues).
Each request runs on its own thread (ThreadingHTTPServer); all locking is in the queues.
"""

from __future__ import annotations

import base64
import dataclasses
import json
import re
import select
import socket
import sys
import time
import traceback
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import NoReturn
from urllib.parse import parse_qs, urlsplit

from .models import (
    MAX_WAIT_SECONDS,
    DeadLetter,
    Delivery,
    InvalidArgument,
    LeaseExpired,
    MessageNotFound,
    PayloadTooLarge,
    QueueAlreadyExists,
    QueueError,
    QueueFull,
    QueueMetrics,
    QueueNotFound,
    TooManyQueues,
)
from .queue import _is_number
from .service import QueueService

MAX_BODY_BYTES = 2 * 1024 * 1024  # a JSON-escaped 256 KiB payload fits with room to spare
_LOG_ESCAPES = {c: f"\\x{c:02x}" for c in [*range(0x20), *range(0x7F, 0xA0)] if c != 0x0A}
DRAIN_BYTES = 8 * 1024 * 1024  # most of a refused body the server reads and discards before closing
DRAIN_SECONDS = 2.0  # longest it spends doing that
POLL_SLICE = 0.25  # seconds; a long poll checks this often whether its client hung up

# ----- routing: which error gives which status, which path goes to which handler -----

_STATUS = [  # checked in order, so subclasses come before their parents
    (PayloadTooLarge, HTTPStatus.REQUEST_ENTITY_TOO_LARGE),
    (InvalidArgument, HTTPStatus.BAD_REQUEST),
    (QueueNotFound, HTTPStatus.NOT_FOUND),
    (MessageNotFound, HTTPStatus.NOT_FOUND),
    (QueueAlreadyExists, HTTPStatus.CONFLICT),
    (LeaseExpired, HTTPStatus.CONFLICT),
    (QueueFull, HTTPStatus.TOO_MANY_REQUESTS),
    (TooManyQueues, HTTPStatus.TOO_MANY_REQUESTS),
]

_Q = r"(?P<queue>[A-Za-z0-9_.-]{1,80})"
_ROUTES = [
    ("GET", re.compile(r"^/healthz$"), "health"),
    ("GET", re.compile(r"^/metrics$"), "prometheus"),
    ("GET", re.compile(r"^/queues$"), "list_queues"),
    ("POST", re.compile(r"^/queues$"), "create_queue"),
    ("PATCH", re.compile(rf"^/queues/{_Q}$"), "configure_queue"),
    ("GET", re.compile(rf"^/queues/{_Q}/metrics$"), "queue_metrics"),
    ("GET", re.compile(rf"^/queues/{_Q}/dead-letters$"), "dead_letters"),
    ("POST", re.compile(rf"^/queues/{_Q}/messages$"), "enqueue"),
    ("POST", re.compile(rf"^/queues/{_Q}/dequeue$"), "dequeue"),
    ("POST", re.compile(rf"^/queues/{_Q}/messages/(?P<message_id>[A-Za-z0-9_-]{{1,64}})/(?P<action>ack|nack)$"), "settle"),
    ("POST", re.compile(rf"^/queues/{_Q}/dead-letters/dequeue$"), "dequeue_dead_letter"),
    ("POST", re.compile(rf"^/queues/{_Q}/dead-letters/(?P<message_id>[A-Za-z0-9_-]{{1,64}})/(?P<action>ack|nack)$"), "settle_dead_letter"),
]


class _HttpError(Exception):
    def __init__(self, status: HTTPStatus, message: str) -> None:
        super().__init__(message)
        self.status = status


class Handler(BaseHTTPRequestHandler):
    """One HTTP request: find the route, check the input, call QueueService, write the reply."""

    protocol_version = "HTTP/1.1"  # keep connections open between requests
    timeout = 60  # seconds a client may stay silent mid-request or between requests; long polls don't read the socket
    service: QueueService  # set by make_server
    quiet = True
    drain_body = False  # set when a request is refused without reading its body

    # ----- setup and entry points (the stdlib server calls these) -----

    def setup(self) -> None:
        super().setup()
        self.rfile = _LineRecorder(self.rfile)  # keeps the raw request and header lines for _read_body to check

    def do_GET(self) -> None:
        self._dispatch("GET")

    def do_POST(self) -> None:
        self._dispatch("POST")

    def do_PATCH(self) -> None:
        self._dispatch("PATCH")

    # ----- routing -----

    def _dispatch(self, method: str) -> None:
        url = urlsplit(self.path)
        try:
            body = self._read_body()
            path_matched = False
            for route_method, pattern, name in _ROUTES:
                match = pattern.match(url.path)
                if not match:
                    continue
                path_matched = True
                if route_method == method:
                    getattr(self, "_h_" + name)(body=body, query=parse_qs(url.query), **match.groupdict())
                    return
            if path_matched:
                raise _HttpError(HTTPStatus.METHOD_NOT_ALLOWED, f"{method} is not allowed on {url.path}")
            raise _HttpError(HTTPStatus.NOT_FOUND, f"no route for {url.path}")
        except _HttpError as exc:
            self._send_json(exc.status, {"error": exc.status.phrase, "message": str(exc)})
        except RecursionError:  # e.g. a list nested so deep that building an error message ran out of stack
            self.log_error("request nested too deeply: %s %s", method, self.path)
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": "Bad Request", "message": "request is nested too deeply"})
        except QueueError as exc:
            status = next(s for cls, s in _STATUS if isinstance(exc, cls))
            self._send_json(status, {"error": type(exc).__name__, "message": str(exc)})
        except Exception:  # a bug: answer 500 and keep serving
            self.log_error("unhandled error on %s %s\n%s", method, self.path, traceback.format_exc())
            self.close_connection = True
            self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": "InternalError", "message": "unexpected server error"})

    # ----- input checks: refusing a bad request, reading the body -----

    def _refuse_body(self, status: HTTPStatus, message: str) -> NoReturn:
        """Answer without reading the body, then hang up (see finish for why not at once)."""
        self.close_connection = True  # the unread body would otherwise be read as the next request
        self.drain_body = True
        raise _HttpError(status, message)

    def _read_body(self) -> dict:
        # The stdlib stops reading headers at a line it can't parse (a space before the colon, no colon) and
        # drops that line and all after it, maybe a Content-Length; the body would then be read as a new request.
        if self.headers.defects:
            self._refuse_body(HTTPStatus.BAD_REQUEST, "a header line is malformed")
        # The stdlib parser also accepts two forms that a proxy in front may read differently, so the raw header
        # lines are checked here: a folded header (a line starting with a space or tab; RFC 7230 3.2.4 lets a server
        # refuse it), and a lone CR inside a line, which the parser treats as a line end.
        raw_lines, self.rfile.lines = self.rfile.lines[1:], []  # [1:] skips the request line
        if any(line[:1] in (b" ", b"\t") or b"\r" in line.removesuffix(b"\n").removesuffix(b"\r") for line in raw_lines):
            self._refuse_body(HTTPStatus.BAD_REQUEST, "a header line is folded or contains a lone CR")
        if "Transfer-Encoding" in self.headers:  # only a plain Content-Length body is understood
            self._refuse_body(HTTPStatus.LENGTH_REQUIRED, "send a Content-Length; Transfer-Encoding is not supported")
        lengths = self.headers.get_all("Content-Length", [])
        # Two different Content-Lengths would let a body be read one way here and another way by a proxy in front.
        if len(lengths) > 1 or (lengths and not (lengths[0].isascii() and lengths[0].isdigit())):
            self._refuse_body(HTTPStatus.BAD_REQUEST, "send exactly one Content-Length, made of digits only")
        digits = lengths[0].lstrip("0") if lengths else ""
        length = int(digits or 0) if len(digits) <= 10 else MAX_BODY_BYTES + 1  # int() of thousands of digits would raise
        if length > MAX_BODY_BYTES:
            self._refuse_body(HTTPStatus.REQUEST_ENTITY_TOO_LARGE, f"request body over {MAX_BODY_BYTES} bytes")
        if length == 0:
            return {}
        try:
            body = json.loads(self.rfile.read(length))
        except (ValueError, RecursionError):  # not JSON, not UTF-8, an integer with too many digits, or nested too deep
            raise _HttpError(HTTPStatus.BAD_REQUEST, "request body must be JSON") from None
        if not isinstance(body, dict):
            raise _HttpError(HTTPStatus.BAD_REQUEST, "request body must be a JSON object")
        return body

    # ----- handlers -----

    def _h_health(self, **_: object) -> None:
        self._send_json(HTTPStatus.OK, {"status": "ok"})

    def _h_prometheus(self, **_: object) -> None:
        self._send(HTTPStatus.OK, self.service.prometheus().encode(), "text/plain; version=0.0.4; charset=utf-8")

    def _h_list_queues(self, **_: object) -> None:
        self._send_json(HTTPStatus.OK, {"queues": self.service.list_queues()})

    def _h_create_queue(self, body: dict, **_: object) -> None:
        settings = dict(body)
        name = settings.pop("name", None)
        config = self.service.create_queue(name, **settings)
        self._send_json(HTTPStatus.CREATED, {"name": name, **dataclasses.asdict(config)})

    def _h_configure_queue(self, body: dict, queue: str, **_: object) -> None:
        config = self.service.configure_queue(queue, **body)
        self._send_json(HTTPStatus.OK, {"name": queue, **dataclasses.asdict(config)})

    def _h_queue_metrics(self, queue: str, **_: object) -> None:
        self._send_json(HTTPStatus.OK, _metrics_json(self.service.metrics(queue)))

    def _h_dead_letters(self, queue: str, query: dict, **_: object) -> None:
        raw = query.get("limit", ["100"])[0]
        if not (raw.isascii() and raw.isdigit() and len(raw) <= 18):  # 18 digits always fit the C integer that islice needs
            raise InvalidArgument("limit must be a positive integer of at most 18 digits")
        letters = self.service.dead_letters(queue, int(raw))
        self._send_json(HTTPStatus.OK, {"dead_letters": [_dead_letter_json(d) for d in letters]})

    def _h_enqueue(self, body: dict, queue: str, **_: object) -> None:
        _only(body, {"payload", "payload_encoding", "priority", "ttl_seconds"})
        if "payload" not in body:
            raise InvalidArgument("payload is required")
        message_id = self.service.enqueue(queue, _decode_payload(body), body.get("priority", "MEDIUM"), body.get("ttl_seconds"))
        self._send_json(HTTPStatus.CREATED, {"message_id": message_id})

    def _h_dequeue(self, body: dict, queue: str, **_: object) -> None:
        _only(body, {"wait_seconds"})
        delivery = self._long_poll(self.service.dequeue, queue, body.get("wait_seconds", 0.0))
        if delivery is None:
            self._send(HTTPStatus.NO_CONTENT, b"", None)
        else:
            self._send_json(HTTPStatus.OK, _delivery_json(delivery))

    def _h_settle(self, body: dict, queue: str, message_id: str, action: str, **_: object) -> None:
        _only(body, {"receipt"})
        receipt = body.get("receipt")  # the queue refuses a missing or non-string receipt
        if action == "ack":
            self.service.ack(queue, message_id, receipt)
            self._send_json(HTTPStatus.OK, {"acked": message_id})
        else:
            self._send_json(HTTPStatus.OK, {"outcome": self.service.nack(queue, message_id, receipt)})

    def _h_dequeue_dead_letter(self, body: dict, queue: str, **_: object) -> None:
        _only(body, {"wait_seconds"})
        letter = self._long_poll(self.service.dequeue_dead_letter, queue, body.get("wait_seconds", 0.0))
        if letter is None:
            self._send(HTTPStatus.NO_CONTENT, b"", None)
        else:
            self._send_json(HTTPStatus.OK, {**_dead_letter_json(letter), "receipt": letter.receipt})

    def _h_settle_dead_letter(self, body: dict, queue: str, message_id: str, action: str, **_: object) -> None:
        _only(body, {"receipt"})
        receipt = body.get("receipt")  # the queue refuses a missing or non-string receipt
        if action == "ack":
            self.service.ack_dead_letter(queue, message_id, receipt)
            self._send_json(HTTPStatus.OK, {"acked": message_id})
        else:
            self._send_json(HTTPStatus.OK, {"outcome": self.service.nack_dead_letter(queue, message_id, receipt)})

    # ----- long poll -----

    def _long_poll(self, dequeue, queue: str, wait: object):
        """Dequeue (main or dead-letter, as passed in), waiting in slices of at most POLL_SLICE seconds and stopping early if the client hung up.

        Without this, a client that gave up mid-wait would still be handed the next message, which
        then sits hidden until its lease runs out and uses up one of its attempts. A client that
        hangs up less than one slice before a message arrives can still be leased it; the lease
        timeout covers that, as with SQS long polling.
        """
        if not _is_number(wait) or not 0 <= wait <= MAX_WAIT_SECONDS:
            raise InvalidArgument(f"wait_seconds must be between 0 and {MAX_WAIT_SECONDS}")
        give_up_at = time.monotonic() + wait
        while True:
            remaining = max(give_up_at - time.monotonic(), 0.0)
            delivery = dequeue(queue, min(remaining, POLL_SLICE))
            if delivery is not None or remaining <= POLL_SLICE or self._client_gone():
                return delivery

    def _client_gone(self) -> bool:
        try:
            readable, _, _ = select.select([self.connection], [], [], 0)
            return bool(readable) and self.connection.recv(1, socket.MSG_PEEK) == b""
        except OSError:
            return True

    # ----- responses -----

    def _send_json(self, status: HTTPStatus, obj: object) -> None:
        self._send(status, json.dumps(obj).encode(), "application/json")

    def _send(self, status: HTTPStatus, data: bytes, content_type: str | None) -> None:
        self.send_response(status)
        if content_type:
            self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(data)))
        if self.close_connection:
            self.send_header("Connection", "close")  # tell the client the server is hanging up
        self.end_headers()
        self.wfile.write(data)

    # ----- refused requests: hang up after the reply -----

    def finish(self) -> None:
        super().finish()  # sends the reply
        if self.drain_body:
            self._drain_body()

    def _drain_body(self) -> None:
        """After a refusal: stop sending, then read and throw away what the client is still sending.

        Closing a socket that still holds unread data makes the OS reset the connection, and the
        client can lose the reply (it sees a broken pipe instead of the 413). Both caps are needed,
        or a client could keep this thread reading for ever. Past a cap the server closes anyway, so a client
        that sends more than DRAIN_BYTES, or sends slowly, can still get a reset.
        """
        deadline = time.monotonic() + DRAIN_SECONDS
        left = DRAIN_BYTES
        try:
            self.connection.shutdown(socket.SHUT_WR)  # the client reads the reply, then end-of-stream
            while left > 0:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                self.connection.settimeout(remaining)
                chunk = self.connection.recv(min(65536, left))
                if not chunk:  # the client has finished sending and closed
                    break
                left -= len(chunk)
        except OSError:  # the wait ran out, or the client reset the connection
            pass

    # ----- logging -----

    def log_message(self, format: str, *args: object) -> None:  # noqa: A002 (stdlib signature)
        if not self.quiet:
            super().log_message(format, *args)

    def log_error(self, format: str, *args: object) -> None:  # noqa: A002
        # Errors print even when quiet. Control characters from the request (e.g. ESC in a query
        # string) are escaped so they can't forge log lines or drive the terminal; tracebacks keep "\n".
        message = (format % args).translate(_LOG_ESCAPES)
        sys.stderr.write(f"{self.address_string()} - {message}\n")


# ----- input checks: the raw request lines -----

class _LineRecorder:
    """Wraps the request stream: every call passes through, and the lines read with readline are kept."""

    def __init__(self, stream) -> None:
        self._stream = stream
        self.lines: list[bytes] = []

    def readline(self, *args: int) -> bytes:
        line = self._stream.readline(*args)
        self.lines.append(line)
        return line

    def __getattr__(self, name: str):
        return getattr(self._stream, name)


# ----- server -----

class _Server(ThreadingHTTPServer):
    """ThreadingHTTPServer with a longer accept backlog."""

    request_queue_size = 128  # the default of 5 made busy clients wait for a SYN retransmit (0.6 to 2 s) in connection setup


def make_server(service: QueueService, host: str = "127.0.0.1", port: int = 8080, quiet: bool = True) -> ThreadingHTTPServer:
    handler = type("BoundHandler", (Handler,), {"service": service, "quiet": quiet})
    server = _Server((host, port), handler)
    server.daemon_threads = True
    return server


# ----- input checks: the fields of a request body -----

def _only(body: dict, allowed: set[str]) -> None:
    unknown = set(body) - allowed
    if unknown:
        raise InvalidArgument(f"unknown fields: {sorted(unknown)}")


def _decode_payload(body: dict) -> object:
    """The payload to enqueue: as sent, or the bytes behind it when payload_encoding is "base64"."""
    if "payload_encoding" not in body:
        return body["payload"]
    if body["payload_encoding"] != "base64":
        raise InvalidArgument(f'payload_encoding must be "base64" when given, got {body["payload_encoding"]!r}')
    if not isinstance(body["payload"], str):
        raise InvalidArgument("payload must be a string of base64 text when payload_encoding is base64")
    try:
        return base64.b64decode(body["payload"], validate=True)
    except ValueError:  # bad characters or padding (binascii.Error), or non-ASCII text
        raise InvalidArgument("payload is not valid base64") from None


# ----- responses: how data is written as JSON -----

def _payload_json(payload: bytes | str) -> dict:
    if isinstance(payload, bytes):
        return {"payload": base64.b64encode(payload).decode(), "payload_encoding": "base64"}
    return {"payload": payload}


def _delivery_json(d: Delivery) -> dict:
    return {"message_id": d.message_id, **_payload_json(d.payload), "priority": d.priority.name, "receipt": d.receipt, "attempt": d.attempt}


def _dead_letter_json(d: DeadLetter) -> dict:
    return {"message_id": d.message_id, **_payload_json(d.payload), "priority": d.priority.name, "attempts": d.attempts, "reason": d.reason}


def _metrics_json(m: QueueMetrics) -> dict:
    out = {f.name: getattr(m, f.name) for f in dataclasses.fields(m) if f.name != "config"}
    out["config"] = dataclasses.asdict(m.config)
    out["wait_seconds"] = {p: dataclasses.asdict(h) for p, h in m.wait_seconds.items()}
    return out
