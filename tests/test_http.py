"""The HTTP layer: routes, status codes and JSON shapes, against a real server on a free port."""

import http.client
import json
import socket
import time
import threading
import urllib.error
import urllib.request

import pytest

from pqs import QueueService, http_api, service as service_module
from pqs.http_api import MAX_BODY_BYTES, make_server
from pqs.models import MAX_PAYLOAD_BYTES
from tests.conftest import FakeClock


def _start_api():
    """Start a server on a free port. Returns the call helper and the function that stops the server."""
    clock = FakeClock()
    service = QueueService(clock)
    server = make_server(service, port=0)
    thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
    thread.start()
    base = f"http://127.0.0.1:{server.server_address[1]}"

    def call(method, path, body=None, raw=None):
        data = raw if raw is not None else (None if body is None else json.dumps(body).encode())
        req = urllib.request.Request(base + path, data=data, method=method, headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                text = resp.read().decode()
                ctype = resp.headers.get("Content-Type", "")
                return resp.status, (json.loads(text) if "json" in ctype and text else text)
        except urllib.error.HTTPError as err:
            return err.code, json.loads(err.read().decode())

    def stop():
        server.shutdown()
        server.server_close()
        thread.join(10)

    call.clock = clock
    call.port = server.server_address[1]
    call.service = service
    return call, stop


@pytest.fixture
def api():
    call, stop = _start_api()
    yield call
    stop()


@pytest.fixture(scope="module")
def shared_api():
    """One server (with a queue "jobs") for a whole table of requests, so each cell does not start its own.

    For tests that don't need a clean service: they must not count on what is stored or on the clock.
    """
    call, stop = _start_api()
    call("POST", "/queues", {"name": "jobs"})
    yield call
    stop()


def test_full_flow_enqueue_dequeue_ack(api):
    assert api("POST", "/queues", {"name": "jobs", "visibility_timeout": 10, "max_redeliveries": 1})[0] == 201
    status, body = api("POST", "/queues/jobs/messages", {"payload": "hello", "priority": "HIGH"})
    assert status == 201
    mid = body["message_id"]
    status, d = api("POST", "/queues/jobs/dequeue", {})
    assert status == 200
    assert (d["message_id"], d["payload"], d["priority"], d["attempt"]) == (mid, "hello", "HIGH", 1)
    assert api("POST", f"/queues/jobs/messages/{mid}/ack", {"receipt": d["receipt"]}) == (200, {"acked": mid})
    assert api("POST", "/queues/jobs/dequeue", {}) == (204, "")
    status, m = api("GET", "/queues/jobs/metrics")
    assert status == 200 and m["acked_total"]["HIGH"] == 1 and m["config"]["visibility_timeout"] == 10


def test_timeout_redelivery_dead_letter_and_conflicts(api):
    api("POST", "/queues", {"name": "jobs", "visibility_timeout": 10, "max_redeliveries": 0})
    mid = api("POST", "/queues/jobs/messages", {"payload": "poison"})[1]["message_id"]
    d = api("POST", "/queues/jobs/dequeue", {})[1]
    api.clock.advance(10)
    status, err = api("POST", f"/queues/jobs/messages/{mid}/ack", {"receipt": d["receipt"]})
    assert (status, err["error"]) == (409, "LeaseExpired")
    status, body = api("GET", "/queues/jobs/dead-letters?limit=5")
    assert status == 200 and [x["message_id"] for x in body["dead_letters"]] == [mid]


def test_nack_returns_the_outcome(api):
    api("POST", "/queues", {"name": "jobs"})
    mid = api("POST", "/queues/jobs/messages", {"payload": "x"})[1]["message_id"]
    receipt = api("POST", "/queues/jobs/dequeue", {})[1]["receipt"]
    assert api("POST", f"/queues/jobs/messages/{mid}/nack", {"receipt": receipt}) == (200, {"outcome": "requeued"})


def test_dead_letters_are_dequeued_acked_and_nacked_over_http(api):
    api("POST", "/queues", {"name": "jobs", "visibility_timeout": 10, "max_redeliveries": 0})
    assert api("POST", "/queues/jobs/dead-letters/dequeue", {}) == (204, "")
    mid = api("POST", "/queues/jobs/messages", {"payload": "poison", "priority": "LOW"})[1]["message_id"]
    d = api("POST", "/queues/jobs/dequeue", {})[1]
    assert api("POST", f"/queues/jobs/messages/{mid}/nack", {"receipt": d["receipt"]}) == (200, {"outcome": "dead_lettered"})
    status, first = api("POST", "/queues/jobs/dead-letters/dequeue", {"wait_seconds": 0})
    assert status == 200 and set(first) == {"message_id", "payload", "priority", "attempts", "reason", "receipt"}
    assert (first["message_id"], first["payload"], first["priority"], first["attempts"], first["reason"]) == (mid, "poison", "LOW", 1, "nack")
    status, err = api("POST", f"/queues/jobs/messages/{mid}/ack", {"receipt": first["receipt"]})  # the main route refuses it
    assert (status, err["error"]) == (409, "LeaseExpired")
    status, body = api("GET", "/queues/jobs/dead-letters")
    assert status == 200 and "receipt" not in body["dead_letters"][0]  # the read-only list never shows one
    assert api("POST", f"/queues/jobs/dead-letters/{mid}/nack", {"receipt": first["receipt"]}) == (200, {"outcome": "requeued"})
    status, err = api("POST", f"/queues/jobs/dead-letters/{mid}/ack", {"receipt": first["receipt"]})
    assert (status, err["error"]) == (409, "LeaseExpired")  # back in line, not held
    second = api("POST", "/queues/jobs/dead-letters/dequeue", {})[1]
    status, err = api("POST", f"/queues/jobs/dead-letters/{mid}/ack", {"receipt": first["receipt"]})
    assert (status, err["error"]) == (409, "StaleReceipt")
    assert api("POST", f"/queues/jobs/dead-letters/{mid}/ack", {"receipt": second["receipt"]}) == (200, {"acked": mid})
    status, err = api("POST", f"/queues/jobs/dead-letters/{mid}/ack", {"receipt": second["receipt"]})
    assert (status, err["error"]) == (404, "MessageNotFound")
    m = api("GET", "/queues/jobs/metrics")[1]
    assert (m["dead_letters"], m["dead_letters_in_flight"], m["dead_letters_consumed_total"]) == (0, 0, 1)


def test_at_the_held_limit_the_dead_letter_dequeue_answers_like_an_empty_line(api):
    api("POST", "/queues", {"name": "jobs", "max_redeliveries": 0, "max_dead_letters": 1})
    for payload in ("a", "b"):
        api("POST", "/queues/jobs/messages", {"payload": payload})
        d = api("POST", "/queues/jobs/dequeue", {})[1]
        api("POST", f"/queues/jobs/messages/{d['message_id']}/nack", {"receipt": d["receipt"]})
        if payload == "a":
            held = api("POST", "/queues/jobs/dead-letters/dequeue", {})[1]  # 1 held: the limit
    assert api("POST", "/queues/jobs/dead-letters/dequeue", {}) == (204, "")  # b waits, but nothing more is handed out
    m = api("GET", "/queues/jobs/metrics")[1]
    assert (m["dead_letters"], m["dead_letters_in_flight"]) == (2, 1)
    api("POST", f"/queues/jobs/dead-letters/{held['message_id']}/ack", {"receipt": held["receipt"]})
    status, letter = api("POST", "/queues/jobs/dead-letters/dequeue", {})
    assert (status, letter["payload"]) == (200, "b")


def test_a_dead_lettered_binary_message_is_delivered_as_base64(api):
    api("POST", "/queues", {"name": "jobs", "max_redeliveries": 0})
    api("POST", "/queues/jobs/messages", {"payload": "/w==", "payload_encoding": "base64"})
    d = api("POST", "/queues/jobs/dequeue", {})[1]
    api("POST", f"/queues/jobs/messages/{d['message_id']}/nack", {"receipt": d["receipt"]})
    letter = api("POST", "/queues/jobs/dead-letters/dequeue", {})[1]
    assert (letter["payload"], letter["payload_encoding"]) == ("/w==", "base64")


@pytest.mark.parametrize("action", ["ack", "nack"])
@pytest.mark.parametrize("body", [{}, {"receipt": None}, {"receipt": ""}, {"receipt": 7}, {"receipt": ["r"]}], ids=["missing", "null", "empty", "int", "list"])
def test_ack_and_nack_without_a_receipt_are_refused_and_change_nothing(api, action, body):
    api("POST", "/queues", {"name": "jobs", "visibility_timeout": 10})
    mid = api("POST", "/queues/jobs/messages", {"payload": "x"})[1]["message_id"]
    first = api("POST", "/queues/jobs/dequeue", {})[1]
    api.clock.advance(10)
    second = api("POST", "/queues/jobs/dequeue", {})[1]  # redelivered: the first holder is now late
    status, err = api("POST", f"/queues/jobs/messages/{mid}/{action}", body)
    assert (status, err["error"]) == (400, "InvalidArgument") and set(err) == {"error", "message"}
    assert api("GET", "/queues/jobs/metrics")[1]["in_flight"] == 1  # nothing changed
    status, err = api("POST", f"/queues/jobs/messages/{mid}/{action}", {"receipt": first["receipt"]})
    assert (status, err["error"]) == (409, "StaleReceipt")
    assert api("POST", f"/queues/jobs/messages/{mid}/ack", {"receipt": second["receipt"]}) == (200, {"acked": mid})


def test_prometheus_endpoint(api):
    api("POST", "/queues", {"name": "jobs"})
    api("POST", "/queues/jobs/messages", {"payload": "x", "priority": "LOW"})
    status, text = api("GET", "/metrics")
    assert status == 200
    assert 'pq_messages_ready{queue="jobs",priority="LOW"} 1' in text


def test_a_full_queue_answers_429(api):
    api("POST", "/queues", {"name": "jobs", "max_messages": 1})
    assert api("POST", "/queues/jobs/messages", {"payload": "x"})[0] == 201
    status, err = api("POST", "/queues/jobs/messages", {"payload": "y"})
    assert (status, err["error"]) == (429, "QueueFull")
    assert api("GET", "/queues/jobs/metrics")[1]["rejected_total"] == 1


def test_metrics_json_includes_the_wait_histogram(api):
    api("POST", "/queues", {"name": "jobs"})
    api("POST", "/queues/jobs/messages", {"payload": "x", "priority": "HIGH"})
    api.clock.advance(2)
    api("POST", "/queues/jobs/dequeue", {})
    status, m = api("GET", "/queues/jobs/metrics")
    high = m["wait_seconds"]["HIGH"]
    assert status == 200 and len(high["cumulative_counts"]) == len(high["bounds"]) + 1
    assert (high["cumulative_counts"][-1], high["sum"], high["count"], m["wait_seconds"]["LOW"]["count"]) == (1, 2.0, 1, 0)


def test_admin_routes(api):
    api("POST", "/queues", {"name": "b"})
    api("POST", "/queues", {"name": "a"})
    assert api("GET", "/queues") == (200, {"queues": ["a", "b"]})
    status, body = api("PATCH", "/queues/a", {"visibility_timeout": 99})
    assert status == 200 and body["visibility_timeout"] == 99
    assert api("GET", "/healthz") == (200, {"status": "ok"})


@pytest.mark.parametrize(
    "method, path, body, status, error",
    [
        ("POST", "/queues", {"name": "jobs"}, 409, "QueueAlreadyExists"),
        ("POST", "/queues", {"name": "x", "colour": "red"}, 400, "InvalidArgument"),
        ("POST", "/queues/nope/messages", {"payload": "x"}, 404, "QueueNotFound"),
        ("POST", "/queues/jobs/messages", {"priority": "HIGH"}, 400, "InvalidArgument"),
        ("POST", "/queues/jobs/messages", {"payload": "x", "priority": "URGENT"}, 400, "InvalidArgument"),
        ("POST", "/queues/jobs/messages", {"payload": "x", "extra": 1}, 400, "InvalidArgument"),
        ("POST", "/queues/jobs/messages", {"payload": 5}, 400, "InvalidArgument"),
        ("POST", "/queues/jobs/messages", {"payload": "x" * 300_000}, 413, "PayloadTooLarge"),
        ("POST", "/queues/jobs/dequeue", {"wait_seconds": 999}, 400, "InvalidArgument"),
        ("POST", "/queues/jobs/messages/abc/ack", {"receipt": "r"}, 404, "MessageNotFound"),
        ("POST", "/queues/jobs/messages/abc/ack", {}, 400, "InvalidArgument"),
        ("POST", "/queues/jobs/messages/abc/ack", {"receipt": 7}, 400, "InvalidArgument"),
        ("POST", "/queues/jobs/dead-letters/dequeue", {"wait_seconds": 999}, 400, "InvalidArgument"),
        ("POST", "/queues/jobs/dead-letters/dequeue", {"wait_seconds": -1}, 400, "InvalidArgument"),
        ("POST", "/queues/jobs/dead-letters/dequeue", {"extra": 1}, 400, "InvalidArgument"),
        ("POST", "/queues/nope/dead-letters/dequeue", {}, 404, "QueueNotFound"),
        ("GET", "/queues/jobs/dead-letters/dequeue", None, 405, "Method Not Allowed"),
        ("POST", "/queues/jobs/dead-letters/abc/ack", {"receipt": "r"}, 404, "MessageNotFound"),
        ("POST", "/queues/jobs/dead-letters/abc/nack", {"receipt": "r"}, 404, "MessageNotFound"),
        ("POST", "/queues/jobs/dead-letters/abc/ack", {}, 400, "InvalidArgument"),
        ("POST", "/queues/jobs/dead-letters/abc/nack", {"receipt": None}, 400, "InvalidArgument"),
        ("POST", "/queues/jobs/dead-letters/abc/ack", {"receipt": 7}, 400, "InvalidArgument"),
        ("POST", "/queues/jobs/dead-letters/abc/ack", {"receipt": "r", "extra": 1}, 400, "InvalidArgument"),
        ("GET", "/queues/jobs/dead-letters?limit=x", None, 400, "InvalidArgument"),
        ("GET", "/nowhere", None, 404, "Not Found"),
        ("DELETE", "/queues", None, 501, None),
        ("GET", "/queues/jobs/messages", None, 405, "Method Not Allowed"),
    ],
)
def test_errors(shared_api, method, path, body, status, error):
    got_status, got = shared_api(method, path, body) if method != "DELETE" else _delete(shared_api, path)
    assert got_status == status
    if error:
        assert got["error"] == error


def _delete(api, path):
    try:
        return api("DELETE", path)
    except json.JSONDecodeError:  # the stdlib's own 501 page is HTML
        return 501, None


def test_bad_json_and_huge_bodies_are_rejected(api):
    api("POST", "/queues", {"name": "jobs"})
    status, err = api("POST", "/queues/jobs/messages", raw=b"{not json")
    assert (status, err["message"]) == (400, "request body must be JSON")
    status, err = api("POST", "/queues/jobs/messages", raw=b"[1, 2]")
    assert status == 400
    # Announce a body over the limit and send none: the server must answer 413 without reading it.
    conn = http.client.HTTPConnection("127.0.0.1", api.port, timeout=10)
    conn.putrequest("POST", "/queues/jobs/messages")
    conn.putheader("Content-Length", str(MAX_BODY_BYTES + 1))
    conn.endheaders()
    assert conn.getresponse().status == 413
    conn.close()


@pytest.mark.parametrize("length", ["-1", "abc"])
def test_bad_content_length_is_rejected_without_reading(api, length):
    api("POST", "/queues", {"name": "jobs"})
    conn = http.client.HTTPConnection("127.0.0.1", api.port, timeout=10)
    conn.putrequest("POST", "/queues/jobs/messages")
    conn.putheader("Content-Length", length)
    conn.endheaders()
    resp = conn.getresponse()
    assert (resp.status, json.loads(resp.read())["error"]) == (400, "Bad Request")
    conn.close()


# ----- found in review -----


@pytest.mark.parametrize(
    "method, path, body",
    [
        ("PATCH", "/queues/jobs", {"name": "x"}),
        ("POST", "/queues", {"name": "a", "self": 1}),
        ("POST", "/queues/jobs/messages", {"payload": "\ud800"}),
        ("GET", "/queues/jobs/dead-letters?limit=%C2%B2", None),
    ],
)
def test_odd_inputs_get_400_not_500(api, method, path, body):
    api("POST", "/queues", {"name": "jobs"})
    status, err = api(method, path, body)
    assert (status, err["error"]) == (400, "InvalidArgument")


def test_chunked_body_is_refused_and_the_connection_closed(api):
    api("POST", "/queues", {"name": "jobs"})
    conn = http.client.HTTPConnection("127.0.0.1", api.port, timeout=10)
    conn.request("POST", "/queues/jobs/messages", body=iter([b'{"payload": "x"}']), encode_chunked=True,
                 headers={"Transfer-Encoding": "chunked"})
    resp = conn.getresponse()
    assert resp.status == 411
    assert resp.getheader("Connection") == "close"
    conn.close()
    assert api("GET", "/queues/jobs/metrics")[1]["enqueued_total"]["MEDIUM"] == 0


def test_a_client_that_hangs_up_mid_wait_is_not_given_a_message(api):
    api("POST", "/queues", {"name": "jobs"})
    sock = socket.create_connection(("127.0.0.1", api.port))
    body = b'{"wait_seconds": 10}'
    sock.sendall(b"POST /queues/jobs/dequeue HTTP/1.1\r\nHost: x\r\nContent-Length: %d\r\n\r\n%s" % (len(body), body))
    time.sleep(0.2)
    sock.close()  # gave up waiting
    time.sleep(0.8)  # the server notices at the end of its current wait slice (0.25 s)
    api("POST", "/queues/jobs/messages", {"payload": "x"})
    status, d = api("POST", "/queues/jobs/dequeue", {})
    assert (status, d["attempt"]) == (200, 1)


def test_a_client_that_hangs_up_mid_wait_is_not_given_a_dead_letter(api):
    api("POST", "/queues", {"name": "jobs", "max_redeliveries": 0})
    sock = socket.create_connection(("127.0.0.1", api.port))
    body = b'{"wait_seconds": 10}'
    sock.sendall(b"POST /queues/jobs/dead-letters/dequeue HTTP/1.1\r\nHost: x\r\nContent-Length: %d\r\n\r\n%s" % (len(body), body))
    time.sleep(0.2)
    sock.close()  # gave up waiting
    time.sleep(0.8)  # the server notices at the end of its current wait slice (0.25 s)
    mid = api("POST", "/queues/jobs/messages", {"payload": "x"})[1]["message_id"]
    d = api("POST", "/queues/jobs/dequeue", {})[1]
    api("POST", f"/queues/jobs/messages/{mid}/nack", {"receipt": d["receipt"]})
    status, letter = api("POST", "/queues/jobs/dead-letters/dequeue", {})
    assert (status, letter["message_id"]) == (200, mid)  # not leased to the client that left


def test_unexpected_errors_return_500_and_are_logged(api, monkeypatch, capsys):
    def boom():
        raise RuntimeError("kaboom")

    monkeypatch.setattr(api.service, "list_queues", boom)
    status, err = api("GET", "/queues")
    assert (status, err["error"]) == (500, "InternalError")
    assert "RuntimeError: kaboom" in capsys.readouterr().err


def test_long_poll_over_http_returns_a_message_that_arrives_mid_wait(api):
    api("POST", "/queues", {"name": "jobs"})
    got = []

    def consume():
        start = time.monotonic()
        status, d = api("POST", "/queues/jobs/dequeue", {"wait_seconds": 2})
        got.append((status, d["payload"], time.monotonic() - start))

    t = threading.Thread(target=consume, daemon=True)
    t.start()
    time.sleep(0.6)
    api("POST", "/queues/jobs/messages", {"payload": "late"})
    t.join(10)
    status, payload, waited = got[0]
    assert (status, payload) == (200, "late") and 0.5 < waited < 1.5


def test_control_characters_from_the_request_are_escaped_in_the_error_log(api, monkeypatch, capsys):
    def boom():
        raise RuntimeError("kaboom")

    monkeypatch.setattr(api.service, "list_queues", boom)
    sock = socket.create_connection(("127.0.0.1", api.port))
    sock.sendall(b"GET /queues?x=\x1b[2J\x07 HTTP/1.1\r\nHost: x\r\nContent-Length: 0\r\n\r\n")
    assert sock.recv(100).startswith(b"HTTP/1.1 500")
    sock.close()
    err = capsys.readouterr().err
    assert "\\x1b[2J\\x07" in err and "\x1b" not in err and "\x07" not in err


# ----- binary payloads: payload_encoding "base64" -----

BINARY = b"\xff\xfe\x00\x80"  # not valid UTF-8, so it could not be sent as a JSON string
BINARY_B64 = "//4AgA=="


def test_binary_payload_round_trips_as_base64(api):
    api("POST", "/queues", {"name": "jobs"})
    status, _ = api("POST", "/queues/jobs/messages", {"payload": BINARY_B64, "payload_encoding": "base64"})
    assert status == 201
    status, d = api("POST", "/queues/jobs/dequeue", {})
    assert (status, d["payload"], d["payload_encoding"]) == (200, BINARY_B64, "base64")


def test_text_payload_has_no_payload_encoding_in_the_response(api):
    api("POST", "/queues", {"name": "jobs"})
    api("POST", "/queues/jobs/messages", {"payload": "hello"})
    status, d = api("POST", "/queues/jobs/dequeue", {})
    assert (status, d["payload"]) == (200, "hello")
    assert "payload_encoding" not in d


@pytest.mark.parametrize(
    "body",
    [
        {"payload": "not base64!", "payload_encoding": "base64"},
        {"payload": "//4AgA", "payload_encoding": "base64"},  # padding missing
        {"payload": "café", "payload_encoding": "base64"},  # not ASCII
        {"payload": BINARY_B64, "payload_encoding": "hex"},
        {"payload": BINARY_B64, "payload_encoding": None},
        {"payload": 5, "payload_encoding": "base64"},
        {"payload": ["a"], "payload_encoding": "base64"},
    ],
)
def test_bad_base64_requests_get_400_not_500(api, body):
    api("POST", "/queues", {"name": "jobs"})
    status, err = api("POST", "/queues/jobs/messages", body)
    assert (status, err["error"]) == (400, "InvalidArgument")
    assert api("GET", "/queues/jobs/metrics")[1]["enqueued_total"]["MEDIUM"] == 0


def test_size_limit_is_judged_on_the_decoded_bytes(api):
    api("POST", "/queues", {"name": "jobs", "max_payload_bytes": 4})
    # 4 bytes are 8 characters of base64, so a limit on the text would refuse this one.
    assert api("POST", "/queues/jobs/messages", {"payload": BINARY_B64, "payload_encoding": "base64"})[0] == 201
    five = "//4AgAE="  # b"\xff\xfe\x00\x80\x01"
    status, err = api("POST", "/queues/jobs/messages", {"payload": five, "payload_encoding": "base64"})
    assert (status, err["error"]) == (413, "PayloadTooLarge")


def test_a_dead_lettered_binary_message_shows_as_base64(api):
    api("POST", "/queues", {"name": "jobs", "visibility_timeout": 10, "max_redeliveries": 0})
    mid = api("POST", "/queues/jobs/messages", {"payload": BINARY_B64, "payload_encoding": "base64"})[1]["message_id"]
    api("POST", "/queues/jobs/dequeue", {})
    api.clock.advance(10)  # the lease runs out with no redeliveries left
    status, body = api("GET", "/queues/jobs/dead-letters")
    assert status == 200
    assert [(x["message_id"], x["payload"], x["payload_encoding"]) for x in body["dead_letters"]] == [(mid, BINARY_B64, "base64")]


# ----- hostile numbers and JSON: always a 4xx answer, never a 500 or a traceback in the log -----

# Raw JSON text, because json.dumps cannot write 1e999 or a 5000-digit integer. The second item is
# the same value as it would appear in a query string.
HOSTILE = {
    "huge int": ("1" + "0" * 1000, "1" + "0" * 1000),  # too big for a float
    "5000 digits": ("9" * 5000, "9" * 5000),  # past Python's limit for turning digits into an int
    "infinity": ("1e999", "1e999"),  # Python's JSON reads this as float("inf")
    "NaN": ("NaN", "NaN"),
    "negative": ("-1", "-1"),
    "true": ("true", "true"),
    "string": ('"abc"', "abc"),
    "null": ("null", "null"),
    "list": ("[[1]]", "%5B%5B1%5D%5D"),
}
INT_SETTINGS = ["max_redeliveries", "max_payload_bytes", "max_dead_letters", "max_messages"]
# method, path, numeric field: every number a client can send, on every route that takes one.
NUMERIC_FIELDS = (
    [("POST", "/queues", f) for f in ["visibility_timeout", *INT_SETTINGS]]
    + [("PATCH", "/queues/jobs", f) for f in ["visibility_timeout", *INT_SETTINGS]]
    + [
        ("POST", "/queues/jobs/messages", "ttl_seconds"),
        ("POST", "/queues/jobs/dequeue", "wait_seconds"),
        ("POST", "/queues/jobs/dead-letters/dequeue", "wait_seconds"),
        ("GET", "/queues/jobs/dead-letters", "limit"),
    ]
)
# Not errors: a plain-integer setting may be any size of integer (a huge limit just never bites), except
# max_payload_bytes, which has a ceiling (MAX_PAYLOAD_BYTES) so a huge one is a 400; and a null ttl_seconds means "never expires".
ACCEPTED = {(f, "huge int") for f in INT_SETTINGS if f != "max_payload_bytes"} | {("ttl_seconds", "null")}


def test_max_payload_bytes_cannot_be_set_above_the_ceiling(api):
    assert api("POST", "/queues", {"name": "at-ceiling", "max_payload_bytes": MAX_PAYLOAD_BYTES})[0] == 201
    status, err = api("POST", "/queues", {"name": "over", "max_payload_bytes": MAX_PAYLOAD_BYTES + 1})
    assert (status, err["error"]) == (400, "InvalidArgument")
    assert api("GET", "/queues") == (200, {"queues": ["at-ceiling"]})  # the refused queue was not created
    status, err = api("PATCH", "/queues/at-ceiling", {"max_payload_bytes": MAX_PAYLOAD_BYTES + 1})
    assert (status, err["error"]) == (400, "InvalidArgument")
    assert api("GET", "/queues/at-ceiling/metrics")[1]["config"]["max_payload_bytes"] == MAX_PAYLOAD_BYTES


def test_settings_and_metrics_json_include_the_byte_budget(api):
    status, settings = api("POST", "/queues", {"name": "jobs", "max_bytes": 1000})
    assert (status, settings["max_bytes"]) == (201, 1000)
    assert api("PATCH", "/queues/jobs", {"max_bytes": 2000})[1]["max_bytes"] == 2000
    api("POST", "/queues/jobs/messages", {"payload": "héllo"})  # 6 bytes in UTF-8
    status, m = api("GET", "/queues/jobs/metrics")
    assert (status, m["stored_bytes"], m["config"]["max_bytes"]) == (200, 6, 2000)


@pytest.mark.parametrize("value_name", HOSTILE)
@pytest.mark.parametrize("method, path, field", NUMERIC_FIELDS, ids=[f"{m} {p} {f}" for m, p, f in NUMERIC_FIELDS])
def test_hostile_numbers_get_4xx_not_500(shared_api, capfd, method, path, field, value_name):
    json_text, query_text = HOSTILE[value_name]
    if field == "limit":
        status, body = shared_api(method, f"{path}?limit={query_text}")
    else:
        # The server is shared, so a queue made by a cell needs a name of its own (a taken name would answer 409, a 4xx).
        others = {"/queues": f'"name": "new-{field}-{value_name.replace(" ", "-")}", ', "/queues/jobs/messages": '"payload": "x", '}.get(path, "")
        status, body = shared_api(method, path, raw=f'{{{others}"{field}": {json_text}}}'.encode())
    if (field, value_name) in ACCEPTED:
        assert status in (200, 201)
        assert shared_api("GET", "/queues/jobs/metrics")[0] == 200  # and what was stored is usable
        assert shared_api("GET", "/metrics")[0] == 200
    else:
        assert 400 <= status < 500 and set(body) == {"error", "message"}
    err = capfd.readouterr().err  # the server logs a traceback on any 500
    assert "Traceback" not in err and "unhandled error" not in err


DEEP = "[" * 200_000 + "]" * 200_000  # about 400 KB, under the body limit
NESTED_IN = '{"payload": "x", "%s": ' + "[" * 70_000 + "]" * 70_000 + "}"  # parses, but is too deep to print in an error message


@pytest.mark.parametrize(
    "raw",
    [DEEP, NESTED_IN % "priority", NESTED_IN % "payload_encoding", '{"payload": "x", "priority": ' + DEEP + "}"],
    ids=["whole body", "priority 70k deep", "payload_encoding 70k deep", "priority 200k deep"],
)
def test_deeply_nested_bodies_get_400_not_500(shared_api, capfd, raw):
    status, body = shared_api("POST", "/queues/jobs/messages", raw=raw.encode())
    assert 400 <= status < 500 and set(body) == {"error", "message"}
    err = capfd.readouterr().err
    assert "Traceback" not in err and "unhandled error" not in err


def test_a_request_that_runs_out_of_stack_is_answered_400_and_logged_without_a_traceback(shared_api, capfd, monkeypatch):
    def too_deep():  # what a very deep body can cause; how deep it must be to do so depends on the Python version
        raise RecursionError

    monkeypatch.setattr(shared_api.service, "list_queues", too_deep)
    status, body = shared_api("GET", "/queues")
    assert (status, body["message"]) == (400, "request is nested too deeply")
    err = capfd.readouterr().err
    assert "request nested too deeply: GET /queues" in err and "Traceback" not in err


@pytest.mark.parametrize("limit, status", [("9" * 18, 200), ("9" * 19, 400), ("9223372036854775808", 400), ("0", 400)])
def test_dead_letter_limit_is_bounded_before_it_is_converted(api, limit, status):
    api("POST", "/queues", {"name": "jobs"})
    assert api("GET", f"/queues/jobs/dead-letters?limit={limit}")[0] == status


# ----- request framing: one Content-Length, digits only -----


def raw_exchange(port, request, wait=3.0):
    """Send raw bytes and read until the server closes. Returns (everything received, whether it closed)."""
    sock = socket.create_connection(("127.0.0.1", port), timeout=wait)
    sock.sendall(request)
    received = b""
    try:
        while chunk := sock.recv(65536):
            received += chunk
        closed = True
    except TimeoutError:  # the server kept the connection open
        closed = False
    sock.close()
    return received, closed


def test_two_content_lengths_are_refused_and_nothing_is_smuggled(api):
    api("POST", "/queues", {"name": "jobs"})
    body = b"{}   GET /healthz HTTP/1.1\r\nHost: x\r\n\r\n"  # a server that believes the first length (5) sees two requests
    request = b"POST /queues/jobs/dequeue HTTP/1.1\r\nHost: x\r\nContent-Length: 5\r\nContent-Length: %d\r\n\r\n%s" % (len(body), body)
    reply, closed = raw_exchange(api.port, request)
    assert reply.count(b"HTTP/1.1 ") == 1 and reply.startswith(b"HTTP/1.1 400")
    assert closed


@pytest.mark.parametrize("length", ["+5", "5_0", "5 ", " 5 ", "0x5", "5.0", "-5", "abc", "", "²"])
def test_a_content_length_that_is_not_plain_digits_is_refused(shared_api, length):
    request = b"POST /queues/jobs/dequeue HTTP/1.1\r\nHost: x\r\nContent-Length: " + length.encode("latin-1") + b"\r\n\r\n{}   "
    reply, closed = raw_exchange(shared_api.port, request)
    assert reply.startswith(b"HTTP/1.1 400") and closed


@pytest.mark.parametrize("coding", ["gzip", "identity", "chunked"])
def test_any_transfer_encoding_is_refused_with_411(api, coding):
    body = b'{"wait_seconds": 0}'
    request = b"POST /queues/jobs/dequeue HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: %s\r\nContent-Length: %d\r\n\r\n%s" % (coding.encode(), len(body), body)
    reply, closed = raw_exchange(api.port, request)
    assert reply.startswith(b"HTTP/1.1 411") and closed


def test_a_5000_digit_content_length_is_413_not_500(api, capfd):
    request = b"POST /queues/jobs/dequeue HTTP/1.1\r\nHost: x\r\nContent-Length: " + b"9" * 5000 + b"\r\n\r\n"
    reply, closed = raw_exchange(api.port, request)
    assert reply.startswith(b"HTTP/1.1 413") and closed
    assert "Traceback" not in capfd.readouterr().err


def test_a_content_length_with_leading_zeros_is_still_read(api):
    api("POST", "/queues", {"name": "jobs"})
    request = b"POST /queues/jobs/dequeue HTTP/1.1\r\nHost: x\r\nContent-Length: 000000000000019\r\nConnection: close\r\n\r\n" + b'{"wait_seconds": 0}'
    reply, _ = raw_exchange(api.port, request)
    assert reply.startswith(b"HTTP/1.1 204")


# A header line the stdlib parser cannot read (a space before the colon, no colon) ends the header block there:
# that line and every header after it are dropped, so a Content-Length among them is lost and the body would be read as a new request.
SMUGGLED = b"{}   GET /healthz HTTP/1.1\r\nHost: x\r\n\r\n"  # 5 bytes of body, then a second request


@pytest.mark.parametrize(
    "headers",
    [b"Content-Length : 5\r\n", b"Content-Length: 5\r\nX-Bad : 1\r\nX-Next: 2\r\n", b"Content-Length: 5\r\nX\t: 1\r\n", b"Content-Length: 5\r\nno colon here\r\n"],
    ids=["bad Content-Length alone", "good Content-Length, then a bad one", "tab before the colon", "no colon"],
)
def test_a_header_line_that_does_not_parse_is_refused_and_nothing_is_smuggled(api, headers):
    request = b"POST /queues/jobs/dequeue HTTP/1.1\r\nHost: x\r\n" + headers + b"\r\n" + SMUGGLED
    reply, closed = raw_exchange(api.port, request)
    assert reply.count(b"HTTP/1.1 ") == 1 and reply.startswith(b"HTTP/1.1 400")
    assert closed


def test_a_header_line_that_does_not_parse_is_refused_on_a_get_too(api):
    reply, closed = raw_exchange(api.port, b"GET /healthz HTTP/1.1\r\nHost: x\r\nX-Bad : 1\r\n\r\nGET /healthz HTTP/1.1\r\nHost: x\r\n\r\n")
    assert reply.count(b"HTTP/1.1 ") == 1 and reply.startswith(b"HTTP/1.1 400")
    assert closed


# A folded header (a line that starts with a space or tab) is part of the line above it, so a Content-Length written
# that way is not seen as a header and its body would be read as a new request. RFC 7230 section 3.2.4 lets a server refuse it.
NEXT_REQUEST = b"GET /healthz HTTP/1.1\r\nHost: x\r\n\r\n"  # as a body, a complete request of its own


@pytest.mark.parametrize(
    "method, path, headers",
    [
        ("POST", "/queues/jobs/dequeue", b"Host: x\r\n Content-Length: 5\r\n"),
        ("POST", "/queues/jobs/dequeue", b"Host: x\r\n\tContent-Length: 5\r\n"),
        ("POST", "/queues/jobs/dequeue", b"Host: x\r\nAccept: a,\r\n b\r\nContent-Length: 5\r\n"),
        ("GET", "/healthz", b"Host: x\r\nAccept: a,\r\n b\r\n"),
        ("PATCH", "/queues/jobs", b"Host: x\r\nAccept: a,\r\n b\r\nContent-Length: 5\r\n"),
        ("POST", "/queues/jobs/dequeue", b"Host: x\r\nX-A: a\rContent-Length: 5\r\n"),  # a lone CR, which some proxies read as a line end
    ],
    ids=["fold into Host", "tab fold", "fold on a harmless header", "GET", "PATCH", "lone CR"],
)
def test_a_folded_header_is_refused_and_nothing_is_smuggled(api, method, path, headers):
    request = method.encode() + b" " + path.encode() + b" HTTP/1.1\r\n" + headers + b"\r\n" + NEXT_REQUEST
    reply, closed = raw_exchange(api.port, request)
    assert reply.count(b"HTTP/1.1 ") == 1 and reply.startswith(b"HTTP/1.1 400")
    assert closed


def test_a_request_with_ordinary_headers_is_unaffected(api):
    request = b"POST /queues/jobs/dequeue HTTP/1.1\r\nHost: x\r\nAccept: */*\r\nContent-Type: application/json\r\nContent-Length: 2\r\n\r\n{}"
    reply, closed = raw_exchange(api.port, request, wait=0.5)
    assert reply.startswith(b"HTTP/1.1 404")  # no queue named jobs here: a normal answer, and the connection stays open
    assert not closed


# ----- a refused body still gets its answer -----


def test_a_body_over_the_limit_gets_its_413_even_when_the_client_sends_all_of_it(api):
    body = b"x" * 6_300_000  # a client that starts sending before it reads must still see the 413
    request = b"POST /queues/jobs/messages HTTP/1.1\r\nHost: x\r\nContent-Length: %d\r\n\r\n%s" % (len(body), body)
    reply, closed = raw_exchange(api.port, request, wait=10)
    assert reply.startswith(b"HTTP/1.1 413") and closed


def test_a_big_chunked_body_still_gets_its_411(api):
    chunk = b"%x\r\n%s\r\n" % (65536, b"x" * 65536)
    request = b"POST /queues/jobs/messages HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n" + chunk * 50 + b"0\r\n\r\n"
    reply, closed = raw_exchange(api.port, request, wait=10)
    assert reply.startswith(b"HTTP/1.1 411") and closed


def _keep_sending_after_a_413(port, chunk, pause, give_up_after):
    """Announce a too-big body, read the 413, then keep sending. Returns (seconds until a send failed or None, bytes sent)."""
    sock = socket.create_connection(("127.0.0.1", port), timeout=10)
    sock.sendall(b"POST /queues/jobs/messages HTTP/1.1\r\nHost: x\r\nContent-Length: %d\r\n\r\n" % (MAX_BODY_BYTES + 1))
    assert sock.recv(4096).startswith(b"HTTP/1.1 413")
    start = time.monotonic()
    sent = 0
    try:
        while time.monotonic() - start < give_up_after:
            sock.sendall(chunk)
            sent += len(chunk)
            time.sleep(pause)
    except OSError:  # the server closed the connection (a broken pipe or a reset)
        return time.monotonic() - start, sent
    finally:
        sock.close()
    return None, sent


def test_a_client_that_trickles_is_cut_off_at_the_time_cap(api, monkeypatch):
    monkeypatch.setattr(http_api, "DRAIN_SECONDS", 0.4)
    cut_off_after, sent = _keep_sending_after_a_413(api.port, b"x", pause=0.05, give_up_after=5)
    assert cut_off_after is not None and cut_off_after < 2.0  # one byte every 50 ms never reaches the byte cap
    assert sent > 1  # and for a while the server did read it


def test_a_client_that_floods_is_cut_off_at_the_byte_cap(api, monkeypatch):
    monkeypatch.setattr(http_api, "DRAIN_BYTES", 200_000)
    monkeypatch.setattr(http_api, "DRAIN_SECONDS", 30)  # so only the byte cap can end it
    cut_off_after, sent = _keep_sending_after_a_413(api.port, b"x" * 65536, pause=0, give_up_after=10)
    assert cut_off_after is not None and cut_off_after < 5.0


def test_the_server_listens_with_a_backlog_of_128():
    server = make_server(QueueService(), port=0)
    try:
        assert server.request_queue_size == 128  # socketserver's default of 5 made new connections wait on busy runs
    finally:
        server.server_close()


def test_too_many_queues_answers_429(api, monkeypatch):
    monkeypatch.setattr(service_module, "MAX_QUEUES", 1)
    assert api("POST", "/queues", {"name": "a"})[0] == 201
    status, err = api("POST", "/queues", {"name": "b"})
    assert (status, err["error"]) == (429, "TooManyQueues")
    assert api("POST", "/queues", {"name": "a"})[0] == 409  # a duplicate is still a conflict
    assert api("GET", "/queues") == (200, {"queues": ["a"]})
