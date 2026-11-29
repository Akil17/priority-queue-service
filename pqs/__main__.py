"""Run the HTTP service: python -m pqs [--port 8080] [--create-queue jobs]..."""

import argparse

from .http_api import make_server
from .service import QueueService


def main() -> None:
    parser = argparse.ArgumentParser(description="In-memory priority queue service")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--create-queue", action="append", default=[], metavar="NAME", help="create a queue with default settings at start (repeatable)")
    parser.add_argument("--log-requests", action="store_true")
    args = parser.parse_args()

    service = QueueService()
    for name in args.create_queue:
        service.create_queue(name)
    server = make_server(service, args.host, args.port, quiet=not args.log_requests)
    print(f"listening on http://{args.host}:{server.server_address[1]}  (Prometheus: /metrics)", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
