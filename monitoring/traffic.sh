#!/bin/sh
# Live traffic for the dashboard: two producers and three consumers on two queues.
#
#   ./monitoring/traffic.sh          run from the repo folder, with the service up (docker compose ... up -d)
#   Ctrl-C                           stops everything this script started
#
# The queues:
#   emails  default settings; every message is acked
#   orders  fails fast: a 1 s visibility timeout and one redelivery, and its consumer drops half of what it
#           takes, so messages come back and some are dead-lettered; a dead-letter worker drains those
#
# The stubs open a new HTTP connection for every request, so the producers send small batches with a pause.
# Run flat out, they can use up the Mac's local ports within a minute ("Can't assign requested address").
set -u
URL=${URL:-http://127.0.0.1:8080}
cd "$(dirname "$0")/.." || exit 1

python3 -c 'import sys; sys.exit(sys.version_info < (3, 11))' || {
    echo "python3 is $(python3 --version 2>&1); the stubs need 3.11 or later (brew install python, then open a new terminal)" >&2
    exit 1
}
curl -sf "$URL/healthz" >/dev/null || {
    echo "the service is not answering at $URL; start it first: docker compose -f monitoring/docker-compose.yml up -d" >&2
    exit 1
}

# Create the two queues. A queue that already exists answers 409, which is fine.
curl -s -o /dev/null -X POST "$URL/queues" -d '{"name": "emails"}'
curl -s -o /dev/null -X POST "$URL/queues" -d '{"name": "orders", "visibility_timeout": 1, "max_redeliveries": 1}'

# On Ctrl-C (or any exit), stop every process this script started.
trap 'trap - INT TERM EXIT; kill 0' INT TERM EXIT

(while true; do python3 -m stubs.producer --url "$URL" --queue emails --count 50 --workers 1 >/dev/null; sleep 1; done) &  # about 45 messages/s
(while true; do python3 -m stubs.producer --url "$URL" --queue orders --count 20 --workers 1 >/dev/null; sleep 1; done) &  # 15 to 20 messages/s
python3 -m stubs.consumer --url "$URL" --queue emails --idle-exit 3600 >/dev/null &                   # acks everything
python3 -m stubs.consumer --url "$URL" --queue orders --crash 0.5 --idle-exit 3600 >/dev/null &       # drops half its deliveries
python3 -m stubs.consumer --url "$URL" --queue orders --dead-letters --idle-exit 3600 >/dev/null &    # acks the dead letters

echo "traffic running on emails and orders; open http://localhost:3000 ; Ctrl-C stops it"
wait
