#!/usr/bin/env bash
set -eu
cd "$(dirname "$0")"
docker compose build coordinator
docker compose up -d --scale worker=2
for i in {1..90};do
 if curl -fsS http://127.0.0.1:9101/healthz >/dev/null 2>&1;then
    id="retry-$(date +%s)"
    docker compose exec -T coordinator /relay submit -kind flaky -id "$id"
    sleep 2
    docker compose exec -T coordinator /relay get -id "$id"
    echo "Grafana at http://localhost:3000 · stop with docker compose down"
    docker compose exec -T coordinator /relay bench -n 100
    exit 0
 fi
 sleep 1
done
docker compose logs --tail=30 coordinator db
echo "Coordinator failed its health check." >&2
exit 1
