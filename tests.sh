#!/usr/bin/env bash
# Disposable PostgreSQL database required. The integration tests truncate Relay tables.
set -euo pipefail
: "${RELAY_TEST_URL:?Set RELAY_TEST_URL to a disposable database}"
export DATABASE_URL=$RELAY_TEST_URL
go test -count=1 -v ./...
go build -o relay ./cmd/relay
./relay serve -lease 700 & server=$!
trap 'kill "$server" ${worker:-} ${second:-} 2>/dev/null || true; wait || true' EXIT
for i in {1..50};do if curl -fsS http://127.0.0.1:9101/healthz 2>/dev/null;then break;fi;sleep .1;done
./relay submit -id rescue -kind sleep -input 1200 -priority 99
./relay worker -name initial & worker=$!
poll() {
 for i in {1..100};do
  state=$(./relay get -id "$1")
  if echo "$state" | grep -q "$2";then echo "$state";return;fi
  sleep .1
 done
 echo "Timed out waiting for $1 $2, saw $state"; exit 1
}
poll rescue running
kill -9 "$worker";wait "$worker" 2>/dev/null || true
./relay worker -name replacement & worker=$!
poll rescue done | tee rescue-result.log
grep -Eq '"attempt": *2' rescue-result.log
rm rescue-result.log
./relay submit -id unstable -kind flaky
poll unstable done
./relay bench -n 300
./relay worker -name second & second=$!
./relay bench -n 300
curl -fsS http://127.0.0.1:9101/metrics
