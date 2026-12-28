# Relay | Distributed job scheduler

A distributed priority queue and job scheduler in Go. Workers request work over gRPC and periodically renew a lease. PostgreSQL stores each job and its current attempt. If a worker dies, another worker can recover the job. Late results from the original worker are rejected.

## Run with Docker Compose

For a guided demo run `bash demo.sh` from the project root. It starts two workers, exercises a retry and validates 100 results. The coordinator, CLI and workers share one image.

```sh
docker compose build coordinator
docker compose up -d --scale worker=2
docker compose exec coordinator /relay submit -id demo-1 -kind square -input 41
docker compose exec coordinator /relay get -id demo-1
docker compose exec coordinator /relay submit -id demo-2 -kind flaky
docker compose exec coordinator /relay get -id demo-2
docker compose exec coordinator /relay bench -n 300
```

Once the database is ready, the first job should return `1681`. The second intentionally fails once and succeeds on attempt 2. If a job is still queued when you look it up, run `get` again. Identical submissions reuse the same record. To try a new input, change the ID.

Open [Grafana](http://localhost:3000), [Prometheus](http://localhost:9090) or the [raw metrics](http://localhost:9101/metrics). The provisioned board tracks queue state, recent worker heartbeats, retries and p95 time to first claim. Stop the stack with `docker compose down`. The jobs volume persists.

## Watch recovery

Start two workers as above. Submit a long job and let it run for a second.

```sh
docker compose exec coordinator /relay submit -kind sleep -input 15000 -id recovery
docker compose exec coordinator /relay get -id recovery
docker compose stop -t 1 worker
docker compose start worker
docker compose exec coordinator /relay get -id recovery
```

Stop workers while the first attempt is running. Wait about 20 seconds after restarting them, then repeat the last command. The replacement attempt should be `done` with an incremented attempt number. The automated test performs this scenario with a forced process exit.

## What happens when jobs overlap

```mermaid
stateDiagram-v2
    [*] --> Queued: Submit
    Queued --> Running: Claim with a lease
    Running --> Running: Renew
    Running --> Queued: Expiry or error with attempts left
    Running --> Failed: Retry limit reached
    Running --> Done: Commit a valid result
    Running --> Cancelled: Cancel
    Queued --> Cancelled: Cancel
```

- **Ordering.** Workers pick the highest priority ready job, then earliest ready time and ID. A single `UPDATE` with `FOR UPDATE SKIP LOCKED` lets concurrent claimers pass rows another transaction owns. A steady stream of high-priority work can starve lower priorities.
- **Ownership.** Each claim increments the attempt number. Completion and renewal require the same job, attempt, worker, running state and unexpired deadline. The database clock determines expiry. Reusing a worker name cannot revive an old attempt.
- **Failure.** An expiry sweep runs every 100 ms. Failed attempts wait 250 ms, 500 ms, 1 second and so on until the configured cap. The default lease lasts 3 seconds. Workers renew long jobs about every third of a lease.
- **Delivery.** Execution is at least once within the retry budget. The conditional update protects the stored result. External side effects still need their own idempotency key or transactional outbox. Cancellation invalidates the lease and a running sleep stops on its next renewal.
- **Workloads.** `square` computes a result, `sleep` simulates a long task in milliseconds and `flaky` simulates a retry. The demo accepts bounded built-in handlers only. To add another handler, extend the validation and worker switch and add a test for its retry behavior.

## Run natively

Use Go 1.24+ with a local PostgreSQL instance. Create a database named `relay` using a role you control, then set `DATABASE_URL` to its connection string. Replace the example local username and port as needed. Run each server process in its own terminal from this directory.

```sh
go build -o relay ./cmd/relay
export DATABASE_URL='postgres://localhost:5432/relay?sslmode=disable'
./relay serve
```

```sh
./relay worker -name alpha
```

```sh
./relay submit -id example -kind square -input 17 -priority 8 -attempts 3
./relay get -id example
./relay bench -n 300
```

The CLI connects to `127.0.0.1:7000` by default. Use `-addr` after a subcommand to change this. The server exposes `/healthz` and `/metrics` on port 9101.

## Verification

```sh
go vet ./...
go test ./...
```

For the full process test, stop other listeners on 7000 and 9101. **Use a disposable database. The integration tests truncate both Relay tables.** Supply a separate, empty test database in the following commands.

```sh
export RELAY_TEST_URL='postgres://localhost:5432/relay_test?sslmode=disable'
bash tests.sh
go test -race -count=1 ./...
```

[Integration and race tests](docs/verification.txt) cover competing claims, idempotent submissions, cancellation, retry limits, expired leases, a killed worker and late completions. The table shows a separate [benchmark run](docs/test-run.txt) using PostgreSQL 17, Go 1.24 and 16 client goroutines.

| Workers | Validated square jobs | Elapsed | Completed per second |
| --- | ---: | ---: | ---: |
| 1 | 300 | 30.063 s | 10.0 |
| 2 | 300 | 19.797 s | 15.2 |

The client submits each job, polls for completion and validates the returned square. These figures include database writes, gRPC calls, polling and worker idle waits. This is one run on a shared host. Run repeated trials before drawing capacity conclusions. The p95 metric is cumulative over all claimed jobs and the worker gauge counts names seen within 15 seconds.

## Code map and deployment

- [RPC contract](proto/relay.proto) and generated Go bindings. To regenerate with `protoc`, install `protoc-gen-go` and `protoc-gen-go-grpc`, then use `protoc -I. --go_out=. --go_opt=paths=source_relative --go-grpc_out=. --go-grpc_opt=paths=source_relative proto/relay.proto`.
- [Coordinator](internal/queue/queue.go), [schema](internal/queue/schema.sql), [worker and CLI](cmd/relay/main.go), [integration tests](internal/queue/queue_test.go).
- [Kubernetes resources](ops/cluster.yaml) describe a coordinator, a ClusterIP service and three workers. Load `relay:local` into your development cluster or update both image references. Provide a Secret named `relay-db` with key `url` pointing to a reachable PostgreSQL database. Apply with `kubectl apply -f ops/cluster.yaml`. Keep the cluster isolated.

The sample uses plaintext gRPC and local development credentials. Public access would require authentication, transport protection and deployment-specific access controls. The database, gRPC processes and tests ran locally. The Compose, Grafana, Kubernetes and hosted CI configurations have not been deployed here.
