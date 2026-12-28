// Package queue is the state machine shared by all Relay coordinators.
package queue

import (
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"fmt"
	_ "github.com/jackc/pgx/v5/stdlib"
	pb "github.com/mbisenic7/relay/proto"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"net/http"
	"regexp"
	"time"
)

//go:embed schema.sql
var schema string

type Service struct {
	pb.UnimplementedSchedulerServer
	DB      *sql.DB
	LeaseMS int32
}

func Open(ctx context.Context, dsn string, ms int32) (*Service, error) {
	if ms < 300 || ms > 600000 {
		return nil, fmt.Errorf("lease must be 300..600000 ms")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(24)
	if _, err = db.ExecContext(ctx, schema); err != nil {
		db.Close()
		return nil, err
	}
	return &Service{DB: db, LeaseMS: ms}, nil
}

const columns = "id,kind,input,priority,max_attempts,state,attempt,owner,result"

var valid = regexp.MustCompile("^[A-Za-z0-9_.:-]{1,96}$")

func scan(row *sql.Row) (*pb.Job, error) {
	r := &pb.Request{}
	j := &pb.Job{Request: r}
	err := row.Scan(&r.Id, &r.Kind, &r.Input, &r.Priority, &r.MaxAttempts, &j.Status, &j.Attempt, &j.Worker, &j.Result)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, status.Error(codes.NotFound, "job unavailable")
	}
	return j, err
}

func (s *Service) Get(ctx context.Context, k *pb.Key) (*pb.Job, error) {
	return scan(s.DB.QueryRowContext(ctx, "SELECT "+columns+" FROM relay_jobs WHERE id=$1", k.Id))
}

func (s *Service) Submit(ctx context.Context, r *pb.Request) (*pb.Job, error) {
	if !valid.MatchString(r.Id) || r.Input < 0 || r.Input > 60000 || r.Priority < 0 || r.Priority > 100 || r.MaxAttempts < 1 || r.MaxAttempts > 10 || (r.Kind != "square" && r.Kind != "sleep" && r.Kind != "flaky") {
		return nil, status.Error(codes.InvalidArgument, "check id, kind, input (0..60000), priority (0..100), max_attempts (1..10)")
	}
	_, err := s.DB.ExecContext(ctx, "INSERT INTO relay_jobs(id,kind,input,priority,max_attempts) VALUES ($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING", r.Id, r.Kind, r.Input, r.Priority, r.MaxAttempts)
	if err != nil {
		return nil, err
	}
	j, err := s.Get(ctx, &pb.Key{Id: r.Id})
	if err == nil && !proto.Equal(j.Request, r) {
		return nil, status.Error(codes.AlreadyExists, "id used for a different request")
	}
	return j, err
}

func (s *Service) Cancel(ctx context.Context, k *pb.Key) (*pb.Job, error) {
	_, err := s.DB.ExecContext(ctx, "UPDATE relay_jobs SET state='cancelled',completed=now(),expires=NULL WHERE id=$1 AND state IN ('queued','running')", k.Id)
	if err != nil {
		return nil, err
	}
	return s.Get(ctx, k)
}

// A single statement locks a candidate and assigns the next fencing token.
// Other coordinators skip locked rows instead of waiting behind a slow claim.
func (s *Service) Claim(ctx context.Context, w *pb.Worker) (*pb.Job, error) {
	if !valid.MatchString(w.Name) {
		return nil, status.Error(codes.InvalidArgument, "worker name")
	}
	if err := s.touch(ctx, w.Name); err != nil {
		return nil, err
	}
	const claimSQL = `UPDATE relay_jobs
    SET state='running', attempt=attempt+1, owner=$1,
        first_claim=coalesce(first_claim,clock_timestamp()),
        expires=clock_timestamp()+$2::int*interval '1 millisecond'
    WHERE id=(
        SELECT id FROM relay_jobs
        WHERE state='queued' AND ready<=now()
        ORDER BY priority DESC,ready,id
        FOR UPDATE SKIP LOCKED LIMIT 1
    ) RETURNING ` + columns
	j, err := scan(s.DB.QueryRowContext(ctx, claimSQL, w.Name, s.LeaseMS))
	if status.Code(err) == codes.NotFound {
		return &pb.Job{Status: "empty"}, nil
	}
	if err == nil {
		j.LeaseMs = s.LeaseMS
	}
	return j, err
}

func (s *Service) touch(ctx context.Context, name string) error {
	_, err := s.DB.ExecContext(ctx, "INSERT INTO relay_workers(name) VALUES($1) ON CONFLICT(name) DO UPDATE SET seen=clock_timestamp() WHERE relay_workers.seen < now()-interval '1 second'", name)
	return err
}

const owns = "id=$1 AND attempt=$2 AND owner=$3 AND state='running' AND expires>clock_timestamp()"

func ack(r sql.Result, err error) (*pb.Ack, error) {
	if err != nil {
		return nil, err
	}
	n, err := r.RowsAffected()
	return &pb.Ack{Accepted: n == 1}, err
}

func (s *Service) Renew(ctx context.Context, l *pb.Lease) (*pb.Ack, error) {
	a, err := ack(s.DB.ExecContext(ctx, "UPDATE relay_jobs SET expires=clock_timestamp()+$4::int*interval '1 millisecond' WHERE "+owns, l.Id, l.Attempt, l.Worker, s.LeaseMS))
	if err == nil && a.Accepted {
		err = s.touch(ctx, l.Worker)
	}
	return a, err
}

// Expirations and explicit failures have identical backoff and attempt limits.
const retry = "state=CASE WHEN attempt>=max_attempts THEN 'failed' ELSE 'queued' END, ready=clock_timestamp()+interval '250 milliseconds'*(1<<(attempt-1)), completed=CASE WHEN attempt>=max_attempts THEN clock_timestamp() END, expires=NULL"

func (s *Service) Finish(ctx context.Context, c *pb.Completion) (*pb.Ack, error) {
	l := c.Lease
	if l == nil || len(c.Result) > 1024 {
		return nil, status.Error(codes.InvalidArgument, "missing lease or oversized result")
	}
	set := retry
	if c.Success {
		set = "state='done',completed=clock_timestamp(),expires=NULL"
	}
	return ack(s.DB.ExecContext(ctx, "UPDATE relay_jobs SET "+set+",result=$4 WHERE "+owns, l.Id, l.Attempt, l.Worker, c.Result))
}

func (s *Service) Recover(ctx context.Context) error {
	_, err := s.DB.ExecContext(ctx, "UPDATE relay_jobs SET "+retry+",result='lease expired' WHERE state='running' AND expires<=clock_timestamp()")
	return err
}

func (s *Service) Sweep(ctx context.Context) {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := s.Recover(ctx); err != nil && ctx.Err() == nil {
				fmt.Println("recovery:", err)
			}
		}
	}
}

func (s *Service) Metrics(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	rows, e := s.DB.QueryContext(ctx, "SELECT state,count(*) FROM relay_jobs GROUP BY state")
	if e != nil {
		http.Error(w, "unavailable", 503)
		return
	}
	defer rows.Close()
	counts := map[string]int{}
	for rows.Next() {
		var k string
		var n int
		if rows.Scan(&k, &n) != nil {
			http.Error(w, "query error", 500)
			return
		}
		counts[k] = n
	}
	if rows.Err() != nil {
		http.Error(w, "query error", 500)
		return
	}
	var workers, retries int
	var latency float64
	e = s.DB.QueryRowContext(ctx, "SELECT (SELECT count(*) FROM relay_workers WHERE seen>now()-interval '15 seconds'),coalesce(sum(greatest(0,attempt-1)),0),coalesce(percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch from first_claim-submitted)),0) FROM relay_jobs").Scan(&workers, &retries, &latency)
	if e != nil {
		http.Error(w, "query error", 500)
		return
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	for _, k := range []string{"queued", "running", "done", "failed", "cancelled"} {
		fmt.Fprintf(w, "relay_jobs{state=%q} %d\n", k, counts[k])
	}
	fmt.Fprintf(w, "relay_workers %d\nrelay_retries %d\nrelay_wait_p95_seconds %f\n", workers, retries, latency)
}
