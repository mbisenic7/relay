package queue

import (
	"context"
	"fmt"
	pb "github.com/mbisenic7/relay/proto"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestLimits(t *testing.T) {
	s := &Service{}
	for _, r := range []*pb.Request{{}, {Id: "invalid!", Kind: "square", MaxAttempts: 2}, {Id: "valid", Kind: "arbitrary", MaxAttempts: 2}, {Id: "valid", Kind: "sleep", MaxAttempts: 1, Input: -1}} {
		if _, e := s.Submit(context.Background(), r); status.Code(e) != codes.InvalidArgument {
			t.Fatal(e)
		}
	}
}
func TestPostgres(t *testing.T) {
	dsn := os.Getenv("RELAY_TEST_URL")
	if dsn == "" {
		t.Skip("provide an isolated RELAY_TEST_URL")
	}
	ctx := context.Background()
	s, err := Open(ctx, dsn, 3000)
	if err != nil {
		t.Fatal(err)
	}
	defer s.DB.Close()
	sql := func(q string) {
		t.Helper()
		if _, e := s.DB.ExecContext(ctx, q); e != nil {
			t.Fatal(e)
		}
	}
	sql("TRUNCATE relay_jobs,relay_workers")
	defer sql("TRUNCATE relay_jobs,relay_workers")
	add := func(id string, p int32) {
		t.Helper()
		_, err := s.Submit(ctx, &pb.Request{Id: id, Priority: p, MaxAttempts: 2, Kind: "square"})
		if err != nil {
			t.Fatal(err)
		}
	}
	add("low", 1)
	add("high", 5)
	add("high", 5)
	if _, err = s.Submit(ctx, &pb.Request{Id: "low", Kind: "square", MaxAttempts: 1}); status.Code(err) != codes.AlreadyExists {
		t.Fatal("idempotency mismatch")
	}
	claim := func() *pb.Job {
		t.Helper()
		j, e := s.Claim(ctx, &pb.Worker{Name: "w"})
		if e != nil {
			t.Fatal(e)
		}
		return j
	}
	if claim().Request.Id != "high" {
		t.Fatal("priority")
	}
	l := &pb.Lease{Id: "high", Attempt: 1, Worker: "w"}
	if a, e := s.Renew(ctx, l); e != nil || !a.Accepted {
		t.Fatal("renew", e)
	}
	sql("UPDATE relay_jobs SET expires=now()-interval '1 second' WHERE state='running'")
	if e := s.Recover(ctx); e != nil {
		t.Fatal(e)
	}
	if claim().Request.Id != "low" {
		t.Fatal("backoff")
	}
	if j, e := s.Cancel(ctx, &pb.Key{Id: "low"}); e != nil || j.Status != "cancelled" {
		t.Fatal("cancel", e)
	}
	if a, e := s.Renew(ctx, &pb.Lease{Id: "low", Attempt: 1, Worker: "w"}); e != nil || a.Accepted {
		t.Fatal("cancelled lease")
	}
	time.Sleep(300 * time.Millisecond)
	if claim().Attempt != 2 {
		t.Fatal("reclaim")
	}
	if a, e := s.Finish(ctx, &pb.Completion{Lease: l, Success: true}); e != nil || a.Accepted {
		t.Fatal("stale claim accepted")
	}
	l.Attempt = 2
	if a, e := s.Finish(ctx, &pb.Completion{Lease: l, Success: false}); e != nil || !a.Accepted {
		t.Fatal("finish", e)
	}
	if j, e := s.Get(ctx, &pb.Key{Id: "high"}); e != nil || j.Status != "failed" {
		t.Fatal("retry cap")
	}
	for i := 0; i < 40; i++ {
		add(fmt.Sprint(i), 1)
	}
	var wg sync.WaitGroup
	var seen sync.Map
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				j, err := s.Claim(ctx, &pb.Worker{Name: "worker"})
				if err != nil {
					t.Error(err)
					return
				}
				if j.Status == "empty" {
					return
				}
				if _, ok := seen.LoadOrStore(j.Request.Id, true); ok {
					t.Error("duplicate assignment")
				}
			}
		}()
	}
	wg.Wait()
	rec := httptest.NewRecorder()
	s.Metrics(rec, httptest.NewRequest("GET", "/metrics", nil))
	if !strings.Contains(rec.Body.String(), "relay_jobs{state=\"running\"} 40") {
		t.Fatal(rec.Body.String())
	}
}
