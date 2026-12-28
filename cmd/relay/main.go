package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"github.com/mbisenic7/relay/internal/queue"
	pb "github.com/mbisenic7/relay/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/encoding/protojson"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"syscall"
	"time"
)

func env(key, def string) string {
	if val := os.Getenv(key); val != "" {
		return val
	}
	return def
}
func main() {
	if len(os.Args) < 2 {
		log.Fatal("relay serve|worker|submit|get|cancel|bench [-h]")
	}
	mode := os.Args[1]
	fs := flag.NewFlagSet(mode, flag.ExitOnError)
	addr := fs.String("addr", env("RELAY_ADDR", "127.0.0.1:7000"), "coordinator address")
	metrics := fs.String("metrics", env("METRICS_ADDR", "127.0.0.1:9101"), "metrics listener")
	lease := fs.Int("lease", 3000, "lease milliseconds")
	host, _ := os.Hostname()
	name := fs.String("name", fmt.Sprintf("%s-%d", host, os.Getpid()), "unique worker name")
	n := fs.Int("n", 100, "benchmark size")
	id := fs.String("id", "", "job idempotency key")
	kind := fs.String("kind", "square", "square | sleep (ms) | flaky (first attempt fails)")
	input := fs.Int("input", 12, "job input 0..60000")
	priority := fs.Int("priority", 0, "higher first, 0..100")
	tries := fs.Int("attempts", 3, "maximum attempts")
	fs.Parse(os.Args[2:])
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if mode == "serve" {
		if *lease < 300 || *lease > 600000 {
			log.Fatal("invalid lease")
		}
		svc, err := queue.Open(ctx, os.Getenv("DATABASE_URL"), int32(*lease))
		must(err)
		defer svc.DB.Close()
		listener, err := net.Listen("tcp", *addr)
		must(err)
		server := grpc.NewServer()
		pb.RegisterSchedulerServer(server, svc)
		go svc.Sweep(ctx)
		mux := http.NewServeMux()
		mux.HandleFunc("/metrics", svc.Metrics)
		mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
			if svc.DB.PingContext(r.Context()) != nil {
				http.Error(w, "db unavailable", 503)
				return
			}
			fmt.Fprintln(w, "ready")
		})
		h := &http.Server{Addr: *metrics, Handler: mux, ReadHeaderTimeout: 3 * time.Second}
		go func() {
			if err := h.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
				log.Fatal(err)
			}
		}()
		go func() { <-ctx.Done(); h.Close(); server.GracefulStop() }()
		log.Printf("Relay gRPC %s metrics %s", *addr, *metrics)
		must(server.Serve(listener))
		return
	}
	conn, err := grpc.NewClient("passthrough:///"+*addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	must(err)
	defer conn.Close()
	cl := pb.NewSchedulerClient(conn)
	if mode == "worker" {
		worker(ctx, cl, *name)
		return
	}
	if mode == "bench" {
		if *n < 1 || *n > 100000 {
			log.Fatal("n must be 1..100000")
		}
		bench(ctx, cl, *n)
		return
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	var j *pb.Job
	switch mode {
	case "submit":
		if *input < 0 || *input > 60000 || *priority < 0 || *priority > 100 || *tries < 1 || *tries > 10 {
			log.Fatal("invalid integers")
		}
		j, err = cl.Submit(ctx, &pb.Request{Id: *id, Kind: *kind, Input: int32(*input), Priority: int32(*priority), MaxAttempts: int32(*tries)})
	case "get":
		j, err = cl.Get(ctx, &pb.Key{Id: *id})
	case "cancel":
		j, err = cl.Cancel(ctx, &pb.Key{Id: *id})
	default:
		log.Fatal("unknown subcommand")
	}
	must(err)
	data, err := protojson.Marshal(j)
	must(err)
	fmt.Println(string(data))
}
func must(err error) {
	if err != nil {
		log.Fatal(err)
	}
}
func worker(ctx context.Context, cl pb.SchedulerClient, name string) {
	for ctx.Err() == nil {
		call, cancel := context.WithTimeout(ctx, 3*time.Second)
		j, err := cl.Claim(call, &pb.Worker{Name: name})
		cancel()
		if err != nil {
			log.Print(err)
			time.Sleep(500 * time.Millisecond)
			continue
		}
		if j.Status == "empty" {
			time.Sleep(80 * time.Millisecond)
			continue
		}
		l := &pb.Lease{Id: j.Request.Id, Attempt: j.Attempt, Worker: name}
		c := &pb.Completion{Lease: l, Success: true}
		switch j.Request.Kind {
		case "sleep":
			if !sleepWithRenewal(ctx, cl, l, time.Duration(j.Request.Input)*time.Millisecond, time.Duration(j.LeaseMs)*time.Millisecond/3) {
				continue
			}
			c.Result = "slept"
		case "flaky":
			c.Success = j.Attempt > 1
			c.Result = "recovered"
			if !c.Success {
				c.Result = "simulated failure"
			}
		case "square":
			v := int64(j.Request.Input)
			c.Result = strconv.FormatInt(v*v, 10)
		default:
			c.Success = false
			c.Result = "unsupported job"
		}
		call, cancel = context.WithTimeout(ctx, 3*time.Second)
		ack, err := cl.Finish(call, c)
		cancel()
		if err != nil || !ack.GetAccepted() {
			log.Printf("completion %s not confirmed: %v", l.Id, err)
		}
	}
}
func sleepWithRenewal(ctx context.Context, cl pb.SchedulerClient, l *pb.Lease, delay, every time.Duration) bool {
	stop := time.NewTimer(delay)
	defer stop.Stop()
	ticker := time.NewTicker(every)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return false
		case <-stop.C:
			return true
		case <-ticker.C:
			call, cancel := context.WithTimeout(ctx, every)
			ack, err := cl.Renew(call, l)
			cancel()
			if err != nil || !ack.GetAccepted() {
				return false
			}
		}
	}
}
func bench(ctx context.Context, cl pb.SchedulerClient, n int) {
	ctx, cancel := context.WithTimeout(ctx, 120*time.Second)
	defer cancel()
	start := time.Now()
	var wg sync.WaitGroup
	jobs := make(chan int)
	for k := 0; k < 16; k++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				id := fmt.Sprintf("bench-%d-%d", start.UnixNano(), i)
				v := i % 60001
				_, e := cl.Submit(ctx, &pb.Request{Id: id, Kind: "square", Input: int32(v), MaxAttempts: 3})
				must(e)
				for {
					j, e := cl.Get(ctx, &pb.Key{Id: id})
					must(e)
					if j.Status == "done" {
						if j.Result != strconv.Itoa(v*v) {
							log.Fatal("wrong result")
						}
						break
					}
					if j.Status == "failed" || j.Status == "cancelled" {
						log.Fatal("terminal failure")
					}
					time.Sleep(time.Millisecond * 8)
				}
			}
		}()
	}
	for i := 0; i < n; i++ {
		jobs <- i
	}
	close(jobs)
	wg.Wait()
	t := time.Since(start).Seconds()
	fmt.Printf("%d validated jobs in %.3f s, %.1f jobs/s\n", n, t, float64(n)/t)
}
