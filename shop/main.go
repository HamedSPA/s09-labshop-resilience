// LabShop orders API.
// It takes an order, charges the card at PayFast, and tells the kitchen
// through RabbitMQ when an order is paid.
package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

type server struct {
	db      *pgxpool.Pool
	payfast *PayFast
	events  *Publisher
}

func main() {
	health := flag.Bool("healthcheck", false, "check /ready and exit")
	flag.Parse()
	port := env("PORT", "8081")
	if *health {
		os.Exit(healthcheck(port))
	}

	ctx := context.Background()
	db, err := pgxpool.New(ctx, env("DB_URL", "postgres://labshop:labshop@localhost:5432/shop"))
	if err != nil {
		log.Fatal(err)
	}

	payfastTimeout := time.Duration(envInt("PAYFAST_TIMEOUT_MS", 1500)) * time.Millisecond
	s := &server{
		db:      db,
		payfast: NewPayFast(env("PAYFAST_URL", "http://localhost:9090"), payfastTimeout),
		events:  NewPublisher(env("AMQP_URL", "amqp://guest:guest@localhost:5672/")),
	}
	go s.runRelay(ctx)
	go s.runReconciler(ctx)

	mux := http.NewServeMux()
	mux.HandleFunc("GET /ready", s.ready)
	mux.HandleFunc("POST /api/orders", s.createOrder)
	mux.HandleFunc("GET /api/orders/{id}", s.getOrder)

	log.Printf("shop listening on :%s", port)
	log.Fatal(http.ListenAndServe(":"+port, mux))
}

func (s *server) ready(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), time.Second)
	defer cancel()
	if err := s.db.Ping(ctx); err != nil {
		http.Error(w, "database not ready", http.StatusServiceUnavailable)
		return
	}
	w.Write([]byte("ok\n"))
}

func env(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

func envInt(name string, def int) int {
	if v := os.Getenv(name); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return n
		}
	}
	return def
}

func healthcheck(port string) int {
	c := http.Client{Timeout: 2 * time.Second}
	resp, err := c.Get("http://localhost:" + port + "/ready")
	if err != nil || resp.StatusCode != http.StatusOK {
		return 1
	}
	return 0
}