package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"strconv"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// menu: item id -> price in cents
var menu = map[int]int{1: 350, 2: 450, 3: 400}

type orderRequest struct {
	ItemID int    `json:"item_id"`
	Qty    int    `json:"qty"`
	Card   string `json:"card"`
}

type order struct {
	ID          int64  `json:"id"`
	ItemID      int    `json:"item_id"`
	Qty         int    `json:"qty"`
	AmountCents int    `json:"amount_cents"`
	Status      string `json:"status"` // PENDING, PAID, DECLINED, FAILED, PAYMENT_UNKNOWN
}

// dbtx is what a pool and a transaction have in common.
type dbtx interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// POST /api/orders  {"item_id": 1, "qty": 2, "card": "4242424242424242"}
func (s *server) createOrder(w http.ResponseWriter, r *http.Request) {
	var in orderRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<16)).Decode(&in); err != nil {
		problem(http.StatusBadRequest, "VALIDATION_ERROR", "the body is not valid JSON", 0).write(w)
		return
	}
	price, ok := menu[in.ItemID]
	if !ok || in.Qty < 1 || in.Qty > 20 || len(in.Card) < 12 {
		problem(http.StatusBadRequest, "VALIDATION_ERROR", "item_id (1-3), qty (1-20) and card are required", 0).write(w)
		return
	}
	// Once we start, finish the order even if the customer hangs up.
	ctx := context.WithoutCancel(r.Context())
	key := r.Header.Get("Idempotency-Key")
	hash := requestHash(in)

	// same key as before: send back the first answer
	if key != "" {
		prev, found, err := findKey(ctx, s.db, key, opCreateOrder)
		if err != nil {
			internal(w, err)
			return
		}
		if found {
			replay(prev).write(w)
			return
		}
	}

	o := order{ItemID: in.ItemID, Qty: in.Qty, AmountCents: price * in.Qty, Status: "PENDING"}
	err := s.db.QueryRow(ctx,
		`INSERT INTO orders (item_id, qty, amount_cents, card_last4, status)
		 VALUES ($1, $2, $3, $4, 'PENDING') RETURNING id`,
		o.ItemID, o.Qty, o.AmountCents, in.Card[len(in.Card)-4:]).Scan(&o.ID)
	if err != nil {
		internal(w, err)
		return
	}

	res := s.payfast.Charge(ctx, o.ID, o.AmountCents, in.Card)
	resp := outcome(&o, res)
	if err := s.setStatus(ctx, s.db, &o); err != nil {
		internal(w, err)
		return
	}
	if key != "" {
		if err := saveKey(ctx, s.db, key, opCreateOrder, hash, resp); err != nil {
			internal(w, err)
			return
		}
	}
	resp.write(w)
}

// outcome turns what PayFast told us into the order's status and our answer.
func outcome(o *order, res ChargeResult) response {
	switch res {
	case Charged:
		o.Status = "PAID"
		return jsonResponse(http.StatusCreated, o)
	case Declined:
		o.Status = "DECLINED"
		return problem(http.StatusPaymentRequired, "PAYMENT_DECLINED", "the card was declined", o.ID)
	case Unknown:
		o.Status = "PAYMENT_UNKNOWN"
		return problem(http.StatusGatewayTimeout, "UPSTREAM_TIMEOUT", "payment status unknown, reconciling", o.ID)
	case Unavailable:
		o.Status = "FAILED"
		return problem(http.StatusServiceUnavailable, "SERVICE_UNAVAILABLE", "payment service unavailable", o.ID)
	default:
		o.Status = "FAILED"
		return problem(http.StatusBadGateway, "PAYMENT_FAILED", "the payment failed, please try again", o.ID)
	}
}

// setStatus saves the order's new status. A paid order is announced to the kitchen.
func (s *server) setStatus(ctx context.Context, q dbtx, o *order) error {
	if _, err := q.Exec(ctx, `UPDATE orders SET status = $2, updated_at = now() WHERE id = $1`, o.ID, o.Status); err != nil {
		return err
	}
	if o.Status == "PAID" {
		ev := orderPaid(*o)
		payload, _ := json.Marshal(ev)
		if err := s.events.Publish(ctx, routingOrderPaid, ev.EventID, payload); err != nil {
			log.Printf("order=%d could not publish OrderPaid: %v", o.ID, err)
		}
	}
	return nil
}

// GET /api/orders/{id}
func (s *server) getOrder(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		problem(http.StatusBadRequest, "VALIDATION_ERROR", "id must be a number", 0).write(w)
		return
	}
	var o order
	err = s.db.QueryRow(r.Context(),
		`SELECT id, item_id, qty, amount_cents, status FROM orders WHERE id = $1`, id).
		Scan(&o.ID, &o.ItemID, &o.Qty, &o.AmountCents, &o.Status)
	if errors.Is(err, pgx.ErrNoRows) {
		problem(http.StatusNotFound, "NOT_FOUND", "no such order", 0).write(w)
		return
	}
	if err != nil {
		internal(w, err)
		return
	}
	jsonResponse(http.StatusOK, o).write(w)
}

// response is an HTTP answer we can also store for an Idempotency-Key.
type response struct {
	code int
	body []byte
}

func jsonResponse(code int, v any) response {
	b, _ := json.Marshal(v)
	return response{code: code, body: b}
}

// problem builds an RFC 9457 Problem Details answer.
func problem(code int, errCode, detail string, orderID int64) response {
	p := map[string]any{
		"type":   "about:blank",
		"title":  http.StatusText(code),
		"status": code,
		"code":   errCode,
		"detail": detail,
	}
	if orderID != 0 {
		p["order_id"] = orderID
	}
	return jsonResponse(code, p)
}

func (r response) write(w http.ResponseWriter) {
	ct := "application/json"
	if r.code >= 400 {
		ct = "application/problem+json"
	}
	w.Header().Set("Content-Type", ct)
	w.WriteHeader(r.code)
	w.Write(r.body)
	w.Write([]byte("\n"))
}

func internal(w http.ResponseWriter, err error) {
	log.Printf("internal error: %v", err)
	problem(http.StatusInternalServerError, "INTERNAL", "internal error", 0).write(w)
}