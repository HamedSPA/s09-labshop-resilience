package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math/big"
	"net"
	"net/http"
	"strconv"
	"syscall"
	"time"
)

// ChargeResult is what we learned from PayFast.
type ChargeResult int

const (
	Charged     ChargeResult = iota // the card was charged
	Declined                        // PayFast said no: the card was declined
	Unavailable                     // nothing was charged: PayFast refused the connection or answered 5xx
	Unknown                         // the request may have reached PayFast, but no answer came back
)

const (
	maxAttempts    = 3
	defaultTimeout = 1500 * time.Millisecond
)

type PayFast struct {
	base    string
	timeout time.Duration
	client  *http.Client
}

func NewPayFast(base string, timeout time.Duration) *PayFast {
	if timeout <= 0 {
		timeout = defaultTimeout
	}
	return &PayFast{
		base:    base,
		timeout: timeout,
		client:  &http.Client{Timeout: timeout},
	}
}

// Charge charges the card for one order.
// PayFast is sometimes flaky on the café wifi, so we try a few times.
func (p *PayFast) Charge(ctx context.Context, orderID int64, amountCents int, card string) ChargeResult {
	body, _ := json.Marshal(map[string]any{"order_id": orderID, "amount_cents": amountCents, "card": card})
	idempotencyKey := newID()

	result := Unavailable
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		code, err := p.post(ctx, idempotencyKey, body)
		shouldRetry := false

		switch {
		case err == nil && (code == http.StatusCreated || code == http.StatusOK):
			return Charged
		case err == nil && code == http.StatusPaymentRequired:
			result = Declined
		case err != nil:
			result = Unknown
			shouldRetry = true
		case isRetryableStatus(code):
			result = Unavailable
			shouldRetry = true
		default:
			result = Unavailable
		}

		if attempt == maxAttempts || !shouldRetry {
			log.Printf("payfast order=%d attempt=%d result=%s next_wait=none", orderID, attempt, describe(code, err))
			break
		}

		wait := fullJitterBackoff(attempt)
		log.Printf("payfast order=%d attempt=%d result=%s next_wait=%dms", orderID, attempt, describe(code, err), wait.Milliseconds())

		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return result
		case <-timer.C: 
		
		}
	}
	return result
}

func isRetryableStatus(code int) bool {
	switch code {
	case http.StatusTooManyRequests,
		http.StatusBadGateway,
		http.StatusServiceUnavailable,
		http.StatusGatewayTimeout:
		return true
	default:
		return false
	}
}

func fullJitterBackoff(attempt int) time.Duration {
	capDur := 200 * time.Millisecond
	for i := 1; i < attempt; i++ {
		if capDur >= time.Second/2 {
			capDur = time.Second
			break
		}
		capDur *= 2
	}
	if capDur > time.Second {
		capDur = time.Second
	}

	maxMs := capDur.Milliseconds()
	if maxMs <= 0 {
		return 0
	}
	n, err := rand.Int(rand.Reader, big.NewInt(maxMs+1))
	if err != nil {
		return 0
	}
	return time.Duration(n.Int64()) * time.Millisecond
}

// Find tells whether PayFast holds a successful charge for this order.
func (p *PayFast) Find(ctx context.Context, orderID int64) (bool, error) {
	reqCtx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, p.base+"/v1/charges?order_id="+strconv.FormatInt(orderID, 10), nil)
	if err != nil {
		return false, err
	}
	resp, err := p.client.Do(req)
	if err != nil {
		return false, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return false, fmt.Errorf("payfast answered %d", resp.StatusCode)
	}
	var out struct {
		Charges []struct {
			Status string `json:"status"`
		} `json:"charges"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return false, err
	}
	for _, c := range out.Charges {
		if c.Status == "succeeded" {
			return true, nil
		}
	}
	return false, nil
}

func (p *PayFast) post(ctx context.Context, key string, body []byte) (int, error) {
	reqCtx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, p.base+"/v1/charges", bytes.NewReader(body))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", key)
	resp, err := p.client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	io.Copy(io.Discard, resp.Body)
	return resp.StatusCode, nil
}

// refused means the connection was never made, so nothing was sent.
func refused(err error) bool {
	return errors.Is(err, syscall.ECONNREFUSED)
}

func describe(code int, err error) string {
	var ne net.Error
	switch {
	case err != nil && errors.As(err, &ne) && ne.Timeout():
		return "timeout"
	case err != nil && refused(err):
		return "refused"
	case err != nil:
		return "error"
	}
	return strconv.Itoa(code)
}

// newID returns a random UUID (version 4).
func newID() string {
	var b [16]byte
	rand.Read(b[:])
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}