package main

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

func main() {
	if len(os.Args) != 2 {
		fmt.Println("Usage: queue-broker <port>")
		os.Exit(1)
	}

	port := os.Args[1]
	addr := ":" + port

	broker := NewBroker()

	err := http.ListenAndServe(addr, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handler(w, r, broker)
	}))

	if err != nil {
		fmt.Println("Server error", err)
		os.Exit(1)
	}
}

func handler(w http.ResponseWriter, r *http.Request, broker *Broker) {
	queueName := strings.TrimPrefix(r.URL.Path, "/")

	if queueName == "" {
		w.WriteHeader(http.StatusNotFound)
		return
	}

	switch r.Method {
	case http.MethodPut:
		val, ok := r.URL.Query()["v"]
		if !ok || len(val) == 0 {
			w.WriteHeader(http.StatusBadRequest)
			return
		}

		message := val[0]
		broker.Put(queueName, message)
		w.WriteHeader(http.StatusOK)
	case http.MethodGet:
		timeout, err := parseTimeout(r.URL.Query().Get("timeout"))
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		message, ok := broker.Get(r.Context(), queueName, timeout)
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}

		fmt.Fprint(w, message)

	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

type Broker struct {
	mu     sync.Mutex
	queues map[string]*Queue
}

type Queue struct {
	messages []string
	waiters  []*waiter
}

type waiter struct {
	ch chan string
}

func NewBroker() *Broker {
	return &Broker{
		queues: make(map[string]*Queue),
	}
}

func (b *Broker) getQueue(queueName string) *Queue {
	q := b.queues[queueName]

	if q == nil {
		q = &Queue{}
		b.queues[queueName] = q
	}
	return q
}

func (b *Broker) Put(queueName string, message string) {
	b.mu.Lock()
	defer b.mu.Unlock()

	q := b.getQueue(queueName)

	if len(q.waiters) > 0 {
		w := q.waiters[0]
		q.waiters = q.waiters[1:]
		w.ch <- message
		return
	}

	q.messages = append(q.messages, message)
}

func (b *Broker) Get(ctx context.Context, queueName string, timeout *time.Duration) (string, bool) {
	b.mu.Lock()

	q := b.getQueue(queueName)

	if len(q.messages) > 0 {
		message := q.messages[0]
		q.messages = q.messages[1:]
		b.mu.Unlock()
		return message, true
	}

	if timeout == nil {
		b.mu.Unlock()
		return "", false
	}

	w := &waiter{ch: make(chan string, 1)}

	q.waiters = append(q.waiters, w)
	b.mu.Unlock()
	timer := time.NewTimer(*timeout)

	defer timer.Stop()

	select {
	case message := <-w.ch:
		return message, true
	case <-timer.C:
		return b.removeWaiter(queueName, w)
	case <-ctx.Done():
		return b.removeWaiter(queueName, w)
	}
}

func (b *Broker) removeWaiter(queueName string, w *waiter) (string, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()

	q := b.queues[queueName]

	if q == nil {
		return "", false
	}

	for i, item := range q.waiters {
		if item == w {
			q.waiters = append(q.waiters[:i], q.waiters[i+1:]...)
			return "", false
		}
	}

	select {
	case message := <-w.ch:
		return message, true
	default:
		return "", false
	}
}

func parseTimeout(raw string) (*time.Duration, error) {
	if raw == "" {
		return nil, nil
	}

	n, err := strconv.Atoi(raw)
	if err != nil || n < 0 {
		return nil, fmt.Errorf("Invalid timeout value: %s", raw)
	}

	d := time.Duration(n) * time.Second
	return &d, nil
}
