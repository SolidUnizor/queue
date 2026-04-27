package main

import (
	"flag"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

// очередь с каналами, асинк
type Queue struct {
	mu      sync.Mutex
	items   []string
	waiters chan chan string
}

var (
	queues   = make(map[string]*Queue)
	queuesMu sync.RWMutex
)

// получить или создать очередь по имени
func getQueue(name string) *Queue {
	queuesMu.RLock()
	if q, ok := queues[name]; ok {
		queuesMu.RUnlock()
		return q
	}
	queuesMu.RUnlock()

	queuesMu.Lock()
	defer queuesMu.Unlock()
	// двойная проверка после захвата лока
	if q, ok := queues[name]; ok {
		return q
	}
	q := &Queue{
		items:   make([]string, 0),
		waiters: make(chan chan string, 1000),
	}
	queues[name] = q
	return q
}

func handler(w http.ResponseWriter, r *http.Request) {
	name := strings.TrimPrefix(r.URL.Path, "/")
	if name == "" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	switch r.Method {
	case http.MethodPut:
		v := r.URL.Query().Get("v")
		if v == "" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		q := getQueue(name)
		q.mu.Lock()
		// если кто-то ждёт — сразу ему без очереди
		if len(q.items) == 0 {
			select {
			case waiter := <-q.waiters:
				q.mu.Unlock() // можно в другом месте через дефёр но так проще
				waiter <- v
				w.WriteHeader(http.StatusOK)
				return
			default:
				// отправляется в очередь
			}
		}
		q.items = append(q.items, v)
		q.mu.Unlock()
		w.WriteHeader(http.StatusOK)

	case http.MethodGet:
		q := getQueue(name)
		timeout := 0
		if t := r.URL.Query().Get("timeout"); t != "" {
			timeout, _ = strconv.Atoi(t)
		}
		resp := make(chan string, 1) // канал для ответа

		q.mu.Lock()
		// если есть сообщение — отдаём сразу
		if len(q.items) > 0 {
			msg := q.items[0]
			q.items = q.items[1:]
			q.mu.Unlock()
			w.Write([]byte(msg))
			return
		}

		// если таймаут > 0 ждём
		if timeout > 0 {
			q.waiters <- resp
			q.mu.Unlock()
			select {
			case msg := <-resp:
				w.Write([]byte(msg))
			case <-time.After(time.Duration(timeout) * time.Second): // таймаут
				w.WriteHeader(http.StatusNotFound)
			}
		} else {
			// нет таймаута и нет сообщений — 404
			q.mu.Unlock()
			w.WriteHeader(http.StatusNotFound)
		}

	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func main() {
	port := flag.String("port", "8080", "порт")
	flag.Parse()
	http.HandleFunc("/", handler)
	http.ListenAndServe(":"+*port, nil)
}
