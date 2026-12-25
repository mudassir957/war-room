package api

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"

	"github.com/mudassir957/war-room/internal/hub"
	"github.com/mudassir957/war-room/internal/order"
	"github.com/mudassir957/war-room/internal/store"
)

//go:embed index.html
var page []byte

var (
	clients   = promauto.NewGauge(prometheus.GaugeOpts{Name: "warroom_ws_clients", Help: "Open WebSocket connections."})
	events    = promauto.NewCounter(prometheus.CounterOpts{Name: "warroom_events_total", Help: "Events written."})
	conflicts = promauto.NewCounter(prometheus.CounterOpts{Name: "warroom_conflicts_total", Help: "Rejected stale updates."})
)

const channel = "warroom:events"

type Server struct {
	Store *store.Store
	Redis *redis.Client
	Hub   *hub.Hub
	Stop  context.Context // cancelled on shutdown
}

func (s *Server) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Write(page)
	})
	mux.HandleFunc("GET /healthz", s.health)
	mux.Handle("GET /metrics", promhttp.Handler())
	mux.HandleFunc("GET /rooms/{room}/cards", s.list)
	mux.HandleFunc("POST /rooms/{room}/cards", s.create)
	mux.HandleFunc("PUT /rooms/{room}/cards/{id}", s.update)
	mux.HandleFunc("GET /rooms/{room}/presence", s.presence)
	mux.HandleFunc("GET /rooms/{room}/ws", s.ws)
	return mux
}

// Subscribe forwards events published by any replica to local clients.
func (s *Server) Subscribe() {
	sub := s.Redis.Subscribe(s.Stop, channel)
	defer sub.Close()
	for {
		select {
		case <-s.Stop.Done():
			return
		case msg := <-sub.Channel():
			var e store.Event
			if err := json.Unmarshal([]byte(msg.Payload), &e); err != nil {
				log.Println("bad message:", err)
				continue
			}
			s.Hub.Broadcast <- e
		}
	}
}

func (s *Server) publish(ctx context.Context, e store.Event) {
	events.Inc()
	data, _ := json.Marshal(e)
	// The event is already saved. If Redis fails, clients catch up from the database.
	if err := s.Redis.Publish(ctx, channel, data).Err(); err != nil {
		log.Println("publish:", err)
	}
}

func reply(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

func fail(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, store.ErrConflict):
		conflicts.Inc()
		http.Error(w, err.Error(), http.StatusConflict)
	case errors.Is(err, order.ErrBadKey):
		http.Error(w, err.Error(), http.StatusBadRequest)
	default:
		log.Println(err)
		http.Error(w, "internal error", http.StatusInternalServerError)
	}
}

func decode(w http.ResponseWriter, r *http.Request, v any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, 4096)
	if err := json.NewDecoder(r.Body).Decode(v); err != nil {
		http.Error(w, "invalid JSON", http.StatusBadRequest)
		return false
	}
	return true
}

func validCard(title, col string) bool {
	return strings.TrimSpace(title) != "" && len(title) <= 200 &&
		(col == "todo" || col == "doing" || col == "done")
}

func (s *Server) health(w http.ResponseWriter, r *http.Request) {
	if s.Store.Ping(r.Context()) != nil || s.Redis.Ping(r.Context()).Err() != nil {
		http.Error(w, "not ready", http.StatusServiceUnavailable)
		return
	}
	w.Write([]byte("ok\n"))
}

func (s *Server) list(w http.ResponseWriter, r *http.Request) {
	cards, err := s.Store.Cards(r.Context(), r.PathValue("room"))
	if err != nil {
		fail(w, err)
		return
	}
	reply(w, http.StatusOK, cards)
}

func (s *Server) create(w http.ResponseWriter, r *http.Request) {
	var in struct{ Title, Col string }
	if !decode(w, r, &in) {
		return
	}
	if !validCard(in.Title, in.Col) {
		http.Error(w, "need a title (max 200 bytes) and col todo, doing or done", http.StatusBadRequest)
		return
	}
	e, err := s.Store.Create(r.Context(), r.PathValue("room"), in.Title, in.Col)
	if err != nil {
		fail(w, err)
		return
	}
	s.publish(r.Context(), e)
	reply(w, http.StatusCreated, e.Card)
}

// update edits or moves a card. "after" and "before" are the positions of
// the new neighbours; leave both out to keep the current position "pos".
func (s *Server) update(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Title, Col, Pos, After, Before string
		Version                        int
	}
	if !decode(w, r, &in) {
		return
	}
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || !validCard(in.Title, in.Col) {
		http.Error(w, "bad card", http.StatusBadRequest)
		return
	}
	pos := in.Pos
	if in.After != "" || in.Before != "" || pos == "" {
		if pos, err = order.Between(in.After, in.Before); err != nil {
			fail(w, err)
			return
		}
	} else if _, err = order.Between(pos, ""); err != nil {
		fail(w, err)
		return
	}
	e, err := s.Store.Update(r.Context(), store.Card{
		ID: id, Room: r.PathValue("room"), Title: in.Title, Col: in.Col, Pos: pos, Version: in.Version,
	})
	if err != nil {
		fail(w, err)
		return
	}
	s.publish(r.Context(), e)
	reply(w, http.StatusOK, e.Card)
}

func (s *Server) presence(w http.ResponseWriter, r *http.Request) {
	prefix := "presence:" + r.PathValue("room") + ":"
	users := []string{}
	it := s.Redis.Scan(r.Context(), 0, escape(prefix)+"*", 100).Iterator()
	for it.Next(r.Context()) {
		users = append(users, strings.TrimPrefix(it.Val(), prefix))
	}
	if err := it.Err(); err != nil {
		fail(w, err)
		return
	}
	reply(w, http.StatusOK, users)
}

// escape stops room names from acting as Redis wildcards.
func escape(s string) string {
	return strings.NewReplacer(`\`, `\\`, `*`, `\*`, `?`, `\?`, `[`, `\[`).Replace(s)
}

func (s *Server) ws(w http.ResponseWriter, r *http.Request) {
	room := r.PathValue("room")
	user := r.URL.Query().Get("user")
	if user == "" || len(user) > 40 {
		http.Error(w, "user is required (max 40 bytes)", http.StatusBadRequest)
		return
	}
	last, _ := strconv.ParseInt(r.URL.Query().Get("last_seq"), 10, 64)

	conn, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	defer conn.CloseNow()
	ctx := conn.CloseRead(r.Context()) // cancelled when the browser disconnects

	// Join BEFORE replaying, so nothing can slip between the two.
	c := hub.NewClient(room)
	s.Hub.Join <- c
	clients.Inc()
	key := "presence:" + room + ":" + user
	s.Redis.Set(ctx, key, 1, 25*time.Second)
	defer func() {
		s.Hub.Leave <- c
		clients.Dec()
	}()

	// catchUp sends everything after "last" from the database, in order.
	catchUp := func() error {
		for {
			batch, err := s.Store.Since(ctx, room, last)
			if err != nil || len(batch) == 0 {
				return err
			}
			for _, e := range batch {
				if err := send(ctx, conn, e); err != nil {
					return err
				}
				last = e.Seq
			}
		}
	}
	if catchUp() != nil {
		return
	}

	tick := time.NewTicker(10 * time.Second)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.Stop.Done():
			conn.Close(websocket.StatusGoingAway, "server restarting")
			return
		case e, ok := <-c.Send:
			if !ok {
				conn.Close(websocket.StatusPolicyViolation, "too slow")
				return
			}
			switch {
			case e.Seq <= last: // already sent
			case e.Seq == last+1:
				if send(ctx, conn, e) != nil {
					return
				}
				last = e.Seq
			default: // a gap: messages arrived out of order or were lost
				if catchUp() != nil {
					return
				}
			}
		case <-tick.C:
			s.Redis.Set(ctx, key, 1, 25*time.Second)
			if conn.Ping(ctx) != nil || catchUp() != nil {
				return
			}
		}
	}
}

func send(ctx context.Context, conn *websocket.Conn, e store.Event) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return wsjson.Write(ctx, conn, e)
}