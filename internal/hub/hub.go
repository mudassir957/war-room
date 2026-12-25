// Package hub tracks connected clients per room. One goroutine owns the
// map, so no locks are needed.
package hub

import "github.com/mudassir957/war-room/internal/store"

type Client struct {
	Room string
	Send chan store.Event // closed by the hub when the client is removed
}

func NewClient(room string) *Client {
	return &Client{Room: room, Send: make(chan store.Event, 64)}
}

type Hub struct {
	Join, Leave chan *Client
	Broadcast   chan store.Event
}

func New() *Hub {
	return &Hub{
		Join:      make(chan *Client),
		Leave:     make(chan *Client),
		Broadcast: make(chan store.Event, 256),
	}
}

func (h *Hub) Run() {
	rooms := map[string]map[*Client]bool{}
	remove := func(c *Client) {
		if rooms[c.Room][c] {
			delete(rooms[c.Room], c)
			close(c.Send)
			if len(rooms[c.Room]) == 0 {
				delete(rooms, c.Room)
			}
		}
	}
	for {
		select {
		case c := <-h.Join:
			if rooms[c.Room] == nil {
				rooms[c.Room] = map[*Client]bool{}
			}
			rooms[c.Room][c] = true
		case c := <-h.Leave:
			remove(c)
		case e := <-h.Broadcast:
			for c := range rooms[e.Room] {
				select {
				case c.Send <- e:
				default: // queue full: drop the slow client, it reconnects and replays
					remove(c)
				}
			}
		}
	}
}