package main

import (
	"log"
	"net/http"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

type Message struct {
	Type string   `json:"type"`
	From string   `json:"from"`
	To   string   `json:"to"`
	Text string   `json:"text"`
	Time string   `json:"time"`
	List []string `json:"list,omitempty"`
}

var (
	users    = make(map[string]*websocket.Conn)
	userLock = sync.RWMutex{}
	upgrader = websocket.Upgrader{
		CheckOrigin: func(r *http.Request) bool { return true },
	}
)

func broadcastUserList() {
	userLock.RLock()
	usernames := make([]string, 0, len(users))
	for name := range users {
		usernames = append(usernames, name)
	}
	userLock.RUnlock()

	msg := Message{Type: "user_list", List: usernames}

	userLock.RLock()
	for _, conn := range users {
		conn.WriteJSON(msg)
	}
	userLock.RUnlock()
}

func handleConnections(w http.ResponseWriter, r *http.Request) {
	ws, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer ws.Close()

	var username string

	for {
		var msg Message
		err := ws.ReadJSON(&msg)
		if err != nil {
			if username != "" {
				userLock.Lock()
				delete(users, username)
				userLock.Unlock()
				broadcastUserList()
			}
			break
		}

		msg.Time = time.Now().Format("15:04")

		switch msg.Type {
		case "join":
			username = msg.From
			userLock.Lock()
			users[username] = ws
			userLock.Unlock()
			broadcastUserList()

		case "message":
			userLock.RLock()
			if targetConn, ok := users[msg.To]; ok {
				targetConn.WriteJSON(msg)
			}
			userLock.RUnlock()
		}
	}
}

func main() {
	http.Handle("/", http.FileServer(http.Dir("./static")))
	http.HandleFunc("/ws", handleConnections)
	log.Println("GoChat server running on :8080")
	log.Fatal(http.ListenAndServe(":8080", nil))
}
