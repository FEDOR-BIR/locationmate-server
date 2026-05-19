package main

import (
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log"
	"math/big"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/gorilla/mux"
	"github.com/gorilla/websocket"
)

var upgrader = websocket.Upgrader{
	ReadBufferSize:  1024,
	WriteBufferSize: 1024,
	CheckOrigin:     func(r *http.Request) bool { return true },
}

type ClientProfile struct {
	Conn         *websocket.Conn
	AvatarBase64 string `json:"avatar"`
	LastBootTime int64  `json:"lastBootTime"`
}

type Room struct {
	ID      string
	Clients map[*websocket.Conn]*ClientProfile
	Key     []byte
	mu      sync.Mutex
}

var (
	rooms      = make(map[string]*Room)
	codeToRoom = make(map[string]string)
	mu         sync.Mutex
)

func generateCode() string {
	max := big.NewInt(1000000)
	n, _ := rand.Int(rand.Reader, max)
	return fmt.Sprintf("%06d", n.Int64())
}

func generateID() string {
	b := make([]byte, 16)
	rand.Read(b)
	return fmt.Sprintf("%x", b)
}

func generateKey() []byte {
	key := make([]byte, 32)
	rand.Read(key)
	return key
}

func pairGenerate(w http.ResponseWriter, r *http.Request) {
	code := generateCode()
	roomID := generateID()
	key := generateKey()
	room := &Room{
		ID:      roomID,
		Clients: make(map[*websocket.Conn]*ClientProfile),
		Key:     key,
	}
	mu.Lock()
	rooms[roomID] = room
	codeToRoom[code] = roomID
	mu.Unlock()
	json.NewEncoder(w).Encode(map[string]string{
		"code":      code,
		"sessionId": roomID,
		"key":       base64.StdEncoding.EncodeToString(key),
	})
}

func pairJoin(w http.ResponseWriter, r *http.Request) {
	var req struct{ Code string `json:"code"` }
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid request", 400)
		return
	}
	mu.Lock()
	roomID, ok := codeToRoom[req.Code]
	if !ok {
		mu.Unlock()
		http.Error(w, "invalid code", 404)
		return
	}
	room, exists := rooms[roomID]
	if !exists {
		mu.Unlock()
		http.Error(w, "room not found", 500)
		return
	}
	key := room.Key
	mu.Unlock()
	json.NewEncoder(w).Encode(map[string]string{
		"roomId": roomID,
		"key":    base64.StdEncoding.EncodeToString(key),
	})
}

func wsHandler(w http.ResponseWriter, r *http.Request) {
	roomID := r.URL.Query().Get("room")
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Println("upgrade:", err)
		return
	}

	mu.Lock()
	room, ok := rooms[roomID]
	if !ok {
		mu.Unlock()
		conn.Close()
		return
	}
	profile := &ClientProfile{
		Conn:         conn,
		AvatarBase64: "",
		LastBootTime: 0,
	}
	room.mu.Lock()
	room.Clients[conn] = profile
	notifyMsg, _ := json.Marshal(map[string]interface{}{
		"type":         "user_joined",
		"avatar":       profile.AvatarBase64,
		"lastBootTime": profile.LastBootTime,
	})
	for client := range room.Clients {
		if client != conn {
			client.WriteMessage(websocket.TextMessage, notifyMsg)
		}
	}
	room.mu.Unlock()
	mu.Unlock()

	defer func() {
		mu.Lock()
		room.mu.Lock()
		delete(room.Clients, conn)
		leaveMsg, _ := json.Marshal(map[string]string{"type": "user_left"})
		for client := range room.Clients {
			client.WriteMessage(websocket.TextMessage, leaveMsg)
		}
		room.mu.Unlock()
		mu.Unlock()
		conn.Close()
	}()

	for {
		conn.SetReadDeadline(time.Now().Add(60 * time.Second))
		_, msg, err := conn.ReadMessage()
		if err != nil {
			break
		}
		var incoming map[string]interface{}
		if err := json.Unmarshal(msg, &incoming); err != nil {
			continue
		}
		room.mu.Lock()
		senderProfile := room.Clients[conn]
		if avatar, ok := incoming["avatar"]; ok {
			senderProfile.AvatarBase64 = avatar.(string)
		}
		if bootTime, ok := incoming["lastBootTime"]; ok {
			senderProfile.LastBootTime = int64(bootTime.(float64))
		}
		outgoing := map[string]interface{}{
			"type":         incoming["type"],
			"data":         incoming["data"],
			"battery":      incoming["battery"],
			"avatar":       senderProfile.AvatarBase64,
			"lastBootTime": senderProfile.LastBootTime,
		}
		for client := range room.Clients {
			if client != conn {
				msg, _ := json.Marshal(outgoing)
				client.WriteMessage(websocket.TextMessage, msg)
			}
		}
		room.mu.Unlock()
	}
}

func main() {
	r := mux.NewRouter()
	r.HandleFunc("/pair/generate", pairGenerate).Methods("POST")
	r.HandleFunc("/pair/join", pairJoin).Methods("POST")
	r.HandleFunc("/ws", wsHandler)

	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}
	log.Printf("Сервер слушает :%s", port)
	log.Fatal(http.ListenAndServe(":"+port, r))
}
