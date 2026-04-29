package main

import (
	_ "embed"
	"encoding/json"
	"log"
	"math/rand"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

//go:embed index.html
var indexHTML []byte

type Role string

const (
	RoleRaja   Role = "raja"
	RoleRani   Role = "rani"
	RoleMantri Role = "mantri"
	RoleSipahi Role = "sipahi"
	RoleChor   Role = "chor"
)

type Phase string

const (
	PhaseLobby       Phase = "lobby"
	PhaseAwaitRaja   Phase = "awaiting_raja"
	PhaseAwaitSipahi Phase = "awaiting_sipahi"
	PhaseAwaitAccuse Phase = "awaiting_accuse"
	PhaseResolving   Phase = "resolving"
	PhaseGameOver    Phase = "game_over"
)

type Player struct {
	ID        string
	Name      string
	Send      chan []byte
	Role      Role
	Score     int
	Revealed  bool
	Connected bool
}

type ChatMsg struct {
	Sender string `json:"sender"`
	Text   string `json:"text"`
	Ts     int64  `json:"ts"`
}

type Room struct {
	Code        string
	HostID      string
	Capacity    int
	TotalRounds int
	Round       int
	Phase       Phase
	Players     map[string]*Player
	Order       []string
	Chat        []ChatMsg
	EndedAt     time.Time
	mu          sync.Mutex
}

type Hub struct {
	Rooms map[string]*Room
	mu    sync.RWMutex
}

var hub = &Hub{Rooms: map[string]*Room{}}

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool { return true },
}

func main() {
	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Write(indexHTML)
	})
	http.HandleFunc("/ws", handleWS)

	go janitor()

	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}
	log.Printf("listening on :%s", port)
	log.Fatal(http.ListenAndServe(":"+port, nil))
}

// ---- IDs / codes ----

func newID() string {
	const alpha = "abcdefghijklmnopqrstuvwxyz0123456789"
	b := make([]byte, 12)
	for i := range b {
		b[i] = alpha[rand.Intn(len(alpha))]
	}
	return string(b)
}

func newRoomCode() string {
	const alpha = "ABCDEFGHJKLMNPQRSTUVWXYZ"
	b := make([]byte, 4)
	for i := range b {
		b[i] = alpha[rand.Intn(len(alpha))]
	}
	return string(b)
}

func sanitizeName(s string) string {
	s = strings.TrimSpace(s)
	if len(s) > 24 {
		s = s[:24]
	}
	return s
}

// ---- WS entry ----

type inMsg struct {
	Type     string `json:"type"`
	Name     string `json:"name,omitempty"`
	Code     string `json:"code,omitempty"`
	Capacity int    `json:"capacity,omitempty"`
	Rounds   int    `json:"rounds,omitempty"`
	Text     string `json:"text,omitempty"`
	TargetID string `json:"targetId,omitempty"`
}

func handleWS(w http.ResponseWriter, r *http.Request) {
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	conn.SetReadLimit(8 * 1024)
	conn.SetReadDeadline(time.Now().Add(60 * time.Second))
	conn.SetPongHandler(func(string) error {
		conn.SetReadDeadline(time.Now().Add(60 * time.Second))
		return nil
	})

	var first inMsg
	if err := conn.ReadJSON(&first); err != nil {
		conn.Close()
		return
	}

	var room *Room
	var player *Player

	switch first.Type {
	case "create_room":
		name := sanitizeName(first.Name)
		if name == "" {
			sendErr(conn, "name required")
			conn.Close()
			return
		}
		if first.Capacity != 4 && first.Capacity != 5 {
			sendErr(conn, "capacity must be 4 or 5")
			conn.Close()
			return
		}
		if first.Rounds < 1 || first.Rounds > 50 {
			first.Rounds = 10
		}
		room = createRoom(first.Capacity, first.Rounds)
		player = &Player{
			ID:        newID(),
			Name:      name,
			Send:      make(chan []byte, 32),
			Connected: true,
		}
		room.mu.Lock()
		room.HostID = player.ID
		room.Players[player.ID] = player
		room.Order = append(room.Order, player.ID)
		room.mu.Unlock()

	case "join_room":
		name := sanitizeName(first.Name)
		code := strings.ToUpper(strings.TrimSpace(first.Code))
		if name == "" || len(code) != 4 {
			sendErr(conn, "name and 4-letter code required")
			conn.Close()
			return
		}
		hub.mu.RLock()
		room = hub.Rooms[code]
		hub.mu.RUnlock()
		if room == nil {
			sendErr(conn, "room not found")
			conn.Close()
			return
		}
		room.mu.Lock()
		var existing *Player
		for _, id := range room.Order {
			p := room.Players[id]
			if p.Name == name && !p.Connected {
				existing = p
				break
			}
		}
		if existing != nil {
			existing.Send = make(chan []byte, 32)
			existing.Connected = true
			player = existing
		} else {
			if len(room.Players) >= room.Capacity {
				room.mu.Unlock()
				sendErr(conn, "room is full")
				conn.Close()
				return
			}
			for _, p := range room.Players {
				if p.Name == name {
					room.mu.Unlock()
					sendErr(conn, "name already taken in this room")
					conn.Close()
					return
				}
			}
			if room.Phase != PhaseLobby {
				room.mu.Unlock()
				sendErr(conn, "game already in progress")
				conn.Close()
				return
			}
			player = &Player{
				ID:        newID(),
				Name:      name,
				Send:      make(chan []byte, 32),
				Connected: true,
			}
			room.Players[player.ID] = player
			room.Order = append(room.Order, player.ID)
		}
		room.mu.Unlock()

	default:
		sendErr(conn, "first message must be create_room or join_room")
		conn.Close()
		return
	}

	// Per-recipient session info, then shared state.
	b, _ := json.Marshal(map[string]any{"type": "session", "you": player.ID, "code": room.Code})
	if err := conn.WriteMessage(websocket.TextMessage, b); err != nil {
		conn.Close()
		return
	}

	go writePump(conn, player)

	// Replay chat history for catch-up.
	sendChatHistory(room, player)

	// If reclaiming an in-flight slot, the player's role may exist already.
	room.mu.Lock()
	currentRole := player.Role
	currentPhase := room.Phase
	room.mu.Unlock()
	if currentRole != "" && currentPhase != PhaseLobby && currentPhase != PhaseGameOver {
		sendJSON(player, map[string]any{"type": "your_role", "role": currentRole})
	}

	broadcastRoomState(room)

	readPump(conn, room, player)
}

func writePump(conn *websocket.Conn, p *Player) {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	defer conn.Close()
	for {
		select {
		case msg, ok := <-p.Send:
			if !ok {
				return
			}
			conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
			if err := conn.WriteMessage(websocket.TextMessage, msg); err != nil {
				return
			}
		case <-ticker.C:
			conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
			if err := conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				return
			}
		}
	}
}

func readPump(conn *websocket.Conn, room *Room, p *Player) {
	defer func() {
		markDisconnected(room, p)
		conn.Close()
	}()
	for {
		var m inMsg
		if err := conn.ReadJSON(&m); err != nil {
			return
		}
		handleMsg(room, p, m)
	}
}

func sendErr(conn *websocket.Conn, msg string) {
	b, _ := json.Marshal(map[string]any{"type": "error", "message": msg})
	conn.WriteMessage(websocket.TextMessage, b)
}

func sendJSON(p *Player, v any) {
	if !p.Connected || p.Send == nil {
		return
	}
	b, _ := json.Marshal(v)
	select {
	case p.Send <- b:
	default:
	}
}

// ---- Room lifecycle ----

func createRoom(capacity, rounds int) *Room {
	hub.mu.Lock()
	defer hub.mu.Unlock()
	var code string
	for {
		code = newRoomCode()
		if _, exists := hub.Rooms[code]; !exists {
			break
		}
	}
	r := &Room{
		Code:        code,
		Capacity:    capacity,
		TotalRounds: rounds,
		Phase:       PhaseLobby,
		Players:     map[string]*Player{},
	}
	hub.Rooms[code] = r
	return r
}

// ---- Dispatcher ----

func handleMsg(room *Room, p *Player, m inMsg) {
	switch m.Type {
	case "start_game":
		startGame(room, p)
	case "end_game":
		endGame(room, p)
	case "restart_round":
		restartRound(room, p)
	case "reveal":
		handleReveal(room, p)
	case "accuse":
		handleAccuse(room, p, m.TargetID)
	case "chat":
		handleChat(room, p.Name, m.Text)
	}
}

// ---- Game flow ----

func startGame(room *Room, p *Player) {
	room.mu.Lock()
	if room.HostID != p.ID {
		room.mu.Unlock()
		sendJSON(p, errMsg("only host can start"))
		return
	}
	if room.Phase != PhaseLobby {
		room.mu.Unlock()
		return
	}
	if len(room.Players) != room.Capacity {
		room.mu.Unlock()
		sendJSON(p, errMsg("waiting for players"))
		return
	}
	room.Round = 0
	for _, pp := range room.Players {
		pp.Score = 0
	}
	room.mu.Unlock()
	nextRound(room)
}

func endGame(room *Room, p *Player) {
	room.mu.Lock()
	if room.HostID != p.ID {
		room.mu.Unlock()
		return
	}
	if room.Phase == PhaseGameOver || room.Phase == PhaseLobby {
		room.mu.Unlock()
		return
	}
	room.Phase = PhaseGameOver
	room.EndedAt = time.Now()
	standings := computeStandings(room)
	room.mu.Unlock()
	broadcast(room, map[string]any{"type": "final_scores", "standings": standings, "reason": "host ended game"})
	broadcastRoomState(room)
}

func restartRound(room *Room, p *Player) {
	room.mu.Lock()
	if room.HostID != p.ID {
		room.mu.Unlock()
		return
	}
	if room.Phase == PhaseLobby || room.Phase == PhaseGameOver {
		room.mu.Unlock()
		return
	}
	if len(room.Players) != room.Capacity {
		room.mu.Unlock()
		sendJSON(p, errMsg("need full room to restart round"))
		return
	}
	for _, pp := range room.Players {
		if !pp.Connected {
			room.mu.Unlock()
			sendJSON(p, errMsg("waiting for everyone to reconnect"))
			return
		}
	}
	// Step back so nextRound replays the same round number.
	room.Round--
	room.mu.Unlock()
	handleChat(room, "system", "host restarted the round")
	nextRound(room)
}

func nextRound(room *Room) {
	room.mu.Lock()
	if room.Phase == PhaseGameOver {
		room.mu.Unlock()
		return
	}
	if room.Round >= room.TotalRounds {
		room.Phase = PhaseGameOver
		room.EndedAt = time.Now()
		standings := computeStandings(room)
		room.mu.Unlock()
		broadcast(room, map[string]any{"type": "final_scores", "standings": standings, "reason": "all rounds played"})
		broadcastRoomState(room)
		return
	}
	room.Round++
	roles := rolesForCapacity(room.Capacity)
	rand.Shuffle(len(roles), func(i, j int) { roles[i], roles[j] = roles[j], roles[i] })
	i := 0
	for _, id := range room.Order {
		pp := room.Players[id]
		pp.Role = roles[i]
		pp.Revealed = false
		i++
	}
	room.Phase = PhaseAwaitRaja
	round := room.Round
	of := room.TotalRounds
	roleByPlayer := map[string]Role{}
	for _, id := range room.Order {
		roleByPlayer[id] = room.Players[id].Role
	}
	room.mu.Unlock()

	// Send each player their own role privately.
	room.mu.Lock()
	for id, role := range roleByPlayer {
		pp := room.Players[id]
		room.mu.Unlock()
		sendJSON(pp, map[string]any{"type": "your_role", "role": role})
		room.mu.Lock()
	}
	room.mu.Unlock()

	broadcast(room, map[string]any{"type": "round_started", "round": round, "of": of})
	broadcastRoomState(room)
}

func rolesForCapacity(c int) []Role {
	if c == 5 {
		return []Role{RoleRaja, RoleRani, RoleMantri, RoleSipahi, RoleChor}
	}
	return []Role{RoleRaja, RoleMantri, RoleSipahi, RoleChor}
}

func handleReveal(room *Room, p *Player) {
	room.mu.Lock()
	switch room.Phase {
	case PhaseAwaitRaja:
		if p.Role != RoleRaja {
			room.mu.Unlock()
			return
		}
		p.Revealed = true
		room.Phase = PhaseAwaitSipahi
	case PhaseAwaitSipahi:
		if p.Role != RoleSipahi {
			room.mu.Unlock()
			return
		}
		p.Revealed = true
		room.Phase = PhaseAwaitAccuse
	default:
		room.mu.Unlock()
		return
	}
	room.mu.Unlock()
	broadcastRoomState(room)
}

func handleAccuse(room *Room, p *Player, targetID string) {
	room.mu.Lock()
	if room.Phase != PhaseAwaitAccuse || p.Role != RoleSipahi {
		room.mu.Unlock()
		return
	}
	target, ok := room.Players[targetID]
	if !ok || target.Revealed || target.ID == p.ID {
		room.mu.Unlock()
		return
	}
	correct := target.Role == RoleChor

	roles := map[string]Role{}
	deltas := map[string]int{}
	totals := map[string]int{}
	for _, id := range room.Order {
		pp := room.Players[id]
		roles[id] = pp.Role
		d := basePoints(pp.Role)
		switch pp.Role {
		case RoleSipahi:
			if correct {
				d = 500
			} else {
				d = 0
			}
		case RoleChor:
			if correct {
				d = 0
			} else {
				d = 500
			}
		}
		pp.Score += d
		pp.Revealed = true
		deltas[id] = d
		totals[id] = pp.Score
	}
	room.Phase = PhaseResolving
	isLast := room.Round >= room.TotalRounds
	accusedID := target.ID
	room.mu.Unlock()

	broadcast(room, map[string]any{
		"type":      "round_result",
		"accusedId": accusedID,
		"correct":   correct,
		"roles":     roles,
		"deltas":    deltas,
		"totals":    totals,
	})
	broadcastRoomState(room)

	go func() {
		time.Sleep(4 * time.Second)
		if isLast {
			room.mu.Lock()
			if room.Phase != PhaseGameOver {
				room.Phase = PhaseGameOver
				room.EndedAt = time.Now()
				standings := computeStandings(room)
				room.mu.Unlock()
				broadcast(room, map[string]any{"type": "final_scores", "standings": standings, "reason": "all rounds played"})
				broadcastRoomState(room)
			} else {
				room.mu.Unlock()
			}
			return
		}
		nextRound(room)
	}()
}

func basePoints(r Role) int {
	switch r {
	case RoleRaja:
		return 1000
	case RoleRani:
		return 900
	case RoleMantri:
		return 800
	}
	return 0
}

func computeStandings(room *Room) []map[string]any {
	type entry struct {
		ID, Name string
		Score    int
	}
	es := []entry{}
	for _, id := range room.Order {
		pp := room.Players[id]
		es = append(es, entry{pp.ID, pp.Name, pp.Score})
	}
	for i := 0; i < len(es); i++ {
		for j := i + 1; j < len(es); j++ {
			if es[j].Score > es[i].Score {
				es[i], es[j] = es[j], es[i]
			}
		}
	}
	out := []map[string]any{}
	for _, e := range es {
		out = append(out, map[string]any{"id": e.ID, "name": e.Name, "score": e.Score})
	}
	return out
}

// ---- Chat ----

func handleChat(room *Room, sender, text string) {
	text = strings.TrimSpace(text)
	if text == "" {
		return
	}
	if len(text) > 500 {
		text = text[:500]
	}
	msg := ChatMsg{Sender: sender, Text: text, Ts: time.Now().Unix()}
	room.mu.Lock()
	room.Chat = append(room.Chat, msg)
	if len(room.Chat) > 50 {
		room.Chat = room.Chat[len(room.Chat)-50:]
	}
	room.mu.Unlock()
	broadcast(room, map[string]any{"type": "chat", "sender": msg.Sender, "text": msg.Text, "ts": msg.Ts})
}

func sendChatHistory(room *Room, p *Player) {
	room.mu.Lock()
	history := append([]ChatMsg(nil), room.Chat...)
	room.mu.Unlock()
	for _, m := range history {
		sendJSON(p, map[string]any{"type": "chat", "sender": m.Sender, "text": m.Text, "ts": m.Ts})
	}
}

// ---- Broadcasting ----

func broadcast(room *Room, v any) {
	b, _ := json.Marshal(v)
	room.mu.Lock()
	conns := make([]*Player, 0, len(room.Order))
	for _, id := range room.Order {
		p := room.Players[id]
		if p.Connected {
			conns = append(conns, p)
		}
	}
	room.mu.Unlock()
	for _, p := range conns {
		select {
		case p.Send <- b:
		default:
		}
	}
}

func broadcastRoomState(room *Room) {
	room.mu.Lock()
	players := []map[string]any{}
	for _, id := range room.Order {
		p := room.Players[id]
		info := map[string]any{
			"id":        p.ID,
			"name":      p.Name,
			"score":     p.Score,
			"connected": p.Connected,
			"isHost":    p.ID == room.HostID,
			"revealed":  p.Revealed,
		}
		if p.Revealed {
			info["role"] = p.Role
		}
		players = append(players, info)
	}
	state := map[string]any{
		"type":        "room_state",
		"code":        room.Code,
		"host":        room.HostID,
		"capacity":    room.Capacity,
		"totalRounds": room.TotalRounds,
		"round":       room.Round,
		"phase":       room.Phase,
		"players":     players,
	}
	conns := make([]*Player, 0, len(room.Order))
	for _, id := range room.Order {
		p := room.Players[id]
		if p.Connected {
			conns = append(conns, p)
		}
	}
	room.mu.Unlock()
	b, _ := json.Marshal(state)
	for _, p := range conns {
		select {
		case p.Send <- b:
		default:
		}
	}
}

func errMsg(s string) map[string]any {
	return map[string]any{"type": "error", "message": s}
}

// ---- Disconnect ----

func markDisconnected(room *Room, p *Player) {
	room.mu.Lock()
	if !p.Connected {
		room.mu.Unlock()
		return
	}
	p.Connected = false
	isHost := p.ID == room.HostID
	inLobby := room.Phase == PhaseLobby
	name := p.Name

	var deleteCode string
	if inLobby {
		delete(room.Players, p.ID)
		for i, id := range room.Order {
			if id == p.ID {
				room.Order = append(room.Order[:i], room.Order[i+1:]...)
				break
			}
		}
		if isHost {
			if len(room.Order) > 0 {
				room.HostID = room.Order[0]
			} else {
				deleteCode = room.Code
			}
		}
	}
	room.mu.Unlock()

	if deleteCode != "" {
		hub.mu.Lock()
		delete(hub.Rooms, deleteCode)
		hub.mu.Unlock()
		return
	}

	broadcastRoomState(room)
	if !inLobby {
		handleChat(room, "system", name+" disconnected")
	}

	if isHost && !inLobby {
		room.mu.Lock()
		if room.Phase != PhaseGameOver {
			room.Phase = PhaseGameOver
			room.EndedAt = time.Now()
			standings := computeStandings(room)
			room.mu.Unlock()
			broadcast(room, map[string]any{"type": "final_scores", "standings": standings, "reason": "host disconnected"})
			broadcastRoomState(room)
		} else {
			room.mu.Unlock()
		}
	}
}

// ---- Janitor ----

func janitor() {
	t := time.NewTicker(2 * time.Minute)
	defer t.Stop()
	for range t.C {
		hub.mu.Lock()
		for code, r := range hub.Rooms {
			r.mu.Lock()
			anyConnected := false
			for _, p := range r.Players {
				if p.Connected {
					anyConnected = true
					break
				}
			}
			ended := r.Phase == PhaseGameOver && !r.EndedAt.IsZero() && time.Since(r.EndedAt) > 10*time.Minute
			r.mu.Unlock()
			if !anyConnected || ended {
				delete(hub.Rooms, code)
			}
		}
		hub.mu.Unlock()
	}
}
