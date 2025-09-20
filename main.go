package main

import (
	"compress/flate"
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/joho/godotenv"
	"gopkg.in/yaml.v3"
)

const (
	appPort               = 8087
	defaultCSVFilename    = "thresholds.csv"
	defaultConfigFilename = "config.yaml"
	defaultHistoryMax     = 1000
	epsilon               = 1e-3 // price comparison tolerance

	// client websocket keepalive
	writeWait  = 10 * time.Second
	pongWait   = 60 * time.Second
	pingPeriod = pongWait * 9 / 10
)

var (
	// Real-time Stocks WebSocket. For delayed, set POLYGON_WS_URL= wss://delayed.polygon.io/stocks
	defaultPolygonWS = "wss://socket.polygon.io/stocks"

	upgrader = websocket.Upgrader{
		CheckOrigin:       func(r *http.Request) bool { return true },
		EnableCompression: true, // reduce payload size to browser
	}
)

/* ==========================
   Types shared with frontend
   ========================== */

type level struct {
	Label        string  `json:"label"`
	Threshold    float64 `json:"threshold"`
	BigThreshold float64 `json:"bigThreshold"`
}

type configResponse struct {
	Levels       []level `json:"levels"`
	HistoryLimit int     `json:"historyLimit"`
}

type subscribeMsg struct {
	Type         string  `json:"type"` // "subscribe"
	Symbol       string  `json:"symbol"`
	Threshold    float64 `json:"threshold"`
	BigThreshold float64 `json:"big"`
	Silent       bool    `json:"silent"` // client-side only (audio), ignored by server
}

type statusMsg struct {
	Type   string `json:"type"` // "status"
	Level  string `json:"level"`
	Text   string `json:"text"`
	When   string `json:"when"`
	Detail string `json:"detail,omitempty"`
}

type quoteEvent struct {
	Type string  `json:"type"` // "quote"
	Sym  string  `json:"sym"`
	Bid  float64 `json:"bid"`
	Ask  float64 `json:"ask"`
	Time string  `json:"time"` // mm:ss local
}

type tradeEvent struct {
	Type      string  `json:"type"` // "trade"
	Sym       string  `json:"sym"`
	Price     float64 `json:"price"`
	Size      float64 `json:"size"`
	AmountStr string  `json:"amountStr"`
	Amount    float64 `json:"amount"`
	Time      string  `json:"time"`

	Side  string  `json:"side"`  // "above_ask","at_ask","between_mid","between_ask","between_bid","at_bid","below_bid"
	Color string  `json:"color"` // for completeness
	Big   bool    `json:"big"`
	Bid   float64 `json:"bid"`
	Ask   float64 `json:"ask"`
}

/* ==========================
   Polygon payloads (subset)
   ========================== */

type polygonBase struct {
	Ev string `json:"ev"`
}

type polygonQuote struct {
	Ev  string  `json:"ev"`
	Sym string  `json:"sym"`
	BP  float64 `json:"bp"`
	AP  float64 `json:"ap"`
	T   int64   `json:"t"` // SIP ms
}

type polygonTrade struct {
	Ev  string  `json:"ev"`
	Sym string  `json:"sym"`
	P   float64 `json:"p"`
	S   float64 `json:"s"`
	T   int64   `json:"t"` // SIP ms
}

/* ===========
   Misc utils
   =========== */

func nowStr() string { return time.Now().Format("15:04:05") }

func formatMMSS(ms int64) string {
	t := time.Unix(0, ms*int64(time.Millisecond)).Local()
	return t.Format("15:04")
}

func formatAmount(amount float64) string {
	if amount >= 1_000_000 {
		m := amount / 1_000_000
		f := math.Floor(m*10) / 10
		if f == math.Trunc(f) {
			return fmt.Sprintf("%.0f million", f)
		}
		return fmt.Sprintf("%.1f million", f)
	}
	if amount >= 1_000 {
		k := amount / 1_000
		f := math.Floor(k*10) / 10
		if f == math.Trunc(f) {
			return fmt.Sprintf("%.0fK", f)
		}
		return fmt.Sprintf("%.1fK", f)
	}
	return fmt.Sprintf("%0.2f", amount)
}

func classify(price, bid, ask float64) (side string, color string) {
	if bid == 0 || ask == 0 {
		return "between_mid", "white"
	}
	if math.Abs(price-ask) < epsilon {
		return "at_ask", "green"
	}
	if math.Abs(price-bid) < epsilon {
		return "at_bid", "red"
	}
	if price > ask+epsilon {
		return "above_ask", "yellow"
	}
	if price < bid-epsilon {
		return "below_bid", "magenta"
	}
	da := math.Abs(price - ask)
	db := math.Abs(price - bid)
	if math.Abs(da-db) < 1e-9 {
		return "between_mid", "white"
	}
	if da < db {
		return "between_ask", "white"
	}
	return "between_bid", "white"
}

/* ===================
   YAML app config
   =================== */

type appConfig struct {
	HistoryMax int `yaml:"history_max"`
}

func ensureConfigExists(path string) error {
	if _, err := os.Stat(path); err == nil {
		return nil
	}
	def := "history_max: 1000\n"
	return os.WriteFile(path, []byte(def), 0644)
}

func loadConfig(path string) (appConfig, error) {
	var cfg appConfig
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return appConfig{HistoryMax: defaultHistoryMax}, nil
		}
		return appConfig{}, err
	}
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return appConfig{}, err
	}
	if cfg.HistoryMax <= 0 {
		cfg.HistoryMax = defaultHistoryMax
	}
	return cfg, nil
}

/* ===========================
   CSV thresholds (dropdown)
   =========================== */

func ensureCSVExists(path string) error {
	if _, err := os.Stat(path); err == nil {
		return nil
	}
	def := `dollar_label,threshold,big_threshold
$2,200,2000
$4,400,4000
$5,500,5000
$10,1000,10000
$20,2000,20000
$30,3000,30000
$40,4000,40000
$50,5000,50000
$60,6000,60000
$70,7000,70000
$80,8000,80000
$90,9000,90000
$100,10000,100000
$110,11000,110000
$120,12000,120000
$130,13000,130000
$140,14000,140000
$150,15000,150000
$160,16000,160000
$170,17000,170000
$180,18000,180000
$190,19000,190000
$200,20000,200000
$250,25000,250000
$300,30000,300000
$350,35000,350000
$400,40000,400000
$450,45000,450000
$500,50000,500000
$550,55000,550000
$600,60000,600000
$650,65000,650000
$700,70000,700000
$750,75000,750000
`
	return os.WriteFile(path, []byte(def), 0644)
}

func loadLevelsFromCSV(path string) ([]level, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	r := csv.NewReader(f)
	rows, err := r.ReadAll()
	if err != nil {
		return nil, err
	}
	if len(rows) <= 1 {
		return nil, errors.New("thresholds.csv has no data rows")
	}
	var lvls []level
	for i, row := range rows {
		if i == 0 || len(row) < 3 {
			continue
		}
		label := strings.TrimSpace(row[0])
		var thr, big float64
		fmt.Sscanf(strings.TrimSpace(row[1]), "%f", &thr)
		fmt.Sscanf(strings.TrimSpace(row[2]), "%f", &big)
		lvls = append(lvls, level{Label: label, Threshold: thr, BigThreshold: big})
	}
	return lvls, nil
}

/* ==============================
   Client connection on the server
   ============================== */

type wsWriter struct {
	c  *websocket.Conn
	mu sync.Mutex
}

func (w *wsWriter) writeJSON(v any) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	_ = w.c.SetWriteDeadline(time.Now().Add(writeWait))
	return w.c.WriteJSON(v)
}

func (w *wsWriter) writeMessage(mt int, payload []byte) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	_ = w.c.SetWriteDeadline(time.Now().Add(writeWait))
	return w.c.WriteMessage(mt, payload)
}

type client struct {
	conn      *websocket.Conn
	writer    *wsWriter
	send      chan any
	symbol    string
	threshold float64
	big       float64
}

/* =====================
   Broker (fan-out hub)
   ===================== */

type nbboVal struct {
	bid float64
	ask float64
}

type broker struct {
	apiKey string
	wsURL  string

	// client management
	register   chan *client
	unregister chan *client

	// watchers per symbol
	watchers map[string]map[*client]struct{}

	// current NBBO per symbol
	nbbos map[string]nbboVal

	// upstream polygon connection & state
	poly      *websocket.Conn
	subs      map[string]bool // symbols currently subscribed upstream
	reconnect chan struct{}   // signal to reconnect
}

func newBroker(apiKey, wsURL string) *broker {
	return &broker{
		apiKey:     apiKey,
		wsURL:      wsURL,
		register:   make(chan *client),
		unregister: make(chan *client),
		watchers:   make(map[string]map[*client]struct{}),
		nbbos:      make(map[string]nbboVal),
		subs:       make(map[string]bool),
		reconnect:  make(chan struct{}, 1),
	}
}

func (b *broker) run() {
	var (
		polyErr  = make(chan error, 1)
		polyMsgs = make(chan []json.RawMessage, 1024) // batches from Polygon
	)

	connect := func() {
		for {
			// enable compression on upstream link if supported by provider
			d := websocket.Dialer{EnableCompression: true}
			c, _, err := d.Dial(b.wsURL, nil)
			if err != nil {
				log.Printf("Polygon dial failed: %v; retrying in 2s", err)
				time.Sleep(2 * time.Second)
				continue
			}
			b.poly = c
			// auth
			if err := b.poly.WriteJSON(map[string]string{"action": "auth", "params": b.apiKey}); err != nil {
				log.Printf("Polygon auth write failed: %v", err)
				_ = b.poly.Close()
				b.poly = nil
				time.Sleep(2 * time.Second)
				continue
			}
			// subscribe to all active symbols (union)
			if len(b.subs) > 0 {
				params := make([]string, 0, len(b.subs)*2)
				for sym := range b.subs {
					params = append(params, "T."+sym, "Q."+sym)
				}
				if err := b.poly.WriteJSON(map[string]string{
					"action": "subscribe",
					"params": strings.Join(params, ","),
				}); err != nil {
					log.Printf("Polygon subscribe write failed: %v", err)
					_ = b.poly.Close()
					b.poly = nil
					time.Sleep(2 * time.Second)
					continue
				}
			}
			// reader
			go func(pc *websocket.Conn) {
				for {
					_, data, err := pc.ReadMessage()
					if err != nil {
						polyErr <- err
						return
					}
					var arr []json.RawMessage
					if err := json.Unmarshal(data, &arr); err != nil {
						continue
					}
					select {
					case polyMsgs <- arr:
					default:
						// downstream slow -> drop batch to keep up
					}
				}
			}(b.poly)
			log.Printf("Polygon connected and subscribed to %d symbols", len(b.subs))
			return
		}
	}

	closePoly := func() {
		if b.poly != nil {
			_ = b.poly.Close()
			b.poly = nil
		}
	}

	// lazy connect only when needed
	if b.poly == nil {
		connect()
	}

	for {
		select {
		case c := <-b.register:
			// add client
			m := b.watchers[c.symbol]
			if m == nil {
				m = make(map[*client]struct{})
				b.watchers[c.symbol] = m
			}
			m[c] = struct{}{}
			// mark symbol for upstream subscription
			if !b.subs[c.symbol] {
				b.subs[c.symbol] = true
				if b.poly != nil {
					// subscribe just this symbol
					_ = b.poly.WriteJSON(map[string]string{
						"action": "subscribe",
						"params": "T." + c.symbol + ",Q." + c.symbol,
					})
				}
			}
			// prime client with last NBBO if we have it
			if nb, ok := b.nbbos[c.symbol]; ok {
				_ = c.writer.writeJSON(quoteEvent{
					Type: "quote", Sym: c.symbol, Bid: nb.bid, Ask: nb.ask, Time: nowStr(),
				})
			}

		case c := <-b.unregister:
			// remove client
			if m, ok := b.watchers[c.symbol]; ok {
				delete(m, c)
				if len(m) == 0 {
					delete(b.watchers, c.symbol)
					// upstream unsubscribe if nobody is watching this symbol
					if b.subs[c.symbol] && b.poly != nil {
						_ = b.poly.WriteJSON(map[string]string{
							"action": "unsubscribe",
							"params": "T." + c.symbol + ",Q." + c.symbol,
						})
					}
					delete(b.subs, c.symbol)
				}
			}

		case arr := <-polyMsgs:
			// handle polygon messages
			for _, item := range arr {
				var base polygonBase
				if err := json.Unmarshal(item, &base); err != nil {
					continue
				}
				switch base.Ev {
				case "Q":
					var q polygonQuote
					if err := json.Unmarshal(item, &q); err != nil {
						continue
					}
					b.nbbos[q.Sym] = nbboVal{bid: q.BP, ask: q.AP}
					// fan out quote to watchers
					if watchers := b.watchers[q.Sym]; len(watchers) > 0 {
						ev := quoteEvent{
							Type: "quote", Sym: q.Sym, Bid: q.BP, Ask: q.AP, Time: formatMMSS(q.T),
						}
						for cl := range watchers {
							select { case cl.send <- ev: default: /* drop if slow */ }
						}
					}

				case "T":
					var t polygonTrade
					if err := json.Unmarshal(item, &t); err != nil {
						continue
					}
					amount := t.P * t.S
					watchers := b.watchers[t.Sym]
					if len(watchers) == 0 {
						continue
					}
					nb := b.nbbos[t.Sym]
					side, color := classify(t.P, nb.bid, nb.ask)
					for cl := range watchers {
						if amount < cl.threshold {
							continue
						}
						msg := tradeEvent{
							Type:      "trade",
							Sym:       t.Sym,
							Price:     t.P,
							Size:      t.S,
							Amount:    amount,
							AmountStr: formatAmount(amount),
							Time:      formatMMSS(t.T),
							Side:      side,
							Color:     color,
							Big:       amount >= cl.big,
							Bid:       nb.bid,
							Ask:       nb.ask,
						}
						select { case cl.send <- msg: default: /* drop if slow */ }
					}

				case "status":
					// Ignore or log; can be forwarded if desired.
				default:
					// ignore other event types
				}
			}

		case err := <-polyErr:
			log.Printf("Polygon stream error: %v (reconnecting…)", err)
			closePoly()
			time.Sleep(2 * time.Second)
			connect()

		case <-b.reconnect:
			closePoly()
			time.Sleep(200 * time.Millisecond)
			connect()
		}
	}
}

/* ===========================
   HTTP/WebSocket handlers
   =========================== */

func handleWS(w http.ResponseWriter, r *http.Request, hub *broker) {
	cli, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Println("upgrade:", err)
		return
	}
	// ensure close on return
	defer cli.Close()

	// enable write compression & prefer speed (small messages, high rate)
	cli.EnableWriteCompression(true)
	_ = cli.SetCompressionLevel(flate.BestSpeed)

	writer := &wsWriter{c: cli}
	_ = writer.writeJSON(statusMsg{Type: "status", Level: "info", Text: "Connected", When: nowStr()})

	// Keepalive: configure read deadline and pong handler
	cli.SetReadLimit(4096)
	_ = cli.SetReadDeadline(time.Now().Add(pongWait))
	cli.SetPongHandler(func(string) error {
		_ = cli.SetReadDeadline(time.Now().Add(pongWait))
		return nil
	})

	// Read initial subscribe
	_, raw, err := cli.ReadMessage()
	if err != nil {
		_ = writer.writeJSON(statusMsg{Type: "status", Level: "error", Text: "No subscribe message", When: nowStr(), Detail: err.Error()})
		return
	}
	var sub subscribeMsg
	if err := json.Unmarshal(raw, &sub); err != nil || sub.Type != "subscribe" {
		_ = writer.writeJSON(statusMsg{Type: "status", Level: "error", Text: "Malformed subscribe message", When: nowStr()})
		return
	}
	symbol := strings.ToUpper(strings.TrimSpace(sub.Symbol))
	if symbol == "" {
		_ = writer.writeJSON(statusMsg{Type: "status", Level: "error", Text: "Empty symbol", When: nowStr()})
		return
	}

	// Set up per-client state
	c := &client{
		conn:      cli,
		writer:    writer,
		send:      make(chan any, 512),
		symbol:    symbol,
		threshold: sub.Threshold,
		big:       sub.BigThreshold,
	}

	// Writer pump
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go func() {
		ticker := time.NewTicker(pingPeriod)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case v, ok := <-c.send:
				if !ok {
					return
				}
				if err := c.writer.writeJSON(v); err != nil {
					cancel()
					return
				}
			case <-ticker.C:
				if err := c.writer.writeMessage(websocket.PingMessage, nil); err != nil {
					cancel()
					return
				}
			}
		}
	}()

	// Control reader: detect tab closing / reload
	go func() {
		defer cancel()
		for {
			if _, _, err := cli.ReadMessage(); err != nil {
				return
			}
		}
	}()

	// Register client to hub
	_ = writer.writeJSON(statusMsg{Type: "status", Level: "info", Text: fmt.Sprintf("Subscribing %s (%.0f / %.0f)", c.symbol, c.threshold, c.big), When: nowStr()})
	hub.register <- c

	// Wait until closed
	<-ctx.Done()

	// Unregister and cleanup
	hub.unregister <- c
	close(c.send)
	_ = writer.writeJSON(statusMsg{Type: "status", Level: "info", Text: "Disconnected", When: nowStr()})
}

/* =====
   main
   ===== */

func withCache(h http.Handler, cacheControl string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if cacheControl != "" {
			w.Header().Set("Cache-Control", cacheControl)
		}
		h.ServeHTTP(w, r)
	})
}

func main() {
	_ = godotenv.Load()
	apiKey := os.Getenv("POLYGON_API_KEY")
	if apiKey == "" {
		log.Fatal("POLYGON_API_KEY is missing (.env)")
	}
	wsURL := os.Getenv("POLYGON_WS_URL")
	if wsURL == "" {
		wsURL = defaultPolygonWS
	}

	// config + thresholds
	if err := ensureConfigExists(defaultConfigFilename); err != nil {
		log.Fatalf("create %s: %v", defaultConfigFilename, err)
	}
	cfg, err := loadConfig(defaultConfigFilename)
	if err != nil {
		log.Fatalf("load %s: %v", defaultConfigFilename, err)
	}
	if err := ensureCSVExists(defaultCSVFilename); err != nil {
		log.Fatalf("create %s: %v", defaultCSVFilename, err)
	}
	levels, err := loadLevelsFromCSV(defaultCSVFilename)
	if err != nil {
		log.Fatalf("load %s: %v", defaultCSVFilename, err)
	}

	// start broker (single Polygon WS, fans out to all tabs)
	hub := newBroker(apiKey, wsURL)
	go hub.run()

	// routes
	mux := http.NewServeMux()
	webDir := "web"
	abs, _ := filepath.Abs(webDir)
	log.Printf("Serving static from %s", abs)

	// index: always revalidate
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-cache")
		http.ServeFile(w, r, filepath.Join(webDir, "index.html"))
	})

	// serve the service worker at the root scope and make it always check for updates
	mux.HandleFunc("/sw.js", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-cache")
		http.ServeFile(w, r, filepath.Join(webDir, "sw.js"))
	})

	// /assets -> short cache (JS/CSS may change during dev)
	mux.Handle("/assets/", withCache(
		http.StripPrefix("/assets/", http.FileServer(http.Dir(webDir))),
		"public, max-age=86400",
	))

	// /sounds -> long cache (WAVs are immutable)
	mux.Handle("/sounds/", withCache(
		http.StripPrefix("/sounds/", http.FileServer(http.Dir(filepath.Join(webDir, "sounds")))),
		"public, max-age=31536000, immutable",
	))

	mux.HandleFunc("/api/config", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		// This data changes with your CSV/config; never cache.
		w.Header().Set("Cache-Control", "no-store")
		_ = json.NewEncoder(w).Encode(configResponse{
			Levels:       levels,
			HistoryLimit: cfg.HistoryMax,
		})
	})

	mux.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		handleWS(w, r, hub)
	})

	addr := fmt.Sprintf(":%d", appPort)
	log.Printf("ticksonic-web running on http://localhost%s", addr)
	log.Fatal(http.ListenAndServe(addr, mux))
}
