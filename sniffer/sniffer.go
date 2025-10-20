package main

import (
	"encoding/json"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/nats-io/nats.go"
)

type Message map[string]interface{}

// Subjects (case-sensitive!)
const (
	topicTruckStatus         = "trucks.status"
	topicFireStatus          = "fires.Status" // note capital S
	topicFireClaim           = "trucks.fire.claim"
	topicWaterRequestLegacy  = "trucks.water.request"
	topicWaterApprovalLegacy = "trucks.water.approval"
	topicWaterRequestRA      = "water.request"
	topicWaterReplyRA        = "water.reply"
	topicWaterReleaseRA      = "water.release"
	topicDebug               = "debug.logs"
)

func f64(m Message, key string) (int, bool) {
	if v, ok := m[key].(float64); ok {
		return int(v), true
	}
	return 0, false
}
func s(m Message, key string) (string, bool) {
	if v, ok := m[key].(string); ok {
		return v, true
	}
	return "", false
}
func tsNow() string { return time.Now().Format("15:04:05.000") }

func main() {
	url := os.Getenv("NATS_URL")
	if url == "" {
		url = nats.DefaultURL
	}
	verbose := os.Getenv("VERBOSE") == "1"

	// Simple, consistent logs
	log.SetFlags(0)
	log.SetPrefix("")

	nc, err := nats.Connect(url, nats.Name("FireSim Human Sniffer"))
	if err != nil {
		log.Fatalf("connect error: %v", err)
	}
	defer nc.Drain()

	// compact payload printer
	logPayload := func(data []byte) string {
		if !verbose {
			return ""
		}
		var v any
		if err := json.Unmarshal(data, &v); err != nil {
			return string(data)
		}
		buf, _ := json.Marshal(v)
		return "  " + string(buf)
	}

	// ---- FIRE EVENTS (PUB by MANAGER) ----
	_, _ = nc.Subscribe(topicFireStatus, func(msg *nats.Msg) {
		var m Message
		if json.Unmarshal(msg.Data, &m) != nil { return }
		typ, _ := s(m, "type")
		x, _ := f64(m, "x")
		y, _ := f64(m, "y")

		switch typ {
		case "fire erupted":
			log.Printf("[%s] PUB %s | MANAGER | 🔥 Fire started at (%d,%d)%s", tsNow(), msg.Subject, x, y, logPayload(msg.Data))
		case "fire extinguished":
			truck, _ := s(m, "truck")
			if truck != "" {
				log.Printf("[%s] PUB %s | MANAGER | 💧 %s extinguished fire at (%d,%d)%s", tsNow(), msg.Subject, truck, x, y, logPayload(msg.Data))
			} else {
				log.Printf("[%s] PUB %s | MANAGER | 💧 Fire extinguished at (%d,%d)%s", tsNow(), msg.Subject, x, y, logPayload(msg.Data))
			}
		default:
			log.Printf("[%s] PUB %s | MANAGER | %s%s", tsNow(), msg.Subject, typ, logPayload(msg.Data))
		}
	})

	// ---- TRUCK CLAIM (PUB by TRUCK) ----
	_, _ = nc.Subscribe(topicFireClaim, func(msg *nats.Msg) {
		var m Message
		if json.Unmarshal(msg.Data, &m) != nil { return }
		from, _ := s(m, "from")
		x, _ := f64(m, "x")
		y, _ := f64(m, "y")
		ts, _ := f64(m, "ts")
		if ts > 0 {
			log.Printf("[%s] SUB %s | TRUCK %s | 🎯 claims fire at (%d,%d) (Lamport ts=%d)%s",
				tsNow(), msg.Subject, from, x, y, ts, logPayload(msg.Data))
		} else {
			log.Printf("[%s] SUB %s | TRUCK %s | 🎯 claims fire at (%d,%d)%s",
				tsNow(), msg.Subject, from, x, y, logPayload(msg.Data))
		}
	})

	// ---- TRUCK STATUS (PUB by TRUCK) ----
	_, _ = nc.Subscribe(topicTruckStatus, func(msg *nats.Msg) {
		var m Message
		if json.Unmarshal(msg.Data, &m) != nil { return }
		from, _ := s(m, "from")
		x, _ := f64(m, "x")
		y, _ := f64(m, "y")
		ts, _ := f64(m, "timestamp")
		if ts > 0 {
			log.Printf("[%s] PUB %s | TRUCK %s | 🚛 at (%d,%d) (clock=%d)%s",
				tsNow(), msg.Subject, from, x, y, ts, logPayload(msg.Data))
		} else {
			log.Printf("[%s] PUB %s | TRUCK %s | 🚛 at (%d,%d)%s",
				tsNow(), msg.Subject, from, x, y, logPayload(msg.Data))
		}
	})

	// ---- WATER (Legacy central broker) ----
	_, _ = nc.Subscribe(topicWaterRequestLegacy, func(msg *nats.Msg) {
		var m Message
		if json.Unmarshal(msg.Data, &m) != nil { return }
		from, _ := s(m, "from")
		amt, _ := f64(m, "amount")
		log.Printf("[%s] SUB %s | TRUCK %s | 🚰 (legacy) requested %d water%s",
			tsNow(), msg.Subject, from, amt, logPayload(msg.Data))
	})
	_, _ = nc.Subscribe(topicWaterApprovalLegacy, func(msg *nats.Msg) {
		var m Message
		if json.Unmarshal(msg.Data, &m) != nil { return }
		truck, _ := s(m, "truck")
		amt, _ := f64(m, "amount")
		log.Printf("[%s] PUB %s | STATION | ✅ approved %d water to %s%s",
			tsNow(), msg.Subject, amt, truck, logPayload(msg.Data))
	})

	// ---- WATER (Ricart–Agrawala, all PUB by TRUCKs) ----
	_, _ = nc.Subscribe(topicWaterRequestRA, func(msg *nats.Msg) {
		var m Message
		if json.Unmarshal(msg.Data, &m) != nil { return }
		from, _ := s(m, "from")
		ts, _ := f64(m, "ts")
		log.Printf("[%s] SUB %s | TRUCK %s | 📤 RA REQUEST to enter water CS (ts=%d)%s",
			tsNow(), msg.Subject, from, ts, logPayload(msg.Data))
	})
	_, _ = nc.Subscribe(topicWaterReplyRA, func(msg *nats.Msg) {
		var m Message
		if json.Unmarshal(msg.Data, &m) != nil { return }
		from, _ := s(m, "from")
		to, _ := s(m, "to")
		log.Printf("[%s] SUB %s | TRUCK %s | 📥 RA REPLY → %s (grant)%s",
			tsNow(), msg.Subject, from, to, logPayload(msg.Data))
	})
	_, _ = nc.Subscribe(topicWaterReleaseRA, func(msg *nats.Msg) {
		var m Message
		if json.Unmarshal(msg.Data, &m) != nil { return }
		from, _ := s(m, "from")
		log.Printf("[%s] SUB %s | TRUCK %s | 📬 RA RELEASE (left water CS)%s",
			tsNow(), msg.Subject, from, logPayload(msg.Data))
	})

	// ---- DEBUG (all PUB by TRUCK via publishDebug) ----
	_, _ = nc.Subscribe(topicDebug, func(msg *nats.Msg) {
		var m Message
		if json.Unmarshal(msg.Data, &m) != nil { return }
		ev, _ := s(m, "ev")
		truck, _ := s(m, "truck")
		gi := func(k string) int { v, _ := f64(m, k); return v }
		gs := func(k string) string { v, _ := s(m, k); return v }

		switch ev {
		// RA lifecycle
		case "RA REQUEST":
			log.Printf("[%s] SUB %s | TRUCK %s | 📤 RA REQUEST (ts=%d)%s",
				tsNow(), msg.Subject, truck, gi("ts"), logPayload(msg.Data))
		case "RA ENTER":
			log.Printf("[%s] SUB %s | TRUCK %s | 📥 RA ENTER (ts=%d)%s",
				tsNow(), msg.Subject, truck, gi("ts"), logPayload(msg.Data))
		case "RA RELEASE":
			log.Printf("[%s] SUB %s | TRUCK %s | 📬 RA RELEASE%s",
				tsNow(), msg.Subject, truck, logPayload(msg.Data))

		// RA fairness decisions
		case "RA REPLY":
			log.Printf("[%s] PUB %s | TRUCK %s | 🤝 GRANT to %s (req_ts=%d, my_req_ts=%d, wantCS=%t, inCS=%t)%s",
				tsNow(), msg.Subject, truck, gs("to"), gi("req_ts"), gi("my_req_ts"), m["wantCS"], m["inCS"], logPayload(msg.Data))
		case "RA DEFER":
			log.Printf("[%s] PUB %s | TRUCK %s | ⏳ DEFER to %s (req_ts=%d, my_req_ts=%d, wantCS=%t, inCS=%t)%s",
				tsNow(), msg.Subject, truck, gs("to"), gi("req_ts"), gi("my_req_ts"), m["wantCS"], m["inCS"], logPayload(msg.Data))

		// Water allocation result
		case "WATER GRANTED":
			log.Printf("[%s] SUB %s | TRUCK %s | 💦 got %d water%s",
				tsNow(), msg.Subject, truck, gi("amount"), logPayload(msg.Data))

		// Movement results
		case "MOVE OK":
			log.Printf("[%s] PUB %s | TRUCK %s | 🏃 move %s  (%d,%d) → (%d,%d)  (Lamport=%d)%s",
				tsNow(), msg.Subject, truck, gs("dir"), gi("fromX"), gi("fromY"), gi("toX"), gi("toY"), gi("lts"), logPayload(msg.Data))
		case "MOVE DENIED":
			log.Printf("[%s] PUB %s | TRUCK %s | ⛔ move %s denied at (%d,%d) — %s  (Lamport=%d)%s",
				tsNow(), msg.Subject, truck, gs("dir"), gi("fromX"), gi("fromY"), gs("reason"), gi("lts"), logPayload(msg.Data))

		// Claim expiry
		case "CLAIM EXPIRED":
			log.Printf("[%s] SUB %s | TRUCK %s | 📍 claim at (%d,%d) expired (previous owner=%s)%s",
				tsNow(), msg.Subject, truck, gi("x"), gi("y"), gs("owner"), logPayload(msg.Data))

		default:
			log.Printf("[%s] SUB %s | TRUCK %s | 🔎 %s%s",
				tsNow(), msg.Subject, truck, ev, logPayload(msg.Data))
		}
	})

	_ = nc.Flush()
	if err := nc.LastError(); err != nil {
		log.Fatalf("flush error: %v", err)
	}

	fmt.Println("SNIFFER listening…")
	select {}
}
