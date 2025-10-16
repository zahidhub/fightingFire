package main

import (
	"encoding/json"
	"fmt"
	"log"
	"os"

	"github.com/nats-io/nats.go"
)

type Message map[string]interface{}

const (
	topicTruckStatus = "trucks.status"     // all trucks publishes thier location
	topicFireStatus  = "fires.Status"      // station publishes fire info
	topicFireClaim   = "trucks.fire.claim" // trucks pub and sub the fire they are fighting
)

func main() {
	// allow override: NATS_URL=nats://localhost:4222 go run sniffer.go
	url := os.Getenv("NATS_URL")
	if url == "" {
		url = nats.DefaultURL
	}

	nc, err := nats.Connect(url)
	if err != nil {
		log.Fatalf("sniffer: connect error: %v", err)
	}
	defer nc.Drain()

	// Show fire claims (what you asked for)
	_, _ = nc.Subscribe(topicFireClaim, func(msg *nats.Msg) {
		var m Message
		if json.Unmarshal(msg.Data, &m) != nil {
			return
		}
		from, _ := m["from"].(string)
		x := int(m["x"].(float64))
		y := int(m["y"].(float64))
		clock := int(m["timestamp"].(float64))

		// We can’t know the publisher’s own “PUB” log from here, but we can show what the bus sees:
		log.Printf(" PUB %s claim by %s at (%d,%d) time: %d", topicFireClaim, from, x, y, clock)
	})

	// Optional: see fires created/cleared
	_, _ = nc.Subscribe(topicFireStatus, func(msg *nats.Msg) {
		var m Message
		if json.Unmarshal(msg.Data, &m) != nil {
			return
		}
		t, _ := m["type"].(string)
		x := int(m["x"].(float64))
		y := int(m["y"].(float64))
		log.Printf(" PUB %s %s at (%d,%d)", topicFireStatus, t, x, y)
	})

	// Optional: see truck status beacons
	_, _ = nc.Subscribe(topicTruckStatus, func(msg *nats.Msg) {
		var m Message
		if json.Unmarshal(msg.Data, &m) != nil {
			return
		}
		from, _ := m["from"].(string)
		x := int(m["x"].(float64))
		y := int(m["y"].(float64))
		log.Printf(" SUB %s %s at (%d,%d)", topicTruckStatus, from, x, y)
	})

	fmt.Println(" listening…")
	select {}
}
