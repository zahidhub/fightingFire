package main

import (
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"time"

	"io"
	"os"

	"sync"
	"sync/atomic"

	"github.com/nats-io/nats.go"
)

const (
	// Topics for NATS. dont change these unless you like pain
	topicTruckStatus  = "trucks.status"     // trucks publish their location/heartbeat (optional for RA)
	topicFireStatus   = "fires.Status"      // manager publishes fire erupted/extinguished
	topicFireClaim    = "trucks.fire.claim" // trucks publish fire they intend to fight (decentralized)
	topicWaterRequest = "water.request" // broadcast WATER_REQUEST {from, ts}
	topicWaterReply   = "water.reply"   // direct REPLY        {from, to}
	topicWaterRelease = "water.release" // broadcast RELEASE    {from}
	topicDebug = "debug.logs"  // dump misc debug stuff, not for production (lol)
)

// ---------------- Common ----------------

type Message map[string]interface{} // generic json-ish envelope, keeps code short

// quick helpers. bounds-checking and lil math utilz
func inBounds(size, x, y int) bool { return x >= 0 && x < size && y >= 0 && y < size }
func min(a, b int) int             { if a < b { return a }; return b }
func abs(a int) int                { if a < 0 { return -a }; return a }
func max(a, b int) int             { if a > b { return a }; return b }

// ---------------- Manager (world state only; NOT an arbiter) ----------------

// creates the “world”. holds the grid, water tank, mailboxes, etc.
// note: manager DOES NOT decide RA water perms anymore, it just keeps totals.
func createManager(size, waterCapacity, refillRate int) map[string]interface{} {
	grid := make([][]map[string]interface{}, size)
	for i := 0; i < size; i++ {
		grid[i] = make([]map[string]interface{}, size)
		for j := 0; j < size; j++ {
			grid[i][j] = map[string]interface{}{
				"fire":      false, // no fire initially
				"intensity": 0,		// fire power (gets worse if ignored)
				"truck":     "",	// which truck (id) is standing here (empty string = none)
			}
		}
	}
	return map[string]interface{}{
		"grid":   grid,
		"water":  waterCapacity,	// current water in global tank
		"max":    waterCapacity,	// max capacity
		"refill": refillRate,		// how much manager refills per tick (like rain? idk)
		"inbox":  make(chan Message, 100),	// manager’s mailbox
		"assign": make(map[string][2]int),	// legacy assignments, mostly unused now
	}
}

// main event loop for manager. ticks time, spreads fires, handles msgs
func runManager(manager map[string]interface{}, stopAfter int, tick time.Duration, done chan struct{}) {
	inbox := manager["inbox"].(chan Message)
	grid := manager["grid"].([][]map[string]interface{})
	size := len(grid)

	ticker := time.NewTicker(tick)
	defer ticker.Stop()
	timestep := 0

	for {
		timestep++

		// drain all pending messages quickly before the tick logic
		for {
			select {
			case msg := <-inbox:
				handleMessage(manager, msg) // process one
			default:
				goto DRAINED // ok thats all for now
			}
		}
	DRAINED:

		// spread fires every 2 steps
		if timestep%2 == 0 {
			spreadFires(manager)
		}

		// random new fire (50% chance)
		if rand.Float32() < 0.5 {
			addFire(manager, rand.Intn(size), rand.Intn(size))
		}

		// refill global water
		refillWater(manager)

		// display grid
		fmt.Printf("\n--- TIMESTEP %d ---\n", timestep)
		display(manager)

		// tick pacing; still accept/handle incoming requests immediately
		waitUntil := time.Now().Add(tick)
		for time.Now().Before(waitUntil) {
			select {
			case msg := <-inbox:
				handleMessage(manager, msg)
			default:
				time.Sleep(10 * time.Millisecond)
			}
		}

		// stop early if asked. helpful for tests.
		if stopAfter > 0 && timestep >= stopAfter {
			fmt.Println("Simulation ended after", stopAfter, "timesteps.")
			close(done)
			return
		}
	}
}

// sync handler. handles one message at a time (req/resp style)
func handleMessage(manager map[string]interface{}, msg Message) {
	grid := manager["grid"].([][]map[string]interface{})
	size := len(grid)

	switch msg["type"] {
	case "register":
		// truck asks to spawn at (x,y)
		x, y := int(msg["x"].(float64)), int(msg["y"].(float64))
		id := msg["from"].(string)
		if !inBounds(size, x, y) {
			if msg["reply"] != nil {
				msg["reply"].(chan Message) <- Message{"ok": false, "info": "out of bounds"}
			}
			return
		}
		if grid[x][y]["truck"].(string) != "" {
			if msg["reply"] != nil {
				msg["reply"].(chan Message) <- Message{"ok": false, "info": "cell occupied"}
			}
			return
		}
		grid[x][y]["truck"] = id
		if msg["reply"] != nil {
			msg["reply"].(chan Message) <- Message{"ok": true, "info": "registered"}
		}

	case "requestWater":
		// manager just deducts water. RA already picked who can drink.
		amount := int(msg["amount"].(float64))
		available := manager["water"].(int)
		take := min(amount, available)
		manager["water"] = available - take
		if reply, ok := msg["reply"].(chan Message); ok {
			reply <- Message{"ok": true, "got": take} // how much we actually gave
		}

	case "extinguish":
		// truck pours water on (x,y). either kills it or reduces intensity.
		x, y := int(msg["x"].(float64)), int(msg["y"].(float64))
		water := int(msg["water"].(float64))
		cell := grid[x][y]
		if cell["fire"].(bool) {
			intensity := cell["intensity"].(int) - water
			if intensity <= 0 {
				cell["fire"] = false
				cell["intensity"] = 0
				if nc, ok := manager["nc"].(*nats.Conn); ok {
					// tell the world the good news
					evt := Message{"type": "fire extinguished", "x": x, "y": y, "truck": msg["from"]}
					data, _ := json.Marshal(evt)
					_ = nc.Publish(topicFireStatus, data)
				}
				// cleanup any legacy reservation
				assign := manager["assign"].(map[string][2]int)
				truckID := msg["from"].(string)
				if pos, ok := assign[truckID]; ok && pos[0] == x && pos[1] == y {
					delete(assign, truckID)
				}
			} else {
				cell["intensity"] = intensity // still burning, just weaker now
			}
			msg["reply"].(chan Message) <- Message{"ok": true}
		} else {
			// dude, there's no fire there
			msg["reply"].(chan Message) <- Message{"ok": false, "info": "no fire here"}
		}

	case "requestMovement":
		// truck wants to move 1 step in a cardinal direction
		x, y := int(msg["x"].(float64)), int(msg["y"].(float64))
		direction := msg["direction"].(string)
		id := msg["from"].(string)
		dx, dy := 0, 0
		switch direction {
		case "n":
			dx = -1
		case "s":
			dx = 1
		case "e":
			dy = 1
		case "w":
			dy = -1
		default:
			msg["reply"].(chan Message) <- Message{"ok": false, "info": "invalid direction"}
			return
		}
		nx, ny := x+dx, y+dy
		if !inBounds(size, nx, ny) {
			msg["reply"].(chan Message) <- Message{"ok": false, "info": "out of bounds"}
			return
		}
		if grid[nx][ny]["truck"].(string) != "" {
			msg["reply"].(chan Message) <- Message{"ok": false, "info": "cell occupied"}
			return
		}
		grid[x][y]["truck"] = ""
		grid[nx][ny]["truck"] = id
		msg["reply"].(chan Message) <- Message{"ok": true, "newX": nx, "newY": ny}

	default:
		// no idea wut this is. tell caller politely
		if msg["reply"] != nil {
			msg["reply"].(chan Message) <- Message{"ok": false, "info": "unknown"}
		}
	}
}

// hook manager up to NATS. It listens on "manager.requests" for RPC-ish calls.
func startManager(manager map[string]interface{}) {
	nc := connectNATS()
	manager["nc"] = nc
	subject := "manager.requests"

	_, err := nc.Subscribe(subject, func(msg *nats.Msg) {
		var request Message
		if err := json.Unmarshal(msg.Data, &request); err != nil {
			fmt.Println("Invalid request:", err)
			return
		}
		// create a one-shot reply channel (pseudo-RPC)
		replyChan := make(chan Message, 1)
		request["reply"] = replyChan
		manager["inbox"].(chan Message) <- request

		// wait for handler, then respond (or time out so we dont hang forever)
		select {
		case reply := <-replyChan:
			data, _ := json.Marshal(reply)
			_ = msg.Respond(data)
		case <-time.After(2 * time.Second):
			_ = msg.Respond([]byte(`{"ok":false,"info":"timeout"}`))
		}
	})
	if err != nil {
		log.Fatalf("Failed to subscribe manager to NATS: %v", err)
	}
	fmt.Println("Manager listening on NATS subject:", subject)
	select {} // block forever (manager is immortal)
}

// ---------------- Fires ----------------

// create a new fire if there isnt one already
func addFire(manager map[string]interface{}, x, y int) {
	grid := manager["grid"].([][]map[string]interface{})
	if !grid[x][y]["fire"].(bool) {
		grid[x][y]["fire"] = true
		grid[x][y]["intensity"] = rand.Intn(3) + 1 // lil random spark
		if nc, ok := manager["nc"].(*nats.Conn); ok {
			evt := Message{"type": "fire erupted", "x": x, "y": y}
			data, _ := json.Marshal(evt)
			_ = nc.Publish(topicFireStatus, data) // let trucks know
		}
	}
}

// every tick or two, make burning cells angrier (caps for emphasis)
func spreadFires(manager map[string]interface{}) {
	grid := manager["grid"].([][]map[string]interface{})
	for i := range grid {
		for j := range grid[i] {
			cell := grid[i][j]
			if cell["fire"].(bool) {
				cell["intensity"] = min(10, cell["intensity"].(int)+1) // cap at 10 otherwise chaos
			}
		}
	}
}

// add water to the global tank, but dont overflow
func refillWater(manager map[string]interface{}) {
	w := manager["water"].(int) + manager["refill"].(int)
	if w > manager["max"].(int) {
		w = manager["max"].(int)
	}
	manager["water"] = w
}

// draw a lil map with emojis
func display(manager map[string]interface{}) {
	grid := manager["grid"].([][]map[string]interface{})
	size := len(grid)
	fmt.Print("   ")
	for j := 0; j < size; j++ { fmt.Printf("%3d", j) }
	fmt.Println()
	for i := 0; i < size; i++ {
		fmt.Printf("%2d ", i)
		for j := 0; j < size; j++ {
			cell := grid[i][j]
			switch {
			case cell["truck"].(string) != "" && cell["fire"].(bool):
				fmt.Print("💧")  // truck on fire tile (sprinkling vibes)
			case cell["truck"].(string) != "":
				fmt.Print("🚛") // just a truck
			case cell["fire"].(bool):
				intensity := cell["intensity"].(int)
				switch {
				case intensity >= 8: fmt.Print("🔥") // this one very hot
				case intensity >= 5: fmt.Print("🟥")
				case intensity >= 3: fmt.Print("🟧")
				default: fmt.Print("🟨")
				}
			default:
				fmt.Print("🌲") // peaceful forest.
			}
			fmt.Print(" ")
		}
		fmt.Println()
	}
	fmt.Println("Water:", manager["water"], "/", manager["max"])
}

// ---------------- Trucks + RA mutual exclusion ----------------

// connect to NATS or die trying
func connectNATS() *nats.Conn {
	nc, err := nats.Connect(nats.DefaultURL)
	if err != nil { log.Fatalf("Failed to connect to NATS: %v", err) }
	return nc
}

// tiny helper to spew debug events into topicDebug. super handy during grading.
func publishDebug(truck map[string]interface{}, ev string, kv map[string]interface{}) {
    nc := truck["nc"].(*nats.Conn)
    id := truck["id"].(string)
    m := Message{"ev": ev, "truck": id, "ts": time.Now().UnixNano() / 1e6} // millis-ish
    for k, v := range kv { m[k] = v } // merge extras
    data, _ := json.Marshal(m)
    _ = nc.Publish(topicDebug, data)
}

// convenience for request/response style calls via NATS
func natsRequest(nc *nats.Conn, subject string, msg Message, timeout time.Duration) (Message, error) {
	data, _ := json.Marshal(msg)
	reply, err := nc.Request(subject, data, timeout)
	if err != nil { return nil, err }
	var resp Message
	if err := json.Unmarshal(reply.Data, &resp); err != nil { return nil, err }
	return resp, nil
}

// make a truck actor with RA state and inbox etc
func createTruck(id string, x, y int, managerAddr string, peers []string, clock int) map[string]interface{} {
	// RA state
	return map[string]interface{}{
		"id":          id,
		"x":           x,
		"y":           y,
		"managerAddr": managerAddr,
		"peers":       peers, // includes self (makes some loops easier)
		"nc":          connectNATS(),
		"inbox":       make(chan Message, 100),

		// Lamport & RA — the fun stuff
		"clock":    clock,	// Lamport clock
		"wantCS":   false,	// do i WANT the water critical section?
		"inCS":     false,	// am i IN the CS right now?
		"reqTS":    -1,		// my request timestamp (Lamport)
		"replies":  make(map[string]bool),// who already replied OK
		"deferred": make(map[string]bool), // who i owe a reply to later

		"water": &atomic.Int64{}, // how much water the truck is carrying currently
		"fires":   &sync.Map{},	// set[[2]int] -> true (cells on fire)
		"claimed": &sync.Map{},	// cell -> {owner, ts} we think owns that fire
		"target":  &atomic.Value{}, // currently selected target fire
	}
}

// register with the manager, mostly to place the truck on the grid initially
func registerTruck(truck map[string]interface{}) {
	truck["target"].(*atomic.Value).Store([2]int{-1, -1})
	msg := Message{"type": "register", "from": truck["id"], "x": truck["x"], "y": truck["y"]}
	reply, err := sendToManager(truck, msg)
	if err != nil {
		fmt.Printf("[%s] Registration failed: %v\n", truck["id"], err)
		return
	}
	fmt.Printf("[%s] Registered: %v\n", truck["id"], reply)
}

// wrap request to manager.requests for convenience
func sendToManager(truck map[string]interface{}, msg Message) (Message, error) {
	nc := truck["nc"].(*nats.Conn)
	return natsRequest(nc, "manager.requests", msg, 2*time.Second)
}

// one-step greedy pathing toward (fx,fy). not smart but okayish.
func decideStep(x, y, fx, fy int) string {
	if x == fx && y == fy { return "" } // we’re there already
	switch {
	case x < fx: return "s"
	case x > fx: return "n"
	case y < fy: return "e"
	default:     return "w"
	}
}

// ---- RA helpers on the truck ----

// manual Lamport tick. call this whenever we “do something”
func lamportTick(truck map[string]interface{}) int {
	c := truck["clock"].(int) + 1
	truck["clock"] = c
	return c
}

// on receive, sync lamport first then tick (classic)
func lamportOnRecv(truck map[string]interface{}, incomingTS int) {
	cur := truck["clock"].(int)
	if incomingTS > cur { truck["clock"] = incomingTS }
	lamportTick(truck)
}

// compare (ts,id) pairs. lower wins. ties broken by id lexicographic
func lessTS(aTS int, aID string, bTS int, bID string) bool {
	if aTS != bTS { return aTS < bTS }
	return aID < bID
}

// enter critical section (water pump) using Ricart–Agrawala
func raEnterWater(truck map[string]interface{}) {
	id := truck["id"].(string)
	nc := truck["nc"].(*nats.Conn)
	peers := truck["peers"].([]string)

	// init request
	ts := lamportTick(truck)
	truck["wantCS"] = true
	truck["reqTS"] = ts
	for _, p := range peers {
		truck["replies"].(map[string]bool)[p] = (p == id) // count self as replied so math is easy
	}

	// broadcast request
	req := Message{"type": "water-request", "from": id, "ts": ts}
	data, _ := json.Marshal(req)
	_ = nc.Publish(topicWaterRequest, data)
	publishDebug(truck, "RA REQUEST", map[string]interface{}{"ts": ts})

	// wait until replies from all peers. busy-ish but bounded
	for {
		all := true
		for _, p := range peers {
			if !truck["replies"].(map[string]bool)[p] {
				all = false
				break
			}
		}
		if all { break }
		// progress internal inbox while we wait
		handleTruckMessages(truck)
		time.Sleep(10 * time.Millisecond)
	}
	truck["inCS"] = true
	publishDebug(truck, "RA ENTER", map[string]interface{}{"ts": ts})
}

// leave CS: broadcast release and send deferred replies
func raExitWater(truck map[string]interface{}) {
	id := truck["id"].(string)
	nc := truck["nc"].(*nats.Conn)

	truck["inCS"] = false
	truck["wantCS"] = false
	truck["reqTS"] = -1

	lamportTick(truck)
	rel := Message{"type": "water-release", "from": id}
	data, _ := json.Marshal(rel)
	_ = nc.Publish(topicWaterRelease, data)
	publishDebug(truck, "RA RELEASE\n", nil)

	// send any deferred replies now
	for peer, def := range truck["deferred"].(map[string]bool) {
		if def {
			reply := Message{"type": "water-reply", "from": id, "to": peer}
			pd, _ := json.Marshal(reply)
			_ = nc.Publish(topicWaterReply, pd)
			truck["deferred"].(map[string]bool)[peer] = false
			fmt.Printf("[%s] RA SEND deferred REPLY -> %s\n", id, peer)
		}
	}

	// reset replies for next round
	for k := range truck["replies"].(map[string]bool) {
		truck["replies"].(map[string]bool)[k] = false
	}
}

// subscribe to topics a truck cares about (fires, claims, RA, etc)
func startTruckPubSub(truck map[string]interface{}) {
	nc := truck["nc"].(*nats.Conn)
	id := truck["id"].(string)

	fires := truck["fires"].(*sync.Map)
	claimed := truck["claimed"].(*sync.Map)
	tgt := truck["target"].(*atomic.Value)

	// status
	_, err := nc.Subscribe(topicTruckStatus, func(msg *nats.Msg) {
		var m Message
		if json.Unmarshal(msg.Data, &m) != nil { return }
		from, _ := m["from"].(string)
		if from == id { return }
		// could be used for failure detection if needed
	})
	if err != nil { log.Fatalf("[%s] subscribe status: %v", id, err) }

	// fire events from manager (erupts / extinguished)
	_, _ = nc.Subscribe(topicFireStatus, func(msg *nats.Msg) {
		var m Message
		if json.Unmarshal(msg.Data, &m) != nil { return }
		t, _ := m["type"].(string)
		x := int(m["x"].(float64))
		y := int(m["y"].(float64))
		key := [2]int{x, y}
		switch t {
		case "fire erupted":
			fires.Store(key, true) // memorize fire
			log.Printf("[%s] fire erupted at (%d,%d)", id, x, y)
		case "fire extinguished":
			fires.Delete(key)
			claimed.Delete(key)
			if cur, _ := tgt.Load().([2]int); cur == key {
				tgt.Store([2]int{-1, -1}) // drop target if it’s gone
			}
			log.Printf("[%s] fire extinguished at (%d,%d)", id, x, y)
		}
	})

	// fire claim (avoid duplicate targets)
	_, _ = nc.Subscribe(topicFireClaim, func(msg *nats.Msg) {
	    var m Message
	    if json.Unmarshal(msg.Data, &m) != nil { return }

	    from, _ := m["from"].(string)
	    x := int(m["x"].(float64))
	    y := int(m["y"].(float64))
	    ts := 0
	    if tsv, ok := m["ts"].(float64); ok { ts = int(tsv) }

	    key := [2]int{x, y}
	    // default old = empty
	    old := struct{ owner string; ts int }{"", int(^uint(0) >> 1)} // ts=+Inf by default
	    if oraw, ok := claimed.Load(key); ok && oraw != nil {
	        old = oraw.(struct{ owner string; ts int })
	    }

	    // Decide winner by (ts,id), lower wins. If no ts in old, treat as losing.
	    wins := old.owner == "" || lessTS(ts, from, old.ts, old.owner)

	    if wins {
	        claimed.Store(key, struct{ owner string; ts int }{from, ts})

	        // If I was targeting this cell and lost, drop it.
	        cur, _ := tgt.Load().([2]int)
	        if cur == key && from != id {
	            tgt.Store([2]int{-1, -1})
	        }
	    } else {
	        // nothing to do, weaker/late claim ignored
	    }
	})


	// ----- RA: water.request -----
	// someone requested entry to water CS
	_, _ = nc.Subscribe(topicWaterRequest, func(msg *nats.Msg) {
		var m Message
		if json.Unmarshal(msg.Data, &m) != nil { return }

		from, _ := m["from"].(string)
		if from == id { return } // ignore our own echo

		ts := int(m["ts"].(float64))
		lamportOnRecv(truck, ts)

		myWant := truck["wantCS"].(bool)
		myInCS := truck["inCS"].(bool)
		myTS := truck["reqTS"].(int)

		// RA rule: reply if (i dont want) OR (they are earlier than me and im not in CS)
		shouldReply := !myWant && !myInCS
		if myWant || myInCS {
			if lessTS(ts, from, myTS, id) && !myInCS {
				shouldReply = true
			} else {
				shouldReply = false
			}
		}

		if shouldReply {
		    rep := Message{"type": "water-reply", "from": id, "to": from}
		    data, _ := json.Marshal(rep)
		    _ = nc.Publish(topicWaterReply, data)
		
		    // fairness log, explicit ACCEPT
		    publishDebug(truck, "RA REPLY", map[string]interface{}{
		        "to":       from,
		        "req_ts":   ts,
		        "my_req_ts": myTS,
		        "wantCS":   myWant,
		        "inCS":     myInCS,
		    })
		} else {
		    // defer
		    truck["deferred"].(map[string]bool)[from] = true
		
		    // fairness log, explicit DENIAL/DEFER
		    publishDebug(truck, "RA DEFER", map[string]interface{}{
		        "to":       from,
		        "req_ts":   ts,
		        "my_req_ts": myTS,
		        "wantCS":   myWant,
		        "inCS":     myInCS,
		    })
		}
	})

	// ----- RA: water.reply -----
	// a direct reply for ME. mark it so raEnterWater can proceed
	_, _ = nc.Subscribe(topicWaterReply, func(msg *nats.Msg) {
		var m Message
		if json.Unmarshal(msg.Data, &m) != nil { return }
		to, _ := m["to"].(string)
		if to != id { return }
		from, _ := m["from"].(string)

		// any message bumps Lamport
		lamportTick(truck)

		// mark reply received
		truck["replies"].(map[string]bool)[from] = true

		// push to inbox to help unblock raEnterWater loop
		inbox := truck["inbox"].(chan Message)
		select {
		case inbox <- m:
		default:
		}
	})

	// ----- RA: water.release -----
	_, _ = nc.Subscribe(topicWaterRelease, func(msg *nats.Msg) {
		var m Message
		if json.Unmarshal(msg.Data, &m) != nil { return }
		lamportTick(truck)
		// nothing else required; release is for transparency/logging
	})
}

// drains the local inbox and keeps Lamport in sync
func handleTruckMessages(truck map[string]interface{}) {
	inbox := truck["inbox"].(chan Message)
	clock := truck["clock"].(int)

	for {
		select {
		case msg := <-inbox:
			if tsf, ok := msg["ts"].(float64); ok {
				incoming := int(tsf)
				clock = max(clock, incoming) + 1
				truck["clock"] = clock
			}
			// nothing else to do here for now; water replies are handled by setting flags
		default:
			truck["clock"] = clock
			return
		}
	}
}

// the truck’s main loop. pick a target, walk toward it, RA for water, etc.
func truckLoop(truck map[string]interface{}) {
	ticker := time.NewTicker(2 * time.Second) // nice and slow so you can watch it
	defer ticker.Stop()

	id := truck["id"].(string)

	for range ticker.C {
		handleTruckMessages(truck)

		tx := truck["x"].(int)
		ty := truck["y"].(int)

		fires := truck["fires"].(*sync.Map)
		claimed := truck["claimed"].(*sync.Map)
		tgt := truck["target"].(*atomic.Value)

		cur, _ := tgt.Load().([2]int)
		var fx, fy int

		if cur[0] != -1 {
			// we already have a target, sanity check ownership and existance
		    _, burning := fires.Load(cur)
		
		    ownerID := ""
		    ownerTS := 0
		    if oraw, taken := claimed.Load(cur); taken && oraw != nil {
		        switch v := oraw.(type) {
		        case struct{ owner string; ts int }:
		            ownerID = v.owner
		            ownerTS = v.ts
		        case string: // backward-compat if anything old was stored
		            ownerID = v
		            ownerTS = 0
		            // Optionally normalize it:
		            claimed.Store(cur, struct{ owner string; ts int }{ownerID, ownerTS})
		        default:
		            // ignore unknown type
		        }
		    }
		
		    if !burning {
		        tgt.Store([2]int{-1, -1})
		        fmt.Printf("[%s] Target (%d,%d) gone. Releasing.\n", id, cur[0], cur[1])
		        continue
		    }
		    if ownerID != "" && ownerID != id {
				// someone else won that claim while we were walking, back off
		        tgt.Store([2]int{-1, -1})
		        fmt.Printf("[%s] Target (%d,%d) now owned by %s. Backing off.\n", id, cur[0], cur[1], ownerID)
		        continue
		    }
		    fx, fy = cur[0], cur[1]
		} else {
			// pick nearest unclaimed fire
			best := [2]int{-1, -1}
			bestD := 1 << 30
			fires.Range(func(k, v any) bool {
				key := k.([2]int)
				if oraw, ok := claimed.Load(key); ok && oraw != nil {
    				rec := oraw.(struct{ owner string; ts int })
    				if rec.owner != "" && rec.owner != id {
        				return true // skip, owned by someone else
    				}
				}
				d := abs(key[0]-tx) + abs(key[1]-ty)
				if d < bestD { bestD, best = d, key }
				return true
			})
			if best[0] == -1 {
				fmt.Printf("[%s] No known unclaimed fires.\n", id)
				continue
			}
			// publish our claim with Lamport ts so ties resolve deterministic
			ts := lamportTick(truck)
			claim := Message{"type": "fire-claim", "from": id, "x": best[0], "y": best[1], "ts": ts}
			data, _ := json.Marshal(claim)
			_ = truck["nc"].(*nats.Conn).Publish(topicFireClaim, data)

			claimed.Store(best, struct{ owner string; ts int }{id, ts})
			tgt.Store(best)
			fx, fy = best[0], best[1]
		}

		// Move or act
		dir := decideStep(tx, ty, fx, fy)
		if dir == "" {
			// at fire
			if truck["water"].(*atomic.Int64).Load() == 0 {
				// ---- RA ENTRY ----
				// need water. run RA entry protocol
				raEnterWater(truck)

				// once inside CS, request water from manager (accounting only)
				waterMsg := Message{"type": "requestWater", "from": id, "amount": 20}
				resp, err := sendToManager(truck, waterMsg)
				got := 0
				if err == nil && resp["ok"].(bool) {
					switch v := resp["got"].(type) {
					case float64: got = int(v)
					case int:     got = v
					}
				}
				truck["water"].(*atomic.Int64).Store(int64(got))
				publishDebug(truck, "WATER GRANTED", map[string]interface{}{"amount": got})

				// ---- RA EXIT ----
				// leave CS so others can drink too
				raExitWater(truck)
				continue
			}

			// check fire still burning
			if _, stillBurning := fires.Load([2]int{tx, ty}); !stillBurning {
				continue
			}

			// do the actual extinguish request
			lamportTick(truck)
			water := truck["water"].(*atomic.Int64).Load()
			ext := Message{"type": "extinguish", "from": id, "x": tx, "y": ty, "water": water}
			resp, err := sendToManager(truck, ext)
			if err == nil && resp["ok"].(bool) {
				fmt.Printf("[%s] Extinguished at (%d,%d) with %d\n", id, tx, ty, water)
				fires.Delete([2]int{tx, ty})
				claimed.Delete([2]int{tx, ty})
				tgt.Store([2]int{-1, -1})
			} else {
				fmt.Printf("[%s] Failed to extinguish at (%d,%d)\n", id, tx, ty)
			}
			truck["water"].(*atomic.Int64).Store(0)
		} else {
			// move
			lamportTick(truck)
			moveMsg := Message{"type": "requestMovement", "from": id, "x": tx, "y": ty, "direction": dir}
			// publish heartbeat
			hb := Message{"type": "status", "from": id, "x": truck["x"], "y": truck["y"], "timestamp": truck["clock"]}
			hbd, _ := json.Marshal(hb)
			_ = truck["nc"].(*nats.Conn).Publish(topicTruckStatus, hbd)

			mr, err := sendToManager(truck, moveMsg)
			lts := truck["clock"] // Lamport time after the earlier lamportTick
					
			if err == nil && mr["ok"].(bool) {
			    nx := int(mr["newX"].(float64))
			    ny := int(mr["newY"].(float64))
			
			    // fairness log, movement accepted
			    publishDebug(truck, "MOVE OK", map[string]interface{}{
			        "dir":  dir,
			        "lts":  lts,
			        "fromX": tx, "fromY": ty,
			        "toX":   nx, "toY":   ny,
			    })
			
			    truck["x"] = nx
			    truck["y"] = ny
			} else {
			    info := "move blocked"
			    if err != nil {
			        info = err.Error()
			    } else if mr != nil && mr["info"] != nil {
			        info = mr["info"].(string)
			    }
			
			    //fairness log, movement denied
			    publishDebug(truck, "MOVE DENIED", map[string]interface{}{
			        "dir":    dir,
			        "lts":    lts,
			        "fromX":  tx, "fromY": ty,
			        "reason": info,
			    })
			
			    fmt.Printf("[%s] %s; staying at (%d,%d)\n", id, info, tx, ty)
			}
		}
	}
}

// ---------------- Main ----------------

func main() {
	rand.Seed(time.Now().UnixNano())

	// turn off stdlib logs if you want a clean sniffer view
	if os.Getenv("QUIET_LOGS") == "1" {
		log.SetOutput(io.Discard)
	}

	manager := createManager(20, 500, 20)
	go startManager(manager)

	done := make(chan struct{})
	go runManager(manager, 50, 2*time.Second, done) // stop after 50 ticks

	// Known group of trucks (for RA)
	all := []string{"T1", "T2", "T3", "T4"}

	// start trucks at random cells. this can cause collisions at spawn sometimes.
	truck1 := createTruck("T1", rand.Intn(20), rand.Intn(20), "", all, 0)
	truck2 := createTruck("T2", rand.Intn(20), rand.Intn(20), "", all, 0)
	truck3 := createTruck("T3", rand.Intn(20), rand.Intn(20), "", all, 0)
	truck4 := createTruck("T4", rand.Intn(20), rand.Intn(20), "", all, 0)

	// tell manager we exist
	registerTruck(truck1);
	registerTruck(truck2);
	registerTruck(truck3);
	registerTruck(truck4);

	// hook them to topics
	startTruckPubSub(truck1);
	startTruckPubSub(truck2);
	startTruckPubSub(truck3);
	startTruckPubSub(truck4);

	time.Sleep(2 * time.Second) // give subs a sec to attach

	go truckLoop(truck1)
	go truckLoop(truck2)
	go truckLoop(truck3)
	go truckLoop(truck4)

	<-done // wait for manager to say we’re done
}
