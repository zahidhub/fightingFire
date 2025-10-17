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

	"container/heap"
)

const (
	topicTruckStatus   = "trucks.status"        // all trucks publishes thier location
	topicFireStatus    = "fires.Status"         // station publishes fire info
	topicFireClaim     = "trucks.fire.claim"    // trucks pub and sub the fire they are fighting
	topicWaterRequest  = "trucks.water.request" //trucks pub water request, station subs
	topicWaterApproval = "trucks.water.approval"
)

// New type "Message" for truck-manager communication
type Message map[string]interface{}

// New type Priority Queue for water requests
type pqItem struct {
	msg       Message
	timestamp int
	index     int
}
type MessagePQ []*pqItem

func (pq MessagePQ) Len() int { return len(pq) }
func (pq MessagePQ) Less(i, j int) bool {
	return pq[i].timestamp < pq[j].timestamp
}
func (pq MessagePQ) Swap(i, j int) {
	pq[i], pq[j] = pq[j], pq[i]
	pq[i].index = i
	pq[j].index = j
}
func (pq *MessagePQ) Push(x any) {
	item := x.(*pqItem)
	*pq = append(*pq, item)
}
func (pq *MessagePQ) Pop() any {
	old := *pq
	n := len(old)
	item := old[n-1]
	*pq = old[0 : n-1]
	return item
}

// ----------------------- Central manager -----------------------
// Create manager
func createManager(size int, waterCapacity int, refillRate int) map[string]interface{} {
	grid := make([][]map[string]interface{}, size)
	for i := 0; i < size; i++ {
		grid[i] = make([]map[string]interface{}, size)
		for j := 0; j < size; j++ {
			grid[i][j] = map[string]interface{}{
				"fire":      false, // checks for fire
				"intensity": 0,     // checks how strong the fire is
				"truck":     "",    // truck id if occupied
			}
		}
	}
	return map[string]interface{}{
		"grid":   grid,
		"water":  waterCapacity,           // global water
		"max":    waterCapacity,           // capacity for water
		"refill": refillRate,              // refill rate for trucks
		"inbox":  make(chan Message, 100), // This is where the messages from the trucks are sent to. It can hold up to 100 messages
		"assign": make(map[string][2]int), // truckID[row, col] fire reserved for one specific truck
		"pqueue": &MessagePQ{},
	}
}

// Run the central manager, which is responsible for what's happening on the grid
func runManager(manager map[string]interface{}, stopAfter int, tick time.Duration, done chan struct{}) {
	inbox := manager["inbox"].(chan Message)
	grid := manager["grid"].([][]map[string]interface{})
	size := len(grid)

	pq := manager["pqueue"].(*MessagePQ)
	heap.Init(pq)

	timestep := 0
	ticker := time.NewTicker(tick)
	defer ticker.Stop()

	for {
		timestep++
		waterRequestsHandled := 0
		// Handle messages from trucks
		waterRequestsHandled = drainMessages(manager)

		// Spread fires every 2 timesteps
		if timestep%2 == 0 {
			spreadFires(manager)
		}

		// Random new fire
		if rand.Float32() < 0.5 {
			addFire(manager, rand.Intn(size), rand.Intn(size))
		}

		// Refill global water supply so that it doesn't just run out
		refillWater(manager)

		// Display grid
		fmt.Printf("\n--- TIMESTEP %d ---\n", timestep)
		display(manager)

		// Wait until next tick
		waitUntil := time.Now().Add(tick)
		for time.Now().Before(waitUntil) {
			select {
			case msg := <-inbox:
				if msg["type"] == "requestWater" {
					ts := 0
					if t, ok := msg["timestamp"].(float64); ok {
						ts = int(t)
					}
					pq := manager["pqueue"].(*MessagePQ)
					heap.Push(pq, &pqItem{msg: msg, timestamp: ts})

					// Try to process immediately if capacity left
					if waterRequestsHandled < 2 && pq.Len() > 0 {
						item := heap.Pop(pq).(*pqItem)
						handleMessage(manager, item.msg)
						waterRequestsHandled++
					}
				} else {
					handleMessage(manager, msg)
				}
			default:
				time.Sleep(10 * time.Millisecond)
			}
		}

		if stopAfter > 0 && timestep >= stopAfter {
			fmt.Println("Simulation ended after", stopAfter, "timesteps.")
			close(done) // Signal to main that manager is finished (all timesteps completed)
			return
		}
	}
}

// Drain messages from the manager's inbox; it is called at the start of each timestep (tick),
// meaning that the manager processes all pending truck requests at the start of each timestep (tick)
func drainMessages(manager map[string]interface{}) int {
	inbox := manager["inbox"].(chan Message)
	pq := manager["pqueue"].(*MessagePQ)
	handled := 0

	for {
		select {
		case msg := <-inbox:
			if msg["type"] == "requestWater" {
				ts := 0
				if t, ok := msg["timestamp"].(float64); ok {
					ts = int(t)
				}
				heap.Push(pq, &pqItem{msg: msg, timestamp: ts})
			} else {
				handleMessage(manager, msg)
			}
		default:
			goto PROCESS_PQ
		}
	}
PROCESS_PQ:
	// Handle up to 2 per tick
	for i := 0; i < 2 && pq.Len() > 0; i++ {
		item := heap.Pop(pq).(*pqItem)
		handleMessage(manager, item.msg)
		handled++
	}
	return handled
}

// Handle messages (placeholder)
func handleMessage(manager map[string]interface{}, msg Message) {
	grid := manager["grid"].([][]map[string]interface{})
	size := len(grid)
	switch msg["type"] {
	case "register":
		// Truck requests to register at position (x, y) on the grid
		x, y := int(msg["x"].(float64)), int(msg["y"].(float64))
		id := msg["from"].(string)

		// Validate grid bounds and cell occupancy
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

		// Place truck on grid
		grid[x][y]["truck"] = id

		if msg["reply"] != nil {
			msg["reply"].(chan Message) <- Message{"ok": true, "info": "registered"}
		}
		return

	// Give water as much as possible up form the shared pool
	case "requestWater":
		amount := int(msg["amount"].(float64))
		available := manager["water"].(int)
		take := min(amount, available)
		manager["water"] = available - take
		fmt.Printf("[MANAGER] requestWater from %v amount=%d available=%d granted=%d\n",
			msg["from"], amount, available, take) //debug
		if reply, ok := msg["reply"].(chan Message); ok {
			reply <- Message{"ok": true, "got": take}
		}

	// Extinguish fire with given water amount
	case "extinguish":
		x, y := int(msg["x"].(float64)), int(msg["y"].(float64))
		water := int(msg["water"].(float64))
		cell := grid[x][y]
		if cell["fire"].(bool) {
			intensity := cell["intensity"].(int) - water
			if intensity <= 0 {
				// fire is extinguished
				cell["fire"] = false
				cell["intensity"] = 0

				// Publish it in the topic, so other trucks know it
				if nc, ok := manager["nc"].(*nats.Conn); ok {
					evt := Message{"type": "fire extinguished", "x": x, "y": y, "truck": msg["from"]}
					data, _ := json.Marshal(evt)
					_ = nc.Publish(topicFireStatus, data)
				}

				// release reservation for this truck if it matched
				assign := manager["assign"].(map[string][2]int)
				truckID := msg["from"].(string)
				if pos, ok := assign[truckID]; ok && pos[0] == x && pos[1] == y {
					delete(assign, truckID)
				}

			} else {
				cell["intensity"] = intensity
			}
			msg["reply"].(chan Message) <- Message{"ok": true}
		} else {
			msg["reply"].(chan Message) <- Message{"ok": false, "info": "no fire here"}
		}

	// Truck Movement
	case "requestMovement":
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

		newX := x + dx
		newY := y + dy

		if !inBounds(size, newX, newY) {
			msg["reply"].(chan Message) <- Message{"ok": false, "info": "out of bounds"}
			return
		}

		if grid[newX][newY]["truck"].(string) != "" {
			msg["reply"].(chan Message) <- Message{"ok": false, "info": "cell occupied"}
			return
		}

		//Update grid
		grid[x][y]["truck"] = ""
		grid[newX][newY]["truck"] = id

		msg["reply"].(chan Message) <- Message{"ok": true, "newX": newX, "newY": newY}

	default:
		msg["reply"].(chan Message) <- Message{"ok": false}
	}
}

// This method exposes the manager over NATS.
// It forwards incoming NATS messages to the inmemory manager inbox and respons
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

		// A temporary reply channel so handleMessage can respond
		replyChan := make(chan Message, 1)
		request["reply"] = replyChan

		// Push into managers inbox to be handled by the loop
		manager["inbox"].(chan Message) <- request

		// Wait briefly for the reply; A timeout if busy
		select {
		case reply := <-replyChan:
			data, _ := json.Marshal(reply)
			msg.Respond(data)
		case <-time.After(2 * time.Second):
			msg.Respond([]byte(`{"ok":false,"info":"timeout"}`))
		}
	})

	if err != nil {
		log.Fatalf("Failed to subscribe manager to NATS: %v", err)
	}
	fmt.Println("Manager listening on NATS subject:", subject)
	select {}

}

// This method wires up each trucks local caches and the pub-sub listeners.
func startTruckPubSub(truck map[string]interface{}) {
	nc := truck["nc"].(*nats.Conn)
	id := truck["id"].(string)

	fires := &sync.Map{}         // known burning cells
	claimed := &sync.Map{}       // which trucks own a cell
	var target atomic.Value      // current fire target
	target.Store([2]int{-1, -1}) // no target

	truck["target"] = &target
	truck["fires"] = fires
	truck["claimed"] = claimed

	// Subscribe to to peers status
	_, err := nc.Subscribe(topicTruckStatus, func(msg *nats.Msg) {
		var m Message

		if err := json.Unmarshal(msg.Data, &m); err != nil {
			log.Println("bad status:", err)
			return
		}
		from, _ := m["from"].(string)
		if from == id {
			return // ignore own
		}

	})
	if err != nil {
		log.Fatalf("[%s] subscribe status: %v", id, err)
	}

	// listen to fires created/cleared by the station
	_, _ = nc.Subscribe(topicFireStatus, func(msg *nats.Msg) {
		var m Message
		if json.Unmarshal(msg.Data, &m) != nil {
			return
		}
		t, _ := m["type"].(string)
		x := int(m["x"].(float64)) // json numbers (float -> int)
		y := int(m["y"].(float64)) // json numbers (float -> int)
		key := [2]int{x, y}

		fires := truck["fires"].(*sync.Map)
		claimed := truck["claimed"].(*sync.Map)
		tgt := truck["target"].(*atomic.Value)

		switch t {
		case "fire erupted":
			fires.Store(key, true)
			log.Printf("[%s] %s fire erupted at (%d,%d)", id, topicFireStatus, x, y)

		case "fire extinguished":
			fires.Delete(key)
			claimed.Delete(key)
			// drop target if it was extinguished
			if cur, _ := tgt.Load().([2]int); cur == key {
				tgt.Store([2]int{-1, -1})
			}
			log.Printf("[%s] %s fire extinguished at (%d,%d)", id, topicFireStatus, x, y)
		}
	})

	// listen to peer claims so we avoid same target
	_, _ = nc.Subscribe(topicFireClaim, func(msg *nats.Msg) {
		var m Message
		if json.Unmarshal(msg.Data, &m) != nil {
			return
		}

		from, _ := m["from"].(string)
		x := int(m["x"].(float64))
		y := int(m["y"].(float64))
		key := [2]int{x, y}

		claimed := truck["claimed"].(*sync.Map)
		claimed.Store(key, from)

		tgt := truck["target"].(*atomic.Value)
		if cur, _ := tgt.Load().([2]int); cur == key && from != id {
			// Other truck claimed the fire it was trying for, so drop it
			tgt.Store([2]int{-1, -1})
			log.Printf("[%s] SUB %s: %s owns (%d,%d) — releasing target", id, topicFireClaim, from, x, y)
		}

		//updates clock
		inbox := truck["inbox"].(chan Message)
		inbox <- m
	})

	_, _ = nc.Subscribe(topicWaterApproval, func(msg *nats.Msg) {
		var m Message
		if json.Unmarshal(msg.Data, &m) != nil {
			return
		}

		truckID, _ := m["truck"].(string)
		if truckID == id {
			inbox := truck["inbox"].(chan Message)
			inbox <- m
		}

	})

}

func startStationPubSub(manager map[string]interface{}) {
	nc := connectNATS()
	_, err := nc.Subscribe(topicWaterRequest, func(msg *nats.Msg) {
		var m Message
		if json.Unmarshal(msg.Data, &m) != nil {
			return
		}

		truckID := m["from"].(string)
		amount := int(m["amount"].(float64))

		// send to manager to get water
		replyChan := make(chan Message, 1)
		managerReq := Message{
			"type":   "requestWater",
			"from":   truckID,
			"amount": float64(amount),
			"reply":  replyChan,
		}

		manager["inbox"].(chan Message) <- managerReq

		// when manager responds
		var granted int
		select {
		case resp := <-replyChan:
			if got, ok := resp["got"].(int); ok && resp["ok"].(bool) {
				granted = got
			}
		case <-time.After(2 * time.Second): //incase takes too long
			log.Printf("Timeout waiting for manager reply")
		}

		// Publish water approval directly to the truck
		approval := Message{
			"type":   "water-approval",
			"from":   "station",
			"amount": granted,
			"truck":  truckID,
		}
		data, _ := json.Marshal(approval)
		_ = nc.Publish(topicWaterApproval, data)
	})

	if err != nil {
		log.Fatalf("startStationPubSub subscribe: %v", err)
	}
}

// ------------------- Manager helper functions -------------------

func inBounds(size, x, y int) bool {
	return x >= 0 && x < size && y >= 0 && y < size
}

// Add new fire to the grid
func addFire(manager map[string]interface{}, x, y int) {
	grid := manager["grid"].([][]map[string]interface{})
	if !grid[x][y]["fire"].(bool) {
		grid[x][y]["fire"] = true
		grid[x][y]["intensity"] = rand.Intn(3) + 1
		// publish creation event
		if nc, ok := manager["nc"].(*nats.Conn); ok {
			evt := Message{"type": "fire erupted", "x": x, "y": y}
			data, _ := json.Marshal(evt)
			_ = nc.Publish(topicFireStatus, data)
		}
	}
}

// Spread fires, increases existing fires' intensity (basic implementation)
func spreadFires(manager map[string]interface{}) {
	grid := manager["grid"].([][]map[string]interface{})
	size := len(grid)
	for i := 0; i < size; i++ {
		for j := 0; j < size; j++ {
			cell := grid[i][j]
			if cell["fire"].(bool) {
				cell["intensity"] = cell["intensity"].(int) + 1
				if cell["intensity"].(int) > 10 { // Arbitrarily cap fire intensity at 10
					cell["intensity"] = 10
				}
			}
		}
	}
}

// Refill the global shared water supply
func refillWater(manager map[string]interface{}) {
	w := manager["water"].(int) + manager["refill"].(int)
	if w > manager["max"].(int) {
		w = manager["max"].(int)
	}
	manager["water"] = w
}

func abs(a int) int {
	if a < 0 {
		return -a
	}
	return a
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}

// ----------------------- Display -----------------------
func display(manager map[string]interface{}) {
	grid := manager["grid"].([][]map[string]interface{})
	size := len(grid)
	fmt.Print("   ")
	for j := 0; j < size; j++ {
		fmt.Printf("%3d", j) // Column numbers
	}
	fmt.Println()
	for i := 0; i < size; i++ {
		fmt.Printf("%2d ", i) // Row numbers
		for j := 0; j < size; j++ {
			cell := grid[i][j]
			switch {
			case cell["truck"].(string) != "" && cell["fire"].(bool):
				fmt.Print("💧") // Truck fighting fire
			case cell["truck"].(string) != "":
				fmt.Print("🚛") // Truck
			case cell["fire"].(bool):
				intensity := cell["intensity"].(int)
				// Fire intensity symbols and levels with arbitrary values
				switch {
				case intensity >= 8:
					fmt.Print("🔥")
				case intensity >= 5:
					fmt.Print("🟥")
				case intensity >= 3:
					fmt.Print("🟧")
				default:
					fmt.Print("🟨")
				}
			default:
				fmt.Print("🌲") // Forest cell with no fire or truck on it
			}
			fmt.Print(" ")
		}
		fmt.Println()
	}
	// Print the current water supply level
	fmt.Println("Water:", manager["water"], "/", manager["max"])
}

// ----------------------- Firetruck -----------------------
// Add/modify/expand as needed

// Create a firetruck - note: this creates a local truck but does not register it to the grid
func createTruck(id string, x, y int, port int, managerAddr string, peers []string, clock int) map[string]interface{} {

	return map[string]interface{}{
		"id":          id,
		"x":           x,
		"y":           y,
		"port":        port,
		"managerAddr": managerAddr,
		"peers":       peers,
		"nc":          connectNATS(),
		"clock":       clock,
		"inbox":       make(chan Message, 100),
		"water":       &atomic.Int64{},
	}
}

// Register a firetruck and place it in the grid.
func registerTruck(truck map[string]interface{}) {
	msg := Message{
		"type": "register",
		"from": truck["id"],
		"x":    truck["x"],
		"y":    truck["y"],
	}
	reply, err := sendToManager(truck, msg)
	if err != nil {
		fmt.Printf("[%s] Registration failed: %v\n", truck["id"], err)
		return
	}
	fmt.Printf("[%s] Registered: %v\n", truck["id"], reply)
}

// This method uses talks to the manager
func sendToManager(truck map[string]interface{}, msg Message) (Message, error) {
	nc := truck["nc"].(*nats.Conn)
	return natsRequest(nc, "manager.requests", msg, 2*time.Second)
}

// Decide truck movement
func decideStep(x, y, fx, fy int) string {
	if x == fx && y == fy {
		return "" //at fire location, trigger extinguish path
	}
	switch {
	case x < fx:
		return "s"
	case x > fx:
		return "n"
	case y < fy:
		return "e"
	default:
		return "w"
	}
}

// update clock when receives messages which are sent through inbox
func handleTruckMessages(truck map[string]interface{}) {
	inbox := truck["inbox"].(chan Message)
	clock := truck["clock"].(int)

	//drains messages and if timestamp then updates clock
	for {
		select {
		case msg := <-inbox:
			if timestamp, ok := msg["timestamp"].(float64); ok {
				incoming := int(timestamp)
				clock = max(clock, incoming) + 1
				truck["clock"] = clock
			}
			if msgType, ok := msg["type"].(string); ok && msgType == "water-approval" {
				if amount, ok := msg["amount"].(float64); ok {
					truck["water"].(*atomic.Int64).Store(int64(amount))
					fmt.Printf("[%s] Received water approval: %d\n", truck["id"], int(amount))
				}
			}
		default:
			return
		}
	}

}

// Skeleton of firetruck actions, It keeps a targer fire
// walks one cell per tick, once reached the target, req-
// uests water to extinquish, publishes truck status
func truckLoop(truck map[string]interface{}) {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	id := truck["id"].(string)
	clock := truck["clock"].(int)

	for range ticker.C {
		handleTruckMessages(truck)

		tx := truck["x"].(int)
		ty := truck["y"].(int)

		// caches maintained by startTruckPubSub
		fires := truck["fires"].(*sync.Map)
		claimed := truck["claimed"].(*sync.Map)
		tgt := truck["target"].(*atomic.Value)

		cur, _ := tgt.Load().([2]int)

		var fx, fy int

		if cur[0] != -1 {
			// Keep current target, keep it if still valid & not owned by others
			_, burning := fires.Load(cur)

			owner := ""
			if oraw, taken := claimed.Load(cur); taken && oraw != nil {
				owner = oraw.(string)
			}
			if !burning {
				tgt.Store([2]int{-1, -1})
				fmt.Printf("[%s] Target (%d,%d) gone. Releasing.\n", id, cur[0], cur[1])
				continue
			}
			if owner != "" && owner != id {
				tgt.Store([2]int{-1, -1})
				fmt.Printf("[%s] Target (%d,%d) now owned by %s. Backing off.\n", id, cur[0], cur[1], owner)
				continue
			}
			// still of that truck
			fx, fy = cur[0], cur[1]
		} else {
			// No target, pick nearest unclaimed or self-claimed fire
			best := [2]int{-1, -1}
			bestD := 1 << 30
			fires.Range(func(k, v any) bool {
				key := k.([2]int)
				// skip if claimed by others
				if oraw, ok := claimed.Load(key); ok && oraw != nil {
					o := oraw.(string)
					if o != "" && o != id {
						return true
					}
				}
				d := abs(key[0]-tx) + abs(key[1]-ty)
				if d < bestD {
					bestD, best = d, key
				}
				return true
			})

			if best[0] == -1 {
				fmt.Printf("[%s] No known unclaimed fires.\n", id)
				continue
			}

			clock++
			truck["clock"] = clock
			// publish when truck assigns itself, so peers back off
			claim := Message{"type": "fire-claim", "from": id, "x": best[0], "y": best[1], "timestamp": clock}
			data, _ := json.Marshal(claim)
			_ = truck["nc"].(*nats.Conn).Publish(topicFireClaim, data)

			claimed.Store(best, id)
			tgt.Store(best)
			fx, fy = best[0], best[1]
		}

		// Move toward fire (fx,fy)
		dir := decideStep(tx, ty, fx, fy)
		if dir == "" {
			// Already at fire location, request water if water at 0
			if truck["water"].(*atomic.Int64).Load() == 0 {
				fmt.Printf("[%s] At fire location (%d, %d). Requesting water...\n", id, tx, ty)

				clock++
				truck["clock"] = clock
				nc := truck["nc"].(*nats.Conn)
				waterMsg := Message{
					"type":      "requestWater",
					"from":      id,
					"amount":    20,
					"timestamp": clock,
				}
				payload, _ := json.Marshal(waterMsg)
				_ = nc.Publish(topicWaterRequest, payload) //publish water request
				continue
			}
			// Attempt to extinguish after getting water
			clock++
			truck["clock"] = clock
			water := truck["water"].(*atomic.Int64).Load()

			//check that fire is still there
			fires := truck["fires"].(*sync.Map)
			if _, stillBurning := fires.Load([2]int{tx, ty}); !stillBurning {
				continue
			}

			extinguishMsg := Message{
				"type":      "extinguish",
				"from":      id,
				"x":         tx,
				"y":         ty,
				"water":     water,
				"timestamp": clock,
			}
			resp, err := sendToManager(truck, extinguishMsg)
			if err == nil && resp["ok"].(bool) {
				fmt.Printf("[%s] Extinguished fire with at (%d,%d)\n", id, tx, ty)
				// local cleanup, manager also broadcasts fire extinguished
				fires.Delete([2]int{tx, ty})
				claimed.Delete([2]int{tx, ty})
				tgt.Store([2]int{-1, -1})
			} else {
				fmt.Printf("[%s] Failed to extinguish fire at (%d,%d)\n", id, tx, ty)
			}
			truck["water"].(*atomic.Int64).Store(0)

		} else {
			// Request to move
			clock++
			truck["clock"] = clock
			moveMsg := Message{
				"type":      "requestMovement",
				"from":      id,
				"x":         tx,
				"y":         ty,
				"direction": dir,
			}

			// Publish a status about the truck position
			nc := truck["nc"].(*nats.Conn)
			hb := Message{
				"type": "status",
				"from": id,
				// read current values
				"x":         truck["x"],
				"y":         truck["y"],
				"timestamp": clock,
			}
			payload, _ := json.Marshal(hb)
			_ = nc.Publish(topicTruckStatus, payload)

			mr, err := sendToManager(truck, moveMsg)
			if err == nil && mr["ok"].(bool) {
				nx := int(mr["newX"].(float64))
				ny := int(mr["newY"].(float64))
				truck["x"] = nx
				truck["y"] = ny
			} else {
				info := "move blocked"
				if err != nil {
					info = err.Error()
				} else if mr["info"] != nil {
					info = mr["info"].(string)
				}
				fmt.Printf("[%s] %s; staying at (%d,%d)\n", id, info, tx, ty)
			}
		}
	}
}

// NATS connection
func connectNATS() *nats.Conn {
	nc, err := nats.Connect(nats.DefaultURL)
	if err != nil {
		log.Fatalf("Failed to connect to NATS: %v", err)
	}
	return nc
}

// This method sends a json request and decodes the json reply
func natsRequest(nc *nats.Conn, subject string, msg Message, timeout time.Duration) (Message, error) {
	data, _ := json.Marshal(msg)
	reply, err := nc.Request(subject, data, timeout)
	if err != nil {
		return nil, err
	}
	var resp Message
	if err := json.Unmarshal(reply.Data, &resp); err != nil {
		return nil, err
	}
	return resp, nil
}

// ----------------------- Main -----------------------
func main() {
	rand.Seed(time.Now().UnixNano())

	// stops printing the log
	if os.Getenv("QUIET_LOGS") == "1" {
		log.SetOutput(io.Discard)
	}

	// Create the central manager (with arbitrary example values)
	manager := createManager(20, 500, 20)
	go startManager(manager)
	go startStationPubSub(manager)

	// Create the 'done' channel to signal when the simulation is over
	done := make(chan struct{})

	// Run the manager for 50 timesteps with 2 seconds per timestep
	go runManager(manager, 50, 2*time.Second, done)

	// Create, register, and run 2 firetrucks at random grid positions (example)
	truck1 := createTruck("T1", rand.Intn(20), rand.Intn(20), 0, "", nil, 0)
	truck2 := createTruck("T2", rand.Intn(20), rand.Intn(20), 0, "", nil, 0)
	truck3 := createTruck("T3", rand.Intn(20), rand.Intn(20), 0, "", nil, 0)
	truck4 := createTruck("T4", rand.Intn(20), rand.Intn(20), 0, "", nil, 0)

	registerTruck(truck1)
	registerTruck(truck2)
	registerTruck(truck3)
	registerTruck(truck4)

	startTruckPubSub(truck1)
	startTruckPubSub(truck2)
	startTruckPubSub(truck3)
	startTruckPubSub(truck4)

	time.Sleep(2 * time.Second)

	go truckLoop(truck1)
	go truckLoop(truck2)
	go truckLoop(truck3)
	go truckLoop(truck4)

	// Finish simulation once the manager signals completion
	<-done
}
