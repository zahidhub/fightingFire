package main

import (
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"time"

	"github.com/nats-io/nats.go"
)

const (
    topicTruckStatus = "trucks.status" // all trucks publish & subscribe
)

// New type "Message" for truck-manager communication
type Message map[string]interface{}

// ----------------------- Central manager -----------------------
// Create manager
func createManager(size int, waterCapacity int, refillRate int) map[string]interface{} {
	grid := make([][]map[string]interface{}, size)
	for i := 0; i < size; i++ {
		grid[i] = make([]map[string]interface{}, size)
		for j := 0; j < size; j++ {
			grid[i][j] = map[string]interface{}{
				"fire":      false,
				"intensity": 0,
				"truck":     "",
			}
		}
	}
	return map[string]interface{}{
		"grid":   grid,
		"water":  waterCapacity,
		"max":    waterCapacity,
		"refill": refillRate,
		"inbox":  make(chan Message, 100), // This is where the messages from the trucks are sent to. It can hold up to 100 messages
		"assign": make(map[string][2]int), // truckID[row, col] fire reserved for one specific truck
	}
}

// Run the central manager, which is responsible for what's happening on the grid
func runManager(manager map[string]interface{}, stopAfter int, tick time.Duration, done chan struct{}) {
	inbox := manager["inbox"].(chan Message)
	grid := manager["grid"].([][]map[string]interface{})
	size := len(grid)

	timestep := 0
	ticker := time.NewTicker(tick)
	defer ticker.Stop()

	for {
		timestep++
		// Handle messages from trucks
		drainMessages(manager)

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
				handleMessage(manager, msg)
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
func drainMessages(manager map[string]interface{}) {
	inbox := manager["inbox"].(chan Message)
	for {
		select {
		case msg := <-inbox:
			handleMessage(manager, msg)
		default:
			return
		}
	}
}

// Handle messages (placeholder)
func handleMessage(manager map[string]interface{}, msg Message) {
	grid := manager["grid"].([][]map[string]interface{})
	size := len(grid)
	switch msg["type"] {
	case "register":
		/*
			This example implementation has a central-manager approach.
			For Task 1, you will replace the synchronous channel-based
			truck registration with a network handshake (TCP/NATS).
		*/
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

	case "requestWater":
		amount := int(msg["amount"].(float64))
		available := manager["water"].(int)
		take := min(amount, available)
		manager["water"] = available - take
		msg["reply"].(chan Message) <- Message{"ok": true, "got": take}

	case "extinguish":
		x, y := int(msg["x"].(float64)), int(msg["y"].(float64))
		water := int(msg["water"].(float64))
		cell := grid[x][y]
		if cell["fire"].(bool) {
			intensity := cell["intensity"].(int) - water
			if intensity <= 0 {
				cell["fire"] = false
				cell["intensity"] = 0

				//release reservation for this truck if it matched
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

	//Truck requests position of closest fire
	case "requestNearestFire":
		x, y := int(msg["x"].(float64)), int(msg["y"].(float64))
		id := msg["from"].(string)

		assign := manager["assign"].(map[string][2]int)

		// if this truck already has a valid assignment, keep using it.
		if pos, ok := assign[id]; ok {
			ax, ay := pos[0], pos[1]
			if inBounds(size, ax, ay) && grid[ax][ay]["fire"].(bool) {
				nearestX, nearestY := ax, ay
				msg["reply"].(chan Message) <- Message{"ok": true, "x": nearestX, "y": nearestY}
				return
			}
			// fire gone or out-of-bounds -> drop stale assignment
			delete(assign, id)
		}

		// build a set of already-reserved fire cells (by other trucks)
		taken := make(map[[2]int]bool)
		for _, p := range assign {
			taken[[2]int{p[0], p[1]}] = true
		}

		// find nearest *unassigned* fire to (x,y)
		minDistance := size * size
		nearestX, nearestY := -1, -1
		for i := 0; i < size; i++ {
			for j := 0; j < size; j++ {
				if grid[i][j]["fire"].(bool) && !taken[[2]int{i, j}] {
					d := abs(i-x) + abs(j-y)
					if d < minDistance {
						minDistance = d
						nearestX, nearestY = i, j
					}
				}
			}
		}

		if nearestX == -1 && nearestY == -1 {
			msg["reply"].(chan Message) <- Message{"ok": false, "info": "no fires detected"}
			return
		}

		// reserve this fire for this truck
		assign[id] = [2]int{nearestX, nearestY}
		msg["reply"].(chan Message) <- Message{"ok": true, "x": nearestX, "y": nearestY}
		return

	//Truck Movement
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

func startManager(manager map[string]interface{}) { //changed to use NATS
	nc := connectNATS()
	subject := "manager.requests"

	_, err := nc.Subscribe(subject, func(msg *nats.Msg) {
		var request Message
		if err := json.Unmarshal(msg.Data, &request); err != nil {
			fmt.Println("Invalid request:", err)
			return
		}

		replyChan := make(chan Message, 1)
		request["reply"] = replyChan
		manager["inbox"].(chan Message) <- request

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

// PUB-SUB starting method
func startTruckPubSub(truck map[string]interface{}) {
    nc := truck["nc"].(*nats.Conn)
    id := truck["id"].(string)

    // SUBSCRIBE: to peers status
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

    // PUBLISH: status every 2s with current position
    go func() {
        ticker := time.NewTicker(2 * time.Second)
        defer ticker.Stop()
        for range ticker.C {
            x := truck["x"].(int)
            y := truck["y"].(int)
            hb := Message{"type": "status", "from": id, "x": x, "y": y}
            payload, _ := json.Marshal(hb)
            _ = nc.Publish(topicTruckStatus, payload)
        }
    }()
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
func createTruck(id string, x, y int, port int, managerAddr string, peers []string) map[string]interface{} {

	return map[string]interface{}{
		"id":          id,
		"x":           x,
		"y":           y,
		"port":        port,
		"managerAddr": managerAddr,
		"peers":       peers,
		"nc":          connectNATS(),
	}
}

// Register a firetruck - changed to use NATS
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

func sendToManager(truck map[string]interface{}, msg Message) (Message, error) { //changed to use NATS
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

// Skeleton of firetruck actions
func truckLoop(truck map[string]interface{}) {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	id := truck["id"].(string)

	for range ticker.C {
		tx := truck["x"].(int)
		ty := truck["y"].(int)

		// Request nearest fire from manager
		msg := Message{
			"type": "requestNearestFire",
			"from": id,
			"x":    tx,
			"y":    ty,
		}

		reply, err := sendToManager(truck, msg)
		if err != nil {
			fmt.Printf("[%s] Error contacting manager: %v\n", id, err)
			continue
		}

		haveFire := false
		var fx, fy int
		if ok, exists := reply["ok"].(bool); exists && ok {
			fx = int(reply["x"].(float64))
			fy = int(reply["y"].(float64))
			haveFire = true
		}

		if !haveFire {
			fmt.Printf("[%s] No fire to respond to.\n", id)
			continue
		}

		// Move toward fire
		dir := decideStep(tx, ty, fx, fy)
		if dir == "" {
			// Already at fire location, request water
			fmt.Printf("[%s] At fire location (%d, %d). Requesting water...\n", id, tx, ty)

			waterMsg := Message{
				"type":   "requestWater",
				"from":   id,
				"amount": 12,
			}
			wr, err := sendToManager(truck, waterMsg)
			got := 0
			if err == nil && wr["ok"].(bool) {
				got = int(wr["got"].(float64))
			} else {
				fmt.Printf("[%s] Failed to get water: %v\n", id, err)
			}

			// Attempt to extinguish
			extinguishMsg := Message{
				"type":  "extinguish",
				"from":  id,
				"x":     tx,
				"y":     ty,
				"water": got,
			}
			resp, err := sendToManager(truck, extinguishMsg)
			if err == nil && resp["ok"].(bool) {
				fmt.Printf("[%s] Extinguished fire with %d water at (%d,%d)\n", id, got, tx, ty)
			} else {
				fmt.Printf("[%s] Failed to extinguish fire at (%d,%d)\n", id, tx, ty)
			}
		} else {
			// Request to move
			moveMsg := Message{
				"type":      "requestMovement",
				"from":      id,
				"x":         tx,
				"y":         ty,
				"direction": dir,
			}
			mr, err := sendToManager(truck, moveMsg)
			if err == nil && mr["ok"].(bool) {
				nx := int(mr["newX"].(float64))
				ny := int(mr["newY"].(float64))
				truck["x"] = nx
				truck["y"] = ny
				//fmt.Printf("[%s] Moved %s to (%d,%d)\n", id, dir, nx, ny)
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

	// Create the central manager (with arbitrary example values)
	manager := createManager(20, 500, 20)
	go startManager(manager)

	// Create the 'done' channel to signal when the simulation is over
	done := make(chan struct{})

	// Run the manager for 50 timesteps with 2 seconds per timestep
	go runManager(manager, 50, 2*time.Second, done)

	// Create, register, and run 2 firetrucks at random grid positions (example)
	truck1 := createTruck("T1", rand.Intn(20), rand.Intn(20), 0, "", nil)
	truck2 := createTruck("T2", rand.Intn(20), rand.Intn(20), 0, "", nil)

	registerTruck(truck1)
	registerTruck(truck2)

		startTruckPubSub(truck1)
	startTruckPubSub(truck2)

	go truckLoop(truck1)
	go truckLoop(truck2)

	// Finish simulation once the manager signals completion
	<-done
}
