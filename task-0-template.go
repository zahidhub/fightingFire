package main

import (
	"fmt"
	"math/rand"
	"time"
	"net"
	"encoding/json"
	"log"
)

/*
================================= Task 0 Template =================================
This is a very basic, minimal template that aims to provide a starting point for
Task 0 of the firetruck simulation system.

In later tasks, you will need to extend the simulation system to include:
- Distributed messaging (Task 1)
- Coordination and logical clocks (Task 2)
- Decentralized strategies (Task 3)

Currently implemented features:
- 20x20 grid with fires and trucks
- Fires can randomly ignite and spread/intensify
- Firetrucks can be created and registered on the grid
  (extend to include the rest of the firetruck functinoalities)
- Central manager for handling messages
  (this should be changed later when implementing distributed communication)
====================================================================================
*/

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
		x, y := msg["x"].(int), msg["y"].(int)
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
		amount := msg["amount"].(int)
		available := manager["water"].(int)
		take := min(amount, available)
		manager["water"] = available - take
		msg["reply"].(chan Message) <- Message{"ok": true, "got": take}

	case "extinguish":
		x, y := msg["x"].(int), msg["y"].(int)
		water := msg["water"].(int)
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
	// TODO to complete Task 0: implementation of other messages for the following actions:
	// - truck requests position of the closes fire
	// - truck moves around the grid (n, s, e, w)
	// - truck requests water
	// - truck extinguishes fire

	//Truck requests position of closest fire
	case "nearest_fire_request":
		x, y := msg["x"].(int), msg["y"].(int)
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
	case "movement_request":
		x, y := msg["x"].(int), msg["y"].(int)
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

// ------------------- Manager helper functions -------------------
// TODO for Task 0: add/modify/expand as needed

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

// Search for nearest fire
func findNearestFire(grid [][]map[string]interface{}, x, y int) (int, int) {
	size := len(grid)
	minDistance := size * size
	nearestX, nearestY := -1, -1

	for i := 0; i < size; i++ {
		for j := 0; j < size; j++ {
			if grid[i][j]["fire"].(bool) {
				dist := abs(i-x) + abs(j-y)
				if dist < minDistance {
					minDistance = dist
					nearestX = i
					nearestY = j
				}
			}
		}
	}
	return nearestX, nearestY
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
func createTruck(id string, x, y int, inbox chan Message, port int, peers []string) map[string]interface{} {
	return map[string]interface{}{
		"id":    id,
		"x":     x,
		"y":     y,
		"mgr":   inbox,
		"reply": make(chan Message, 1),
		"port" : port,
		"peers" : peers,
	}
}

func startTruckServer(truck map[string]interface{}) {
	port := truck["port"].(int)
	id := truck["id"].(string)

	addr := fmt.Sprintf(":%d", port)
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		log.Fatalf("[%s] Failed to start server: %v\n", id, err)
	}
	fmt.Printf("[%s] Listening on %s\n", id, addr)

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				fmt.Printf("[%s] Connection error: %v\n", id, err)
				continue
			}
			go handleTruckMessage(truck, conn)
		}
	}()
}

func handleTruckMessage(truck map[string]interface{}, conn net.Conn) {
	defer conn.Close()
	var msg Message
	decoder := json.NewDecoder(conn)
	if err := decoder.Decode(&msg); err != nil {
		fmt.Printf("[%s] Failed to decode message: %v\n", truck["id"], err)
		return
	}
	// Example message type
	if msg["type"] == "ping" {
		fmt.Printf("[%s] Received ping from %s\n", truck["id"], msg["from"])
	}
	// Respond
	encoder := json.NewEncoder(conn)
	_ = encoder.Encode(Message{"reply": "pong", "from": truck["id"]})
}

func sendToTruck(addr string, msg Message) (Message, error) {
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		return nil, err
	}
	defer conn.Close()

	encoder := json.NewEncoder(conn)
	decoder := json.NewDecoder(conn)

	if err := encoder.Encode(msg); err != nil {
		return nil, err
	}

	var reply Message
	if err := decoder.Decode(&reply); err != nil {
		return nil, err
	}
	return reply, nil
}

// Register a firetruck to the grid via the manager
func registerTruck(truck map[string]interface{}) {
	msg := Message{
		"type":  "register",
		"from":  truck["id"],
		"x":     truck["x"],
		"y":     truck["y"],
		"reply": truck["reply"],
	}
	truck["mgr"].(chan Message) <- msg
	<-truck["reply"].(chan Message)
}

// Decide truck movement
func decideStep(x, y, fx, fy int) string {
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
	mgr := truck["mgr"].(chan Message)

	for range ticker.C {
		tx := truck["x"].(int)
		ty := truck["y"].(int)

		// ask for nearest fire
		nfReply := make(chan Message, 1)
		mgr <- Message{
			"type":  "nearest_fire_request",
			"from":  id,
			"x":     tx,
			"y":     ty,
			"reply": nfReply,
		}

		var fx, fy int
		haveFire := false
		select {
		case res := <-nfReply:
			if ok, _ := res["ok"].(bool); ok {
				fx = res["x"].(int)
				fy = res["y"].(int)
				haveFire = true
			}
		// No response this tick, treat as "no known fire"
		case <-time.After(1500 * time.Millisecond):
			
		}

		// if on a fire cell, equest water and extinguish fire
		if haveFire && tx == fx && ty == fy {
			wrep := make(chan Message, 1)
			mgr <- Message{
				"type":   "requestWater",
				"from":   id,
				"amount": 12,
				"reply":  wrep,
			}

			got := 0
			select {
			case wr := <-wrep:
				if ok, _ := wr["ok"].(bool); ok {
					if v, ok2 := wr["got"].(int); ok2 {
						got = v
					}
				}
			case <-time.After(1 * time.Second):
			}

			if got > 0 {
				erep := make(chan Message, 1)
				mgr <- Message{
					"type":  "extinguish",
					"from":  id,
					"x":     tx,
					"y":     ty,
					"water": got,
					"reply": erep,
				}
				select {
				case <-erep:
					fmt.Printf("[%s] Extinguished attempt with %d water at (%d,%d)\n", id, got, tx, ty)
				case <-time.After(1 * time.Second):
				}
			} else {
				fmt.Printf("[%s] No water available at (%d,%d)\n", id, tx, ty)
			}
			continue
		}

		// choose fire direction and move towards it.
		if haveFire {
			dir := decideStep(tx, ty, fx, fy) // directions for truck: "n","s","e","w"

			mvReply := make(chan Message, 1)
			mgr <- Message{
				"type":      "movement_request",
				"from":      id,
				"x":         tx,
				"y":         ty,
				"direction": dir,
				"reply":     mvReply,
			}

			select {
			case mr := <-mvReply:
				if ok, _ := mr["ok"].(bool); ok {
					nx := mr["newX"].(int)
					ny := mr["newY"].(int)
					truck["x"], truck["y"] = nx, ny
					fmt.Printf("[%s] Move %s to (%d,%d)\n", id, dir, nx, ny)
				} else {
					// blocked, just wait for next tick (no random wiggle)
					info, _ := mr["info"].(string)
					if info == "" {
						info = "move blocked"
					}
					fmt.Printf("[%s] %s; staying at (%d,%d)\n", id, info, tx, ty)
				}
			case <-time.After(1 * time.Second):
				// skip tick if no reply
			}
			continue
		}

		// No fire, idle truck
		fmt.Printf("[%s] No fire this tick; idling at (%d,%d)\n", id, tx, ty)
	}
	peers := truck["peers"].([]string)
	if len(peers) > 0 {
		reply, err := sendToTruck(peers[0], Message{"type": "ping", "from": truck["id"]})
		if err != nil {
			fmt.Printf("[%s] Failed to ping peer: %v\n", truck["id"], err)
		} else {
			fmt.Printf("[%s] Got response from peer: %v\n", truck["id"], reply)
		}
	}
}

// ----------------------- Main -----------------------
func main() {
	rand.Seed(time.Now().UnixNano())

	// Create the central manager (with arbitrary example values)
	manager := createManager(20, 500, 20)

	// Create the 'done' channel to signal when the simulation is over
	done := make(chan struct{})

	// Run the manager for 50 timesteps with 2 seconds per timestep
	go runManager(manager, 50, 2*time.Second, done)

	// Create two initial fires at random grid positions (example)
	addFire(manager, rand.Intn(20), rand.Intn(20))
	addFire(manager, rand.Intn(20), rand.Intn(20))

	truck1Port := 8001
	truck2Port := 8002

	// Create, register, and run 2 firetrucks at random grid positions (example)
	truck1 := createTruck("T1", rand.Intn(20), rand.Intn(20), manager["inbox"].(chan Message), truck1Port, []string{fmt.Sprintf("localhost:%d", truck2Port)})
	truck2 := createTruck("T2", rand.Intn(20), rand.Intn(20), manager["inbox"].(chan Message), truck2Port, []string{fmt.Sprintf("localhost:%d", truck1Port)})

	registerTruck(truck1)
	registerTruck(truck2)

	go truckLoop(truck1)
	go truckLoop(truck2)

	startTruckServer(truck1)
	startTruckServer(truck2)
	// Finish simulation once the manager signals completion
	<-done
}
