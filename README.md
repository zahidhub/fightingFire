# Lab2-Group21-FightingFire

Tiny simulation where multiple fire trucks coordinate over NATS to fight fires. The manager maintains the grid and water tank; trucks use Ricart–Agrawala to share the “water” critical section. A separate sniffer prints PUB/SUB traffic.

## Prerequisites

* Go 1.20+
* Docker (to run NATS)
* (Optional) Set `NATS_URL` if your NATS isn’t on `nats://127.0.0.1:4222`

## 1) Start NATS

If you **don’t** already have a container:

```
docker run -d --name nats-server -p 4222:4222 nats:latest
```

If you **do** have it:

```
docker start nats-server
```

## 2) Run the simulation (main program)

Open a terminal and run:

**macOS/Linux (bash/zsh):**

```
# cleaner console (hides some Go logs)
QUIET_LOGS=1 go run .
```

**Windows (CMD):**

```
set QUIET_LOGS=1 && go run .
```

**Windows (PowerShell):**

```
$env:QUIET_LOGS="1"; go run .
```

## 3) Run the sniffer (separate terminal)

**All OS:**

```
go run ./sniffer/sniffer.go
```

Tip: to also show raw JSON payloads from the bus, run the sniffer with:

```
VERBOSE=1 go run ./sniffer/sniffer.go
```

(or `set VERBOSE=1 && ...` on Windows CMD / `$env:VERBOSE="1"; ...` on PowerShell)

## What you’ll see

* The main program prints a grid each timestep and sim events.
* The sniffer prints readable PUB/SUB activity:

  * Fire events on `fires.Status`
  * Truck claims on `trucks.fire.claim`
  * Heartbeats on `trucks.status`
  * RA water coordination on `water.request`, `water.reply`, `water.release`
  * Extra debug on `debug.logs`

## Config

* `QUIET_LOGS=1` (recommended for main): reduces noisy logs
* `VERBOSE=1` (sniffer): prints raw JSON after each line

That’s it—start NATS, run the main app, then run the sniffer in another terminal.
