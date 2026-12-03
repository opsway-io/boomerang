# Boomerang

![Test Status](https://github.com/opsway-io/boomerang/actions/workflows/test.yaml/badge.svg)

A distributed, Redis-backed recurring task scheduler written in Go. Used by [`opsway-io/backend`](https://github.com/opsway-io/backend) to schedule per-location monitoring probes across distributed prober instances.

## How It Works

Boomerang coordinates recurring tasks atomically using Redis Lua scripts and two keys per task `kind`:
- `boomerang:schedule:<kind>` — Redis Sorted Set storing task IDs scored by their next execution Unix timestamp (in milliseconds).
- `boomerang:data:<kind>` — Redis Hash storing each task's JSON-encoded `{Interval, Data}` payload.

Minimum scheduling interval is `1ms`. If workers fall behind, missed intervals are automatically caught up.

## Installation

```bash
go get github.com/opsway-io/boomerang
```

## Usage

```go
package main

import (
	"context"
	"fmt"
	"time"

	"github.com/opsway-io/boomerang"
	"github.com/redis/go-redis/v9"
)

func main() {
	ctx := context.Background()

	rdb := redis.NewClient(&redis.Options{
		Addr: "localhost:6379",
	})

	schedule := boomerang.NewSchedule(rdb)

	// Add a recurring task running every 5 seconds
	task := boomerang.NewTask("probe", "monitor-42", []byte(`{"url":"https://opsway.eu"}`))
	if err := schedule.Add(ctx, task, 5*time.Second, time.Now()); err != nil {
		panic(err)
	}

	// Listen for due tasks of kind "probe"
	if err := schedule.On(ctx, "probe", func(t *boomerang.Task) error {
		fmt.Printf("executing task %s: %s\n", t.ID, string(t.Data))
		return nil
	}); err != nil {
		panic(err)
	}
}
```

## API Summary

- `NewTask(kind, id string, data []byte) *Task`
- `NewSchedule(redisClient *redis.Client) Schedule`
- `Schedule` interface:
  - `Add(ctx, task, interval, firstExecution) error` — Register a recurring task.
  - `Remove(ctx, kind, id) error` — Remove a scheduled task.
  - `Exists(ctx, kind, id) (bool, error)` — Check whether a task exists.
  - `RunNow(ctx, kind, id) error` — Trigger a scheduled task immediately.
  - `On(ctx, kind, handler) error` — Poll and dispatch due tasks to `handler`.
- Sentinel errors: `ErrTaskAlreadyExists`, `ErrTaskDoesNotExist`, `ErrTaskDataDoesNotExist`, `ErrTaskDataInvalidFormat`, `ErrIntervalTooSmall`, `ErrUnexpectedReturnCode`, `ErrUnexpectedReturnCodeType`.

## Local Testing

Integration tests require a local Redis instance (provided via `docker-compose.yaml`):

```bash
docker compose up -d
go test -v ./...
docker compose down
```
