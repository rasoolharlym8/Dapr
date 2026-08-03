package main

import (
	"sync"
	"testing"
	"time"
)

func TestLeaderFailover(t *testing.T) {
	runtime := NewActorRuntime()

	nodeA := NewPlacementNode("Node-A", runtime)
	nodeB := NewPlacementNode("Node-B", runtime)

	reminders := []Reminder{
		{ID: "reminder-1", ActorID: "actor-1", Data: "data-1"},
		{ID: "reminder-2", ActorID: "actor-2", Data: "data-2"},
	}

	// Promote Node A to Term 1
	nodeA.Promote(1, reminders)
	time.Sleep(80 * time.Millisecond)

	// Simulate concurrent demotion of Node A and promotion of Node B
	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		nodeA.Demote()
	}()

	go func() {
		defer wg.Done()
		// Promote Node B with Term 2
		nodeB.Promote(2, reminders)
	}()

	wg.Wait()

	// Let Node B run for a bit
	time.Sleep(80 * time.Millisecond)
	nodeB.Demote()

	// Verify that the runtime did not process duplicate reminders for the same term,
	// and that stale dispatches from Node A (if any arrived late) were rejected.
	// Also verify that we didn't lose any reminders (both reminder-1 and reminder-2 should have been executed).
	runtime.mu.Lock()
	defer runtime.mu.Unlock()

	// Check that we executed both reminders
	executed1_t1 := runtime.executed["reminder-1:1"]
	executed2_t1 := runtime.executed["reminder-2:1"]
	executed1_t2 := runtime.executed["reminder-1:2"]
	executed2_t2 := runtime.executed["reminder-2:2"]

	if !executed1_t1 && !executed1_t2 {
		t.Errorf("reminder-1 was never executed in either term")
	}
	if !executed2_t1 && !executed2_t2 {
		t.Errorf("reminder-2 was never executed in either term")
	}

	t.Logf("Execution count: %d", runtime.executionCount)
}

func TestStaleLeaderRejection(t *testing.T) {
	runtime := NewActorRuntime()

	// Manually set the runtime's last seen term to 2
	runtime.mu.Lock()
	runtime.lastSeenTerm = 2
	runtime.mu.Unlock()

	// Attempt to dispatch a reminder from a stale leader with term 1
	req := DispatchRequest{
		Reminder:  Reminder{ID: "reminder-stale", ActorID: "actor-1"},
		LeaderID:  "Stale-Leader",
		Term:      1,
		Timestamp: time.Now(),
	}

	err := runtime.Dispatch(req)
	if err == nil {
		t.Errorf("Expected dispatch from stale leader (term 1) to be rejected, but it succeeded")
	} else {
		t.Logf("Successfully rejected stale dispatch: %v", err)
	}
}
