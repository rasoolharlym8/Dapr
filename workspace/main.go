package main

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// Reminder represents an actor reminder.
type Reminder struct {
	ID      string
	ActorID string
	Data    string
}

// DispatchRequest represents the payload sent from the placement leader to the actor runtime.
type DispatchRequest struct {
	Reminder  Reminder
	LeaderID  string
	Term      int64
	Timestamp time.Time
}

// ActorRuntime represents the receiver of reminder dispatches.
type ActorRuntime struct {
	mu             sync.Mutex
	lastSeenTerm   int64
	executed       map[string]bool // key: reminderID + term
	executionCount int64
}

func NewActorRuntime() *ActorRuntime {
	return &ActorRuntime{
		executed: make(map[string]bool),
	}
}

// Dispatch receives and processes a reminder dispatch request.
func (ar *ActorRuntime) Dispatch(req DispatchRequest) error {
	ar.mu.Lock()
	defer ar.mu.Unlock()

	// Lease/Epoch Validation: Reject requests from stale leaders.
	if req.Term < ar.lastSeenTerm {
		return fmt.Errorf("rejected stale dispatch from leader %s with term %d (current term %d)", req.LeaderID, req.Term, ar.lastSeenTerm)
	}

	// Update the latest known term.
	if req.Term > ar.lastSeenTerm {
		ar.lastSeenTerm = req.Term
	}

	// Idempotency/De-duplication: Ignore duplicate reminder dispatch requests.
	dupKey := fmt.Sprintf("%s:%d", req.Reminder.ID, req.Term)
	if ar.executed[dupKey] {
		return fmt.Errorf("ignored duplicate dispatch for reminder %s in term %d", req.Reminder.ID, req.Term)
	}

	ar.executed[dupKey] = true
	atomic.AddInt64(&ar.executionCount, 1)
	fmt.Printf("[ActorRuntime] Executed reminder %s from leader %s (term %d)\n", req.Reminder.ID, req.LeaderID, req.Term)
	return nil
}

func (ar *ActorRuntime) GetExecutionCount() int64 {
	return atomic.LoadInt64(&ar.executionCount)
}

// PlacementNode represents a node in the placement service.
type PlacementNode struct {
	ID           string
	mu           sync.Mutex
	isLeader     bool
	term         int64
	cancelFunc   context.CancelFunc
	runtime      *ActorRuntime
	reminders    []Reminder
}

func NewPlacementNode(id string, runtime *ActorRuntime) *PlacementNode {
	return &PlacementNode{
		ID:      id,
		runtime: runtime,
	}
}

// Promote promotes the node to leader with a specific term.
func (pn *PlacementNode) Promote(term int64, reminders []Reminder) {
	pn.mu.Lock()
	defer pn.mu.Unlock()

	if pn.isLeader {
		return
	}

	pn.isLeader = true
	pn.term = term
	pn.reminders = reminders

	ctx, cancel := context.WithCancel(context.Background())
	pn.cancelFunc = cancel

	go pn.startScheduling(ctx, term)
}

// Demote demotes the node to follower.
func (pn *PlacementNode) Demote() {
	pn.mu.Lock()
	defer pn.mu.Unlock()

	if !pn.isLeader {
		return
	}

	pn.isLeader = false
	if pn.cancelFunc != nil {
		pn.cancelFunc() // Immediately cancel all active reminder scheduling loops
	}
	fmt.Printf("[PlacementNode %s] Demoted and cancelled scheduling loops for term %d\n", pn.ID, pn.term)
}

func (pn *PlacementNode) startScheduling(ctx context.Context, term int64) {
	fmt.Printf("[PlacementNode %s] Started scheduling for term %d\n", pn.ID, term)
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			fmt.Printf("[PlacementNode %s] Scheduling loop stopped for term %d\n", pn.ID, term)
			return
		case <-ticker.C:
			pn.mu.Lock()
			if !pn.isLeader || pn.term != term {
				pn.mu.Unlock()
				return
			}
			remindersToDispatch := make([]Reminder, len(pn.reminders))
			copy(remindersToDispatch, pn.reminders)
			pn.mu.Unlock()

			for _, r := range remindersToDispatch {
				// Check context again before dispatching to ensure immediate halt
				if ctx.Err() != nil {
					return
				}

				req := DispatchRequest{
					Reminder:  r,
					LeaderID:  pn.ID,
					Term:      term,
					Timestamp: time.Now(),
				}

				// Dispatch to runtime
				err := pn.runtime.Dispatch(req)
				if err != nil {
					fmt.Printf("[PlacementNode %s] Dispatch failed: %v\n", pn.ID, err)
				}
			}
		}
	}
}

func main() {
	fmt.Println("Starting Placement Leader Failover Simulation...")

	runtime := NewActorRuntime()

	nodeA := NewPlacementNode("Node-A", runtime)
	nodeB := NewPlacementNode("Node-B", runtime)

	reminders := []Reminder{
		{ID: "reminder-1", ActorID: "actor-1", Data: "data-1"},
	}

	// 1. Node A becomes leader of Term 1
	fmt.Println("--- Promoting Node A to Leader (Term 1) ---")
	nodeA.Promote(1, reminders)

	time.Sleep(120 * time.Millisecond)

	// 2. Failover: Demote Node A, Promote Node B to Term 2
	fmt.Println("--- Failover: Demoting Node A, Promoting Node B (Term 2) ---")
	nodeA.Demote()
	nodeB.Promote(2, reminders)

	time.Sleep(120 * time.Millisecond)

	// 3. Clean up
	nodeB.Demote()

	fmt.Printf("Simulation finished. Total successful executions: %d\n", runtime.GetExecutionCount())
}
