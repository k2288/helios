package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/google/uuid"
	"github.com/helios/backend/services/ledger/internal/core"
	"github.com/segmentio/kafka-go"
)

// KafkaReader defines the subset of kafka-go Reader methods we use.
// This allows mocking for tests.
type KafkaReader interface {
	FetchMessage(ctx context.Context) (kafka.Message, error)
	CommitMessages(ctx context.Context, msgs ...kafka.Message) error
	Close() error
}

type TradeConsumer struct {
	store  core.LedgerStore
	reader KafkaReader
}

func NewTradeConsumer(store core.LedgerStore, reader KafkaReader) *TradeConsumer {
	return &TradeConsumer{
		store:  store,
		reader: reader,
	}
}

// Start runs the consumer loop. Blocking method.
func (c *TradeConsumer) Start(ctx context.Context) error {
	log.Println("Starting Trade Consumer...")
	for {
		// 1. Check Context
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		// 2. Fetch (Blocking)
		msg, err := c.reader.FetchMessage(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) {
				return nil
			}
			log.Printf("Error fetching message: %v. Retrying...", err)
			time.Sleep(1 * time.Second)
			continue
		}

		// 3. Process
		if err := c.processMessage(ctx, msg); err != nil {
			// If process fails, we decide based on error type.
			// Currently processMessage returns error only on TRANSIENT failures or Fatal store errors.
			// It swallows (logs+commits) non-retriable errors (JSON, validation).
			
			// If we are here, it means we should probably RETRY (don't commit).
			// E.g. DB connection lost.
			log.Printf("Transient error processing message offset=%d: %v. Retrying...", msg.Offset, err)
			time.Sleep(1 * time.Second)
			// Do NOT commit. Loop will re-fetch same message (since Offset not committed).
			// Warning: kafka-go FetchMessage advances internal pointer? 
			// No, explicit Commit required for Consumer Group progress.
			// Re-creating reader might be needed if Fetch moves forward without commit in memory?
			// kafka-go reader handles this by re-fetching from last committed if connection resets? 
			// Actually, if we don't commit, next restart gets it. 
			// But inside the loop, FetchMessage returns next. 
			// We MUST NOT call FetchMessage again if we want to retry this one.
			// BUT: consumer loop usually fetches next. 
			// We need a retry loop INNER for the specific message.
			
			// Simple Re-execution for this message until success or shutdown (Backpressure)
			// Actually, let's do inner retry loop logic or just Crash the consumer so orchestrator restarts?
			// "Ledger Crash -> Retry". Safety: Crash is safe.
			// Let's return error to stop loop, assuming main will restart or exit.
			return fmt.Errorf("consumer halted: %w", err)
		}

		// 4. Commit
		if err := c.reader.CommitMessages(ctx, msg); err != nil {
			log.Printf("Error committing offset: %v", err)
			// Don't die, just log. Next start will replay (Idempotency handles it).
		}
	}
}

func (c *TradeConsumer) processMessage(ctx context.Context, msg kafka.Message) error {
	// A. Headers
	var tenantID uuid.UUID
	var idempotencyKey string

	// Extract Headers (kafka-go headers)
	for _, h := range msg.Headers {
		if h.Key == "X-Tenant-ID" {
			// uuid parse
			if id, err := uuid.Parse(string(h.Value)); err == nil {
				tenantID = id
			}
		}
		if h.Key == "X-Idempotency-Key" {
			idempotencyKey = string(h.Value)
		}
	}
	
	// Fallback: Payload might have MatchID which IS key.
	// But TenantID is mandatory for Multitenancy validation.
	// If missing, we can't process safely unless payload has it.
	// Let's peek payload.

	// B. Deserialize
	var event CloudEvent
	if err := json.Unmarshal(msg.Value, &event); err != nil {
		log.Printf("JSON Error [OFFSET %d]: %v. Dropping.", msg.Offset, err)
		return nil // Commit (Poison Pill)
	}

	// Validate Type
	if event.Type != "market.match" {
		log.Printf("Unknown Event Type [OFFSET %d]: %s. Dropping.", msg.Offset, event.Type)
		return nil // Commit
	}
	
	data := event.Data

	// Tenant fallback (demo simplification: if header missing, maybe we assume 1 tenant or fail?)
	// User Req: "STRICT (tenant_id MUST be present in ALL queries)"
	// Assuming it comes in header. If strictly missing -> Poison Pill (Log & Error).
	if tenantID == uuid.Nil {
		log.Printf("Missing X-Tenant-ID [OFFSET %d]. Dropping.", msg.Offset)
		return nil 
	}
	
	// Idempotency Key: MatchID IS key. header is secondary check
	if idempotencyKey == "" {
		idempotencyKey = data.MatchID.String()
	}

	// C. Map to Command
	cmd := core.TradeCmd{
		TenantID:       tenantID,
		MatchID:        data.MatchID, // This is key
		Symbol:         data.Symbol,
		Price:          data.Price,
		Quantity:       data.Quantity,
		MakerUserID:    data.Maker.UserID,
		MakerOrderID:   data.Maker.OrderID,
		MakerSide:      data.Maker.Side,
		TakerUserID:    data.Taker.UserID,
		TakerOrderID:   data.Taker.OrderID,
		TakerSide:      data.Taker.Side,
	}

	// D. Execute in Store
	_, _, err := c.store.Execute(ctx, cmd)
	if err != nil {
		if errors.Is(err, core.ErrIdempotencyHit) {
			log.Printf("Idempotent Skip [OFFSET %d]: %s", msg.Offset, idempotencyKey)
			return nil // Success, Commit
		}
		if errors.Is(err, core.ErrAccountNotFound) || errors.Is(err, core.ErrInvalidAmount) {
			// Data consistency error (e.g. user deleted or bad math). 
			// Should we retry? No, it will fail forever. Poison Pill.
			log.Printf("Validation Error [OFFSET %d]: %v. Dropping.", msg.Offset, err)
			return nil // Commit
		}
		
		// ErrInsufficientFunds -> "PANIC (Fatal, invariant broken)" per spec.
		if errors.Is(err, core.ErrInsufficientFunds) {
			log.Fatalf("FATAL INVARIANT: Insufficient Locked Funds for Match %s. Manual intervention required.", idempotencyKey)
			// Panic/Fatal stops consumer. No commit.
		}

		// Transient error (DB connection, Lock timeout, etc)
		return err // Will trigger Retry in loop
	}

	log.Printf("Trade Settled [OFFSET %d]: %s", msg.Offset, idempotencyKey)
	return nil
}

// Data Structures

type CloudEvent struct {
	Type string          `json:"type"`
	Data ExecutionReport `json:"data"`
}

type ExecutionReport struct {
	MatchID  uuid.UUID `json:"match_id"`
	Symbol   string    `json:"symbol"`
	Price    string    `json:"price"`
	Quantity string    `json:"quantity"`
	Maker    SideInfo  `json:"maker"`
	Taker    SideInfo  `json:"taker"`
}

type SideInfo struct {
	UserID  uuid.UUID `json:"user_id"`
	OrderID uuid.UUID `json:"order_id"`
	Side    string    `json:"side"`
}
