package core

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
)

// =============================================================================
// DOMAIN ERRORS
// =============================================================================

var (
	ErrInsufficientFunds = errors.New("insufficient funds")
	ErrAccountNotFound   = errors.New("account not found")
	ErrIdempotencyHit    = errors.New("idempotency conflict") // Not an error, but a signal
	ErrInvalidAmount     = errors.New("invalid amount")
)

// =============================================================================
// DOMAIN MODELS
// =============================================================================

type TransactionType string

const (
	TxTypeReserve    TransactionType = "RESERVE"
	TxTypeRelease    TransactionType = "RELEASE"
	TxTypeTrade      TransactionType = "TRADE"
	TxTypeDeposit    TransactionType = "DEPOSIT"
	TxTypeWithdrawal TransactionType = "WITHDRAW"
)

type Account struct {
	TenantID uuid.UUID
	ID       uuid.UUID
	UserID   uuid.UUID
	Currency string
	Type     string // 'AVL', 'LCK'
}

type Balance struct {
	TenantID  uuid.UUID
	AccountID uuid.UUID
	Amount    string // Using String for BigInt safety in transfer
	Version   int64
}

type Transaction struct {
	TenantID       uuid.UUID
	ID             uuid.UUID
	IdempotencyKey string
	Type           TransactionType
	Status         string
	Metadata       map[string]interface{}
	CreatedAt      time.Time
}

type Entry struct {
	TenantID      uuid.UUID
	TransactionID uuid.UUID
	AccountID     uuid.UUID
	Amount        string // Signed string
	Sequence      int64
}

// =============================================================================
// DTOs (Commands)
// =============================================================================

type ReserveCommand struct {
	TenantID       uuid.UUID
	UserID         uuid.UUID
	Currency       string
	Amount         string
	IdempotencyKey string
}

type CreateAccountCommand struct {
	TenantID uuid.UUID
	UserID   uuid.UUID
	Currency string
	Type     string // 'AVL', 'LCK'
}

type TradeCmd struct {
	TenantID       uuid.UUID
	MatchID        uuid.UUID // Used as IdempotencyKey
	Symbol         string
	Price          string
	Quantity       string
	MakerUserID    uuid.UUID
	MakerOrderID   uuid.UUID
	MakerSide      string // "BUY" or "SELL"
	TakerUserID    uuid.UUID
	TakerOrderID   uuid.UUID
	TakerSide      string // "BUY" or "SELL"
}

// =============================================================================
// DOMAIN COMMANDS (Sealed Interface)
// =============================================================================

type DomainCommand interface {
	isDomainCommand()
}

func (ReserveCommand) isDomainCommand() {}
func (CreateAccountCommand) isDomainCommand() {} 
func (TradeCmd) isDomainCommand() {} 
// Add others as needed (Release, Trade, Deposit)

// =============================================================================
// INTERFACE
// =============================================================================

type LedgerStore interface {
	// Execute runs the command atomically with strict locking and validation.
	Execute(ctx context.Context, cmd DomainCommand) (*Transaction, []*Entry, error)
	
	// Helpers for Read-Side or Setup (can remain separate or use cmd)
	GetAccount(ctx context.Context, tenantID, userID uuid.UUID, currency, accType string) (*Account, error)
	
	// CreateAccount inserts account and initial balance (Could be a command too)
	CreateAccount(ctx context.Context, acc *Account) error
	CreateBalance(ctx context.Context, bal *Balance) error
}
