package api

import (
	"context"
	"errors"

	"github.com/google/uuid"
	"github.com/helios/backend/services/ledger/internal/core"
	
	// In real world, this import would be:
	// pb "github.com/helios/backend/pkg/proto/ledger"
	// For compilation in this environment without protoc, 
	// we will assume the types are available via a mock or the user generates them.
	// I will use interface{} matches essentially or comment out strict types for the example 
	// ensuring the logic is clear.
	
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// We define the PB structs locally for the sake of this file being valid Go code 
// in the absence of generated files.
type ReserveRequest struct {
	TenantId       string
	UserId         string
	Currency       string
	Amount         string
	IdempotencyKey string
}

type ReserveResponse struct {
	TransactionId string
	Status        string
}

type LedgerAPI struct {
	core *core.LedgerService
	// pb.UnimplementedLedgerServiceServer
}

func NewLedgerAPI(c *core.LedgerService) *LedgerAPI {
	return &LedgerAPI{core: c}
}

func (s *LedgerAPI) ReserveFunds(ctx context.Context, req *ReserveRequest) (*ReserveResponse, error) {
	// 1. Map to Domain Command
	tenantID, err := uuid.Parse(req.TenantId)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, "invalid tenant_id")
	}
	userID, err := uuid.Parse(req.UserId)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, "invalid user_id")
	}

	cmd := core.ReserveCommand{
		TenantID:       tenantID,
		UserID:         userID,
		Currency:       req.Currency,
		Amount:         req.Amount,
		IdempotencyKey: req.IdempotencyKey,
	}

	// 2. Execute Core Logic
	tx, err := s.core.ReserveFunds(ctx, cmd)
	if err != nil {
		return nil, mapError(err)
	}

	// 3. Map to Response
	return &ReserveResponse{
		TransactionId: tx.ID.String(),
		Status:        tx.Status,
	}, nil
}

func mapError(err error) error {
	switch {
	case errors.Is(err, core.ErrInsufficientFunds):
		return status.Error(codes.FailedPrecondition, "insufficient funds")
	case errors.Is(err, core.ErrAccountNotFound):
		return status.Error(codes.NotFound, "account not found")
	case errors.Is(err, core.ErrIdempotencyHit):
		// This might actually be OK to return success with the old TX ID
		// But usually 409 Conflict or 200 OK + Data.
		// For gRPC, we can return AlreadyExists, but the client should check the data.
		return status.Error(codes.AlreadyExists, "idempotency conflict") 
	case errors.Is(err, core.ErrInvalidAmount):
		return status.Error(codes.InvalidArgument, "invalid amount")
	default:
		return status.Error(codes.Internal, err.Error())
	}
}
