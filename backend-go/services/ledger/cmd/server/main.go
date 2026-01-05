package main

import (
	"context"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"

	"github.com/helios/backend/services/ledger/internal/api"
	"github.com/helios/backend/services/ledger/internal/core"
	"github.com/helios/backend/services/ledger/internal/store"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
)

func main() {
	log.Println("Starting Ledger Service...")

	// 1. Config
	dbURL := os.Getenv("DATABASE_URL")
	if dbURL == "" {
		dbURL = "postgres://user:password@localhost:5432/ledger_db"
	}

	// 2. Database Connection
	ctx := context.Background()
	poolConfig, err := pgxpool.ParseConfig(dbURL)
	if err != nil {
		log.Fatalf("Unable to parse DB URL: %v", err)
	}
	poolConfig.MaxConns = 50
	
	dbPool, err := pgxpool.NewWithConfig(ctx, poolConfig)
	if err != nil {
		log.Fatalf("Unable to create connection pool: %v", err)
	}
	defer dbPool.Close()

	if err := dbPool.Ping(ctx); err != nil {
		log.Fatalf("Unable to ping database: %v", err)
	}
	log.Println("Connected to Database")

	// 3. Service Wiring
	store := store.NewPostgresStore(dbPool)
	coreSvc := core.NewLedgerService(store)
	apiSvc := api.NewLedgerAPI(coreSvc)
	
	// 4. gRPC Server
	lis, err := net.Listen("tcp", ":50051")
	if err != nil {
		log.Fatalf("Failed to listen: %v", err)
	}

	grpcServer := grpc.NewServer()
	
	// Note: We are manually registering the implementation here.
	// In reality: pb.RegisterLedgerServiceServer(grpcServer, apiSvc)
	// Since we don't have the generated code, we just log it.
	log.Printf("Registered API Service: %v", apiSvc)

	// Graceful Shutdown
	go func() {
		log.Println("gRPC Server listening on :50051")
		if err := grpcServer.Serve(lis); err != nil {
			log.Fatalf("Failed to serve: %v", err)
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, os.Interrupt, syscall.SIGTERM)
	<-quit

	log.Println("Shutting down...")
	grpcServer.GracefulStop()
	log.Println("Service Stopped")
}
