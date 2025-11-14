package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivermigrate"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"
)

func main() {
	ctx := context.Background()
	pgC, driver, dbpool := setupRiverDriver(ctx)
	defer func() { _ = pgC.Terminate(ctx) }()
	defer dbpool.Close()

	// Setup workers.
	workers := river.NewWorkers()
	// Sort worker example.
	river.AddWorker(workers, &SortWorker{})
	// Sequential migrate workers.
	river.AddWorker(workers, &ModelMigrateWorker{})
	river.AddWorker(workers, &UpgradeWorker{})
	river.AddWorker(workers, &PrintMessageWorker{})

	client, err := river.NewClient(
		driver,
		&river.Config{
			Queues: map[string]river.QueueConfig{
				river.QueueDefault: {MaxWorkers: 67},
			},
			Workers: workers,
		},
	)
	if err != nil {
		log.Fatalf("failed to create river client: %v", err)
	}

	if err := client.Start(ctx); err != nil {
		log.Fatalf("failed to start river client: %v", err)
	}

	defer func() {
		if err := client.Stop(ctx); err != nil {
			fmt.Println("failed to stop river client:", err)
		}
		fmt.Println("River client stopped")
	}()

	// Subscriptions maybe a way to do this?
	// evCh, _ := client.Subscribe(river.EventKindJobCompleted)
	// completed := <- evCh
	// completed.Job.Tags

	// Run workflow example
	fanout(ctx, client)

	// Wait for workflow to complete
	time.Sleep(20 * time.Second)

}

func setupRiverDriver(ctx context.Context) (*postgres.PostgresContainer, *riverpgxv5.Driver, *pgxpool.Pool) {
	// Use new testcontainers API
	pgC, err := postgres.Run(ctx,
		"postgres:15-alpine",
		postgres.WithDatabase("testdb"),
		postgres.WithUsername("testuser"),
		postgres.WithPassword("testpass"),
		testcontainers.WithWaitStrategy(
			wait.ForLog("database system is ready to accept connections").
				WithOccurrence(2).
				WithStartupTimeout(30*time.Second),
		),
	)
	if err != nil {
		log.Fatalf("failed to start container: %v", err)
	}

	// Could have proper wait but it's just a PoC.
	time.Sleep(2 * time.Second)

	connStr, err := pgC.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		log.Fatalf("failed to get conn string: %v", err)
	}
	fmt.Println("DB URL:", connStr)

	dbpool, err := pgxpool.New(ctx, connStr)
	if err != nil {
		log.Fatalf("failed to create pool: %v", err)
	}

	if err := dbpool.Ping(ctx); err != nil {
		log.Fatalf("failed to ping db: %v", err)
	}
	fmt.Println("Connected to the database")

	// 3. Run River migrations
	driver := riverpgxv5.New(dbpool)
	migrator, err := rivermigrate.New(driver, nil)
	if err != nil {
		log.Fatalf("failed to create migrator: %v", err)
	}

	if _, err := migrator.Migrate(ctx, rivermigrate.DirectionUp, nil); err != nil {
		log.Fatalf("migration error: %v", err)
	}
	fmt.Println("River migrations applied")

	return pgC, driver, dbpool
}
