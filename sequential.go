package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"
)

/*
 * MigrateWorker handles migrating models.
 */
type MigrateModelArgs struct {
	// UUID is a slice of UUIDs to migrate.
	UUID string `json:"uuid"`
}

func (MigrateModelArgs) Kind() string {
	return "migrate"
}

type ModelMigrateWorker struct {
	// An embedded WorkerDefaults sets up default methods to fulfill the rest of
	// the Worker interface:
	river.WorkerDefaults[MigrateModelArgs]
}

func (w *ModelMigrateWorker) Work(ctx context.Context, job *river.Job[MigrateModelArgs]) error {
	// Simulate migration has run, and it was successful?
	fmt.Println("Migrating model ", job.Args.UUID)
	time.Sleep(1 * time.Second)
	fmt.Println("Model ", job.Args.UUID, " migrated successfully")

	// Can record outputs like so:
	// river.RecordOutput(ctx, "Output from migrate step")
	// Output retrieved from result.Job.Output()

	client := river.ClientFromContext[pgx.Tx](ctx)

	fmt.Println("Inserting upgrade job")
	result, err := client.Insert(
		ctx,
		UpgradeModelArgs{
			UUID: job.Args.UUID,
		},
		&river.InsertOpts{
			Tags: []string{job.Args.UUID},
		},
	)

	// Result holds the attempts etc. So we'd have to write to DB here with status?
	if err != nil {
		log.Fatal("failed to insert upgrade job:", err)
	}

	fmt.Println("Inserted upgrade job with ID:", result.Job.ID)
	return nil
}

/*
 * UpgradeWorker handles upgrading models.
 */
type UpgradeModelArgs struct {
	// UUID is a slice of UUIDs to upgrade.
	UUID string `json:"uuid"`
}

func (UpgradeModelArgs) Kind() string {
	return "upgrade"
}

type UpgradeWorker struct {
	// An embedded WorkerDefaults sets up default methods to fulfill the rest of
	// the Worker interface:
	river.WorkerDefaults[UpgradeModelArgs]
}

func (w *UpgradeWorker) Work(ctx context.Context, job *river.Job[UpgradeModelArgs]) error {
	fmt.Println("Upgrading model ", job.Args.UUID)
	time.Sleep(1 * time.Second)
	fmt.Println("Model ", job.Args.UUID, " upgraded successfully")
	return nil
}

// sequential:
//   - Not aware of final job status here to know when the "workflow" has completed, bar checking for it's
//     completion separately and by it's specific "kind". Perhaps there is a better way?
//   - Could use tags to link jobs together in a workflow like this or just arg decoding.
//   - Feels a little "strung together" and wouldn't scale well for complex workflows with many steps and
//     branches. A proper workflow engine would be better suited for that.
//   - Requires Work() functions to be tightly coupled to other jobs.
func sequential(ctx context.Context, client *river.Client[pgx.Tx]) {
	fmt.Println("Inserting migrate job")
	result, err := client.Insert(
		ctx,
		MigrateModelArgs{
			UUID: "123e4567-e89b-12d3-a456-426614174000",
		},
		nil,
	)
	if err != nil {
		log.Fatal("failed to insert job:", err)
	}
	fmt.Println("Inserted migrate job with ID:", result.Job.ID)

	result.Job.Output()

	completedCh, cancel := client.Subscribe(river.EventKindJobCompleted)
	defer cancel()
	for ev := range completedCh {
		fmt.Println("Job completed.")
		// Instead of tags, could just check args too.
		if ev.Job.Kind == "upgrade" && ev.Job.Tags[0] == "123e4567-e89b-12d3-a456-426614174000" {
			fmt.Println("Upgrade job completed for initial job:", result.Job.ID)
			// Presumably at this point, we could mark the overall workflow as completed in our own tracking table.
			cancel()
		}
	}
}
