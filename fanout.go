package main

import (
	"context"
	"fmt"
	"log"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"
)

func fanInOutIn(ctx context.Context, client *river.Client[pgx.Tx]) {
	fmt.Println()
	fmt.Println("Starting workflow example...")

	workflowBuilder := NewWorkflowBuilder(client).
		WithName("example_workflow").
		Task("independent_task", PrintMessageArgs{"Task 1a."}). // No .After(), another root task.
		Task(
			"prepare_migrate",
			PrintMessageArgs{"Task 1: Preparing migration data."},
		).
		Task(
			"migrate_model1",
			PrintMessageArgs{"Task 2a: Migrating model 1."},
		).After("prepare_migrate").
		Task(
			"migrate_model2",
			PrintMessageArgs{"Task 2b: Migrating model 2."},
		).After("prepare_migrate").
		Task(
			"collate_results",
			PrintMessageArgs{"Task 3: Collating migration results."},
		).After("migrate_model1", "migrate_model2").
		Task("another_independent_task", PrintMessageArgs{"Task 1b."}) // Another root task.

	workflow := workflowBuilder.Build()
	if err := workflow.Run(ctx); err != nil {
		log.Fatalf("workflow failed: %v", err)
	}
}
