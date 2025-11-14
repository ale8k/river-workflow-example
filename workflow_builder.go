package main

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
)

// WorkflowMetadata stores workflow information in job metadata.
type WorkflowMetadata struct {
	WorkflowName  string   `json:"workflow_name"`
	TaskName      string   `json:"task_name"`
	Dependencies  []string `json:"dependencies"`
	IsWorkflowJob bool     `json:"is_workflow_job"`
}

// WorkflowTask represents a task in the workflow.
type WorkflowTask struct {
	Name         string
	JobArgs      river.JobArgs
	Dependencies []string
}

// WorkflowBuilder provides a fluent API for building workflows.
type WorkflowBuilder struct {
	client   *river.Client[pgx.Tx]
	tasks    map[string]*WorkflowTask
	name     string
	lastTask string
}

// NewWorkflowBuilder creates a new workflow builder.
func NewWorkflowBuilder(client *river.Client[pgx.Tx]) *WorkflowBuilder {
	return &WorkflowBuilder{
		client: client,
		tasks:  make(map[string]*WorkflowTask),
		name:   fmt.Sprintf("workflow_%d", time.Now().UnixNano()),
	}
}

// WithName sets the workflow name.
func (wb *WorkflowBuilder) WithName(name string) *WorkflowBuilder {
	wb.name = name
	return wb
}

// Task adds a new task to the workflow.
func (wb *WorkflowBuilder) Task(name string, jobArgs river.JobArgs) *WorkflowBuilder {
	wb.tasks[name] = &WorkflowTask{
		Name:         name,
		JobArgs:      jobArgs,
		Dependencies: []string{},
	}
	wb.lastTask = name
	return wb
}

// After adds dependencies to the most recently added task.
func (wb *WorkflowBuilder) After(dependencies ...string) *WorkflowBuilder {
	if wb.lastTask == "" {
		panic("No tasks to add dependencies to")
	}

	task, exists := wb.tasks[wb.lastTask]
	if !exists {
		panic("Last task not found in tasks map")
	}

	task.Dependencies = append(task.Dependencies, dependencies...)
	return wb
}

// Workflow represents a built workflow ready to be executed.
type Workflow struct {
	client *river.Client[pgx.Tx]
	tasks  map[string]*WorkflowTask
	name   string
}

// Build returns a built workflow to be run.
func (wb *WorkflowBuilder) Build() *Workflow {
	// TODO: Validate tasks and dependencies here, e.g. no cycles, all dependencies exist, etc.
	return &Workflow{
		client: wb.client,
		tasks:  wb.tasks,
		name:   wb.name,
	}
}

// Run executes a stateful workflow with crash recovery via pending jobs and metadata.
func (w *Workflow) Run(ctx context.Context) error {
	err := w.recoverWorkflow(ctx)
	if err != nil {
		fmt.Println("Failed to recover workflow", w.name+":", err)
	}

	rootTasks := w.findRootTasks()
	if len(rootTasks) == 0 {
		return fmt.Errorf("workflow has no root tasks")
	}
	coordinatorReady := make(chan struct{})
	go w.coordinateWorkflowStateful(ctx, coordinatorReady)
	<-coordinatorReady

	taskJobIDs := make(map[string]int64)
	for _, task := range w.tasks {
		jobID, err := w.insertTaskAsPending(ctx, task)
		if err != nil {
			return fmt.Errorf("failed to insert task %s: %w", task.Name, err)
		}
		taskJobIDs[task.Name] = jobID
		fmt.Println("Inserted pending task:", task.Name, "(ID:", jobID, ")")
	}

	for _, task := range rootTasks {
		jobID := taskJobIDs[task.Name]
		_, err := w.client.JobRetry(ctx, jobID)
		if err != nil {
			return fmt.Errorf("failed to activate root task %s: %w", task.Name, err)
		}
		fmt.Println("Activated root task:", task.Name, "(ID:", jobID, ")")
	}

	return nil
}

// findRootTasks finds tasks with no dependencies. This allows us
// to query for their completion, and then spawn dependent tasks.
func (w *Workflow) findRootTasks() []*WorkflowTask {
	var roots []*WorkflowTask
	for _, task := range w.tasks {
		if len(task.Dependencies) == 0 {
			roots = append(roots, task)
		}
	}
	return roots
}

// sanitizeTag ensures tags match River's regex requirements.
func sanitizeTag(tag string) string {
	reg := regexp.MustCompile(`[^a-zA-Z0-9_-]`)
	sanitized := reg.ReplaceAllString(tag, "_")

	if len(sanitized) < 3 {
		sanitized = "wf_" + sanitized
	}

	return sanitized
}

// insertTaskAsPending inserts a task as a pending job with workflow metadata.
func (w *Workflow) insertTaskAsPending(ctx context.Context, task *WorkflowTask) (int64, error) {
	workflowTag := sanitizeTag(w.name)
	taskTag := sanitizeTag(fmt.Sprintf("%s_%s", w.name, task.Name))

	metadata := WorkflowMetadata{
		WorkflowName:  w.name,
		TaskName:      task.Name,
		Dependencies:  task.Dependencies,
		IsWorkflowJob: true,
	}

	metadataBytes, err := json.Marshal(metadata)
	if err != nil {
		return 0, fmt.Errorf("failed to marshal metadata: %w", err)
	}

	job, err := w.client.Insert(ctx, task.JobArgs, &river.InsertOpts{
		Tags:     []string{workflowTag, taskTag},
		Metadata: metadataBytes,
		Pending:  true,
	})
	if err != nil {
		return 0, err
	}

	return job.Job.ID, nil
}

// recoverWorkflow recovers a workflow after crash by finding pending jobs and activating ready ones.
func (w *Workflow) recoverWorkflow(ctx context.Context) error {
	params := river.NewJobListParams().
		States(rivertype.JobStatePending).
		First(100)

	result, err := w.client.JobList(ctx, params)
	if err != nil {
		return fmt.Errorf("failed to list pending jobs: %w", err)
	}

	if len(result.Jobs) == 0 {
		fmt.Println("No pending jobs found for workflow", w.name)
		return nil
	}

	fmt.Println("Found", len(result.Jobs), "pending jobs for workflow", w.name+", checking dependencies...")

	for _, job := range result.Jobs {
		var metadata WorkflowMetadata
		if err := json.Unmarshal(job.Metadata, &metadata); err != nil {
			fmt.Println("Failed to unmarshal metadata for job", job.ID, ":", err)
			continue
		}

		if !metadata.IsWorkflowJob || metadata.WorkflowName != w.name {
			continue
		}

		ready, err := w.areDependenciesComplete(ctx, metadata.Dependencies)
		if err != nil {
			fmt.Println("Failed to check dependencies for task", metadata.TaskName+":", err)
			continue
		}

		if ready {
			_, err := w.client.JobRetry(ctx, job.ID)
			if err != nil {
				fmt.Println("Failed to activate pending job", metadata.TaskName+":", err)
				continue
			}
			fmt.Println("Recovered and activated task:", metadata.TaskName, "(ID:", job.ID, ")")
		} else {
			fmt.Println("Task", metadata.TaskName, "still waiting for dependencies:", metadata.Dependencies)
		}
	}

	return nil
}

// areDependenciesComplete checks if all dependencies for a task are complete.
func (w *Workflow) areDependenciesComplete(ctx context.Context, dependencies []string) (bool, error) {
	if len(dependencies) == 0 {
		return true, nil
	}

	params := river.NewJobListParams().
		States(rivertype.JobStateCompleted).
		First(1000)

	result, err := w.client.JobList(ctx, params)
	if err != nil {
		return false, err
	}

	completedTasks := make(map[string]bool)
	for _, job := range result.Jobs {
		var metadata WorkflowMetadata
		if err := json.Unmarshal(job.Metadata, &metadata); err != nil {
			continue
		}
		if metadata.IsWorkflowJob && metadata.WorkflowName == w.name {
			completedTasks[metadata.TaskName] = true
		}
	}

	for _, dep := range dependencies {
		if !completedTasks[dep] {
			return false, nil
		}
	}

	return true, nil
}

// coordinateWorkflowStateful coordinates workflow using job completion events and metadata.
func (w *Workflow) coordinateWorkflowStateful(ctx context.Context, coordinatorReady chan struct{}) {
	eventCh, cancel := w.client.Subscribe(river.EventKindJobCompleted)
	defer cancel()

	fmt.Println("Stateful workflow coordinator started for:", w.name)

	// TODO: Instead of closing here, insert a dummy/selfsignalling job
	// that will be received in eventCh. Then sync.Once the closing of the chan at
	// that point - this guarantees that the event loop is running before we proceed.
	close(coordinatorReady)

	for event := range eventCh {

		var metadata WorkflowMetadata
		if err := json.Unmarshal(event.Job.Metadata, &metadata); err != nil {
			continue
		}

		if !metadata.IsWorkflowJob || metadata.WorkflowName != w.name {
			continue
		}

		fmt.Println("Task completed:", metadata.TaskName)

		err := w.activateReadyTasks(ctx)
		if err != nil {
			fmt.Println("Failed to activate ready tasks:", err)
		}

		if w.isWorkflowComplete(ctx) {
			fmt.Println("Workflow", w.name, "completed!")
			return
		}
	}
}

// activateReadyTasks finds pending tasks whose dependencies are now complete and activates them.
func (w *Workflow) activateReadyTasks(ctx context.Context) error {
	params := river.NewJobListParams().
		States(rivertype.JobStatePending).
		First(100)

	result, err := w.client.JobList(ctx, params)
	if err != nil {
		return err
	}

	for _, job := range result.Jobs {
		var metadata WorkflowMetadata
		if err := json.Unmarshal(job.Metadata, &metadata); err != nil {
			continue
		}

		if !metadata.IsWorkflowJob || metadata.WorkflowName != w.name {
			continue
		}

		ready, err := w.areDependenciesComplete(ctx, metadata.Dependencies)
		if err != nil {
			fmt.Println("Failed to check dependencies for", metadata.TaskName+":", err)
			continue
		}

		if ready {
			_, err := w.client.JobRetry(ctx, job.ID)
			if err != nil {
				fmt.Println("Failed to activate task", metadata.TaskName+":", err)
				continue
			}
			fmt.Println("Activated ready task:", metadata.TaskName, "(ID:", job.ID, ")")
		}
	}

	return nil
}

// isWorkflowComplete checks if all tasks in the workflow are complete.
func (w *Workflow) isWorkflowComplete(ctx context.Context) bool {
	params := river.NewJobListParams().
		States(rivertype.JobStateCompleted).
		First(1000)

	result, err := w.client.JobList(ctx, params)
	if err != nil {
		return false
	}

	completedCount := 0
	for _, job := range result.Jobs {
		var metadata WorkflowMetadata
		if err := json.Unmarshal(job.Metadata, &metadata); err != nil {
			continue
		}
		if metadata.IsWorkflowJob && metadata.WorkflowName == w.name {
			completedCount++
		}
	}

	return completedCount == len(w.tasks)
}
