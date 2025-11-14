package main

import (
	"context"
	"fmt"
	"log"
	"regexp"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"
)

// This workflow package is an example way of running workflows with
// river utilising river's subscriptions.
//
// Some todo items would be:
// - It is currently stateless bar previous tasks. To handle crash fail modes
//   we would require a workflow state table so that it may continue running.
//	 And the "run" method would need placing in it's own river worker.
//	 Or we store it with river's metadata (and then we don't need any additional tables).
// - It needs to validate the dependencies are not cyclic on build.
// - In the Run(), it could return a WorkflowTracker which can .Wait() and aggregage jobs .Outputs
// - I/O between jobs - but I'd say this isn't strictly necessary as we have the DB.
// - Expose individual job retries, and then map this to a stateful variant so it is aware of each task
//	 in the workflow and where it is up to.
//
// Overall effort: 2/3 days.
//
// River provides a nice testing lib for checking job states, and we could create a wrapper
// to verify workflows.

// WorkflowTask represents a task in the workflow
type WorkflowTask struct {
	Name         string
	JobArgs      river.JobArgs
	Dependencies []string
}

// WorkflowBuilder provides a fluent API for building workflows
type WorkflowBuilder struct {
	client   *river.Client[pgx.Tx]
	tasks    map[string]*WorkflowTask
	name     string
	lastTask string // Track the most recently added task name
}

// NewWorkflowBuilder creates a new workflow builder
func NewWorkflowBuilder(client *river.Client[pgx.Tx]) *WorkflowBuilder {
	return &WorkflowBuilder{
		client: client,
		tasks:  make(map[string]*WorkflowTask),
		name:   fmt.Sprintf("workflow_%d", time.Now().UnixNano()),
	}
}

// WithName sets the workflow name
func (wb *WorkflowBuilder) WithName(name string) *WorkflowBuilder {
	wb.name = name
	return wb
}

// Task adds a new task to the workflow
func (wb *WorkflowBuilder) Task(name string, jobArgs river.JobArgs) *WorkflowBuilder {
	wb.tasks[name] = &WorkflowTask{
		Name:         name,
		JobArgs:      jobArgs,
		Dependencies: []string{},
	}
	wb.lastTask = name // Track the most recently added task
	return wb
}

// After adds dependencies to the most recently added task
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

// Run executes a worklow.
func (w *Workflow) Run(ctx context.Context) error {
	rootTasks := w.findRootTasks()
	if len(rootTasks) == 0 {
		return fmt.Errorf("workflow has no root tasks")
	}

	// Create initial spawned tasks map with root tasks
	initialSpawnedTasks := make(map[string]bool)
	for _, task := range rootTasks {
		initialSpawnedTasks[task.Name] = true
	}

	go w.coordinateWorkflow(ctx, initialSpawnedTasks)

	// TODO: Make channel, for now, small delay to ensure coordinator is listening
	time.Sleep(100 * time.Millisecond)

	fmt.Printf("Found %d root tasks to start with\n", len(rootTasks))

	// Insert root tasks
	for _, task := range rootTasks {
		workflowTag := sanitizeTag(w.name)
		taskTag := sanitizeTag(fmt.Sprintf("%s_%s", w.name, task.Name))

		// TODO: Expose insert options to "task" method?
		_, err := w.client.Insert(ctx, task.JobArgs, &river.InsertOpts{
			Tags: []string{workflowTag, taskTag},
		})
		if err != nil {
			return fmt.Errorf("failed to insert root task %s: %w", task.Name, err)
		}
		fmt.Printf("Started root task: %s\n", task.Name)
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

// coordinateWorkflow is a simple listener which listens for job completions and spawns dependent tasks.
// It utilisess rivers build in client.Subscribe method to determine job completions
// and checks if a dependent task belongs to the workflow via river tag.
//
// After which it has an internal memory map of tasks and tasks define their
// dependents. This obviously needs moving to persistence to implement recovery.
func (w *Workflow) coordinateWorkflow(ctx context.Context, initialSpawnedTasks map[string]bool) {
	completedTasks := make(map[string]bool)
	spawnedTasks := make(map[string]bool)

	// Initialise with root tasks that were already spawned,
	// if we don't do this we may re-spawn them.
	for taskName := range initialSpawnedTasks {
		spawnedTasks[taskName] = true
	}

	eventCh, cancel := w.client.Subscribe(river.EventKindJobCompleted)
	defer cancel()

	fmt.Println("Workflow coordinator started for: ", w.name)

	for event := range eventCh {
		// Check if this job belongs to our workflow by looking for workflow-specific tags
		workflowTag := sanitizeTag(w.name)
		var completedTaskName string
		belongsToWorkflow := false

		for _, tag := range event.Job.Tags {
			if tag == workflowTag {
				belongsToWorkflow = true
			}
			// Extract task name from tag (format: workflowname_taskname)
			if len(tag) > len(workflowTag)+1 && tag[:len(workflowTag)+1] == workflowTag+"_" {
				completedTaskName = tag[len(workflowTag)+1:]
			}
		}

		// Also check if any of our task names match (fallback)
		if !belongsToWorkflow {
			for taskName := range w.tasks {
				expectedTag := sanitizeTag(fmt.Sprintf("%s_%s", w.name, taskName))
				for _, tag := range event.Job.Tags {
					if tag == expectedTag {
						belongsToWorkflow = true
						completedTaskName = taskName
						break
					}
				}
				if belongsToWorkflow {
					break
				}
			}
		}

		if !belongsToWorkflow {
			fmt.Printf("job doesn't belong to workflow %s, skipping\n", w.name)
			continue
		}

		if completedTaskName == "" {
			fmt.Printf("could not determine task name from completed job tags: %v\n", event.Job.Tags)
			continue
		}

		completedTasks[completedTaskName] = true

		// Check which tasks are now ready to run.
		readyTasks := w.findReadyTasks(completedTasks, spawnedTasks)

		for _, task := range readyTasks {

			workflowTag := sanitizeTag(w.name)
			taskTag := sanitizeTag(fmt.Sprintf("%s_%s", w.name, task.Name))

			// TODO: Expose insert options to "task" method?
			_, err := w.client.Insert(ctx, task.JobArgs, &river.InsertOpts{
				Tags: []string{workflowTag, taskTag},
			})
			if err != nil {
				log.Printf("Failed to insert dependent task %s: %v", task.Name, err)
				continue
			}

			fmt.Printf("Started dependent task: %s\n", task.Name)
			spawnedTasks[task.Name] = true // Mark as spawned to avoid duplicates
		}

		// Check if workflow is complete (all tasks completed, not just spawned)
		if len(completedTasks) == len(w.tasks) {
			// TODO: Actually wait for all tasks to be in a completed state (subscription)
			fmt.Printf("Workflow %s completed!\n", w.name)
			return
		}
	}
}

// findReadyTasks finds tasks whose dependencies are all completed.
func (w *Workflow) findReadyTasks(completedTasks map[string]bool, spawnedTasks map[string]bool) []*WorkflowTask {
	var ready []*WorkflowTask

	for _, task := range w.tasks {
		// Skip already completed or spawned tasks.
		if completedTasks[task.Name] || spawnedTasks[task.Name] {
			continue
		}

		allDepsCompleted := true
		for _, dep := range task.Dependencies {
			if !completedTasks[dep] {
				allDepsCompleted = false
				break
			}
		}

		if allDepsCompleted {
			ready = append(ready, task)
		}
	}

	return ready
}

// sanitizeTag ensures tags match River's regex requirements
func sanitizeTag(tag string) string {
	// Alex river tags must match: ^[a-zA-Z0-9_-]+$
	reg := regexp.MustCompile(`[^a-zA-Z0-9_-]`)
	sanitized := reg.ReplaceAllString(tag, "_")

	// Idk better way to ensure minimum length
	if len(sanitized) < 3 {
		sanitized = "wf_" + sanitized
	}

	return sanitized
}
