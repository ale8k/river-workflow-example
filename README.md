# River Workflows PoC

Exploring workflow orchestration patterns using [River](https://riverqueue.com/) as an alternative to River Pro's workflow features.

## Two Approaches Compared

Both approachs can be run and seen with `go run .` and replacing the example func at the end of `main.go`.

### 1. Sequential River Pattern (`sequential.go`)

Jobs manually spawn their dependent jobs:

```go
func (w *MigrateWorker) Work(ctx context.Context, job *river.Job[MigrateModelArgs]) error {
    // Do the actual migration work
    fmt.Println("Migrating model", job.Args.UUID)
    time.Sleep(1 * time.Second)
    
    // Manually spawn the next job in the sequence
    client := river.ClientFromContext[pgx.Tx](ctx)
    _, err := client.Insert(ctx, UpgradeModelArgs{
        UUID: job.Args.UUID,
    }, &river.InsertOpts{
        Tags: []string{job.Args.UUID},
    })
    
    return err
}
```

**Pros:**
- Simple and native to River
- No additional coordination overhead
- Easy to understand job flow

**Cons:**
- Workers tightly coupled to workflow logic
- Hard to visualise complex workflows
- Only practical for sequential patterns
- Duplicate job spawning on retries without state management

### 2. Workflow Builder Pattern (`workflow_builder.go`)

Declarative DAG definition with automatic coordination:

```go
// Define the workflow structure
workflow := NewWorkflowBuilder(client).
    WithName("migration_workflow").
    Task("prepare", PrepArgs{Data: "initial"}).
    Task("migrate_batch1", MigrateArgs{Batch: 1}).After("prepare").
    Task("migrate_batch2", MigrateArgs{Batch: 2}).After("prepare").
    Task("finalise", FinaliseArgs{}).After("migrate_batch1", "migrate_batch2").
    Build()

// Execute it
workflow.Run(ctx)
```

**Pros:**
- Clear, declarative workflow structure
- Supports any DAG pattern (fan-out, fan-in, complex)
- Workers stay focused on their core logic
- Easy to visualise and maintain

**Cons:**
- More complex implementation
- In-memory state lost on service crash
- Requires event-driven coordination
- Race conditions possible


### TODOs to get a feasible workflow builder & stateful co-ordination

- [ ] **Workflow persistence**: Store workflow state in database
- [ ] **Recovery logic**: Resume workflows after service restart
- [ ] **Better error handling**: Workflow-level failure recovery (maybe not actually?)


## Key Learnings

1. **River is powerful** for job processing but lacks workflow orchestration
2. **Builder pattern** provides excellent workflow definition ergonomics
3. **Event-driven coordination** works but needs careful state management (that is, sequential jobs must fully complete before launching the next job, but there's always the chance we could crash at the end of Job A and before the start of Job B)
4. **Persistence is essential** for production workflow systems
5. **Simple patterns** might not need complex workflow engines