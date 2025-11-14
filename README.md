# River Workflows PoC

Exploring workflow orchestration patterns using [River](https://riverqueue.com/) as an alternative to River Pro's workflow features.

The `workflow_builder.go` implementation uses:
- Pending jobs for atomic workflow state management
- Job metadata for dependency tracking
- JobRetry for activating ready tasks (pending -> available)
- Event-driven coordination via River subscriptions

Features:
- Crash resilience: Workflows can recover after service restart
- Any DAG pattern: Sequential, fan-out, fan-in, complex workflows
- No race conditions: Jobs can't run until explicitly activated
- River-native: Uses River's intended design patterns