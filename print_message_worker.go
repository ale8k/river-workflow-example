package main

import (
	"context"
	"fmt"
	"time"

	"github.com/riverqueue/river"
)

type PrintMessageArgs struct {
	Message string `json:"message"`
}

func (PrintMessageArgs) Kind() string {
	return "message"
}

type PrintMessageWorker struct {
	// An embedded WorkerDefaults sets up default methods to fulfill the rest of
	// the Worker interface:
	river.WorkerDefaults[PrintMessageArgs]
}

func (w *PrintMessageWorker) Work(ctx context.Context, job *river.Job[PrintMessageArgs]) error {
	fmt.Println("Printing:", job.Args.Message)
	time.Sleep(2 * time.Second)
	return nil
}
