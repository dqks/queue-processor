package main

import (
	"context"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"os/signal"
	"queue-processor/task"
	"queue-processor/worker"
	"syscall"
	"time"
)

type Result struct {
	Status string
	JobID  int
}

func resultProcess(result Result) {
	fmt.Println(result)
}

func main() {
	slogHandler := slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	})
	logger := slog.New(slogHandler)
	slog.SetDefault(logger)

	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
		syscall.SIGINT,
	)
	defer stop()

	tasks := task.NewList(20, rand.IntN(3-1+1)+1)
	worker.New(
		ctx,
		tasks,
		3,
		worker.ProcessCallbacks[task.Task, Result]{
			ProcessTask: func(ctx context.Context, job task.Task) Result {
				select {
				case <-ctx.Done():
					return Result{
						JobID:  job.ID,
						Status: "canceled",
					}
				case <-time.After(time.Duration(job.Wait) * time.Second):
					// Проверка, потому что обе ветки могут быть готовы одновременно
					// И может выбраться именно эта ветка
					if ctx.Err() != nil {
						return Result{
							JobID:  job.ID,
							Status: "canceled",
						}
					} else {
						status := [2]string{"failed", "completed"}
						result := Result{
							JobID:  job.ID,
							Status: status[rand.IntN(2)],
						}
						return result
					}
				}
			},
			RetryCondition: func(res Result) bool {
				return res.Status == "failed"
			},
			GetCanceledResult: func(job task.Task) Result {
				return Result{
					JobID:  job.ID,
					Status: "canceled",
				}
			},
			ProcessResult: resultProcess,
		},
	)
}
