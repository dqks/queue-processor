package worker

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"
)

type ProcessCallbacks[J any, R any] struct {
	ProcessTask       func(ctx context.Context, job J) R
	RetryCondition    func(res R) bool
	GetCanceledResult func(job J) R
	ProcessResult     func(res R)
}

type job[J any] struct {
	Attempt int
	Job     J
}

func New[J any, R any](
	ctx context.Context,
	jobs []J,
	workerCount int,
	processCbs ProcessCallbacks[J, R],
) {
	if len(jobs) == 0 || workerCount == 0 {
		return
	}

	jobChan := make(chan job[J], len(jobs))
	retryChan := make(chan job[J], len(jobs)*2)
	resultChan := make(chan R, len(jobs))
	retryClosed := false
	var processedJobs = 0
	var sentJobs atomic.Int64
	var wg sync.WaitGroup
	var mu sync.Mutex

	sendValue := func(value R) {
		resultChan <- value
	}

	sendRetry := func(value job[J]) {
		retryChan <- value
	}

	readTask := func() (job[J], bool) {
		select {
		case res, ok := <-retryChan:
			return res, ok
		case res, ok := <-jobChan:
			mu.Lock()
			if ctx.Err() != nil {
				if sentJobs.Load() == 0 {
					mu.Unlock()
					return *new(job[J]), false
				}
				if sentJobs.Load() == int64(processedJobs) && !retryClosed {
					retryClosed = true
					close(retryChan)
				}
				mu.Unlock()
				res, ok := <-retryChan
				return res, ok
			}
			sentJobs.Add(1)
			mu.Unlock()
			return res, ok
		case <-ctx.Done():
			// Если контекст отменяется и не отправлено ни одной работы
			if sentJobs.Load() == 0 {
				return *new(job[J]), false
			}
			mu.Lock()
			if sentJobs.Load() == int64(processedJobs) && !retryClosed {
				retryClosed = true
				close(retryChan)
			}
			mu.Unlock()
			res, ok := <-retryChan
			return res, ok
		}
	}

	for i := range len(jobs) {
		jobChan <- job[J]{
			Attempt: 1,
			Job:     jobs[i],
		}
	}

	processJobs := func(workerIndex int) {
		defer wg.Done()
		for {
			job, opened := readTask()

			if !opened {
				slog.Info(
					"Окончательное закрытие воркера",
				)
				return
			}

			if ctx.Err() != nil {
				slog.Info(
					"Воркер досрочно пытается закончить работу",
					slog.Int("worker_index", workerIndex),
					slog.Any("job", job.Job),
					slog.Any("attempt", job.Attempt),
				)
				sendValue(processCbs.GetCanceledResult(job.Job))
				continue
			}

			slog.Info(
				"Начало работы воркера",
				slog.Int("worker_index", workerIndex),
				slog.Any("job", job.Job),
				slog.Any("attempt", job.Attempt),
			)
			result := processCbs.ProcessTask(ctx, job.Job)

			if processCbs.RetryCondition(result) && job.Attempt < 3 {
				select {
				case <-time.After(1 * time.Second):
					if ctx.Err() != nil {
						// fmt.Println("ПОПАЛИ КУДА НАДО БЫЛО")
						slog.Info(
							"Воркер досрочно пытается закончить работу",
							slog.Int("worker_index", workerIndex),
							slog.Any("job", job.Job),
							slog.Any("attempt", job.Attempt),
						)
						sendValue(processCbs.GetCanceledResult(job.Job))
					} else {
						slog.Info(
							"Отправка работы в retry",
							slog.Int("worker_index", workerIndex),
							slog.Any("job", job.Job),
							slog.Any("attempt", job.Attempt),
						)
						job.Attempt += 1
						sendRetry(job)
					}
				case <-ctx.Done():
					// попасть сюда и проверить что failed
					// fmt.Println("ПРОМАХНУЛИСЬ")
					slog.Info(
						"Воркер досрочно пытается закончить работу",
						slog.Int("worker_index", workerIndex),
						slog.Any("job", job.Job),
						slog.Any("attempt", job.Attempt),
					)
					sendValue(processCbs.GetCanceledResult(job.Job))
				}
			} else {
				slog.Info(
					"Конец работы воркера",
					slog.Int("worker_index", workerIndex),
					slog.Any("job", job.Job),
					slog.Any("attempt", job.Attempt),
				)
				sendValue(result)
			}
		}
	}

	for i := range workerCount {
		wg.Add(1)
		go processJobs(i)
	}

	go func() {
		wg.Wait()
		close(resultChan)
		close(jobChan)
	}()

	for r := range resultChan {
		mu.Lock()
		processedJobs += 1
		if (processedJobs == len(jobs) && !retryClosed) ||
			(sentJobs.Load() == int64(processedJobs) && ctx.Err() != nil && !retryClosed) {
			retryClosed = true
			close(retryChan)
		}
		mu.Unlock()

		processCbs.ProcessResult(r)
	}
}
