package worker_test

import (
	"context"
	"fmt"
	"math/rand/v2"
	"queue-processor/worker"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

type Job struct {
	ID int
}

type Result struct {
	Status string
	JobID  int
}

type JobWithAttempts struct {
	ID      int
	Attempt *atomic.Int64
}

type ResultWithAttempts struct {
	Status  string
	JobID   int
	Attempt int
}

type ActualValues struct {
	processTaskCallCount   *atomic.Int64
	retryConditionCount    *atomic.Int64
	getCanceledResultCount *atomic.Int64
	resultCbCallCount      int
}

type WantValues struct {
	processTaskCallCount   int
	retryConditionCount    int
	getCanceledResultCount int
	resultCbCallCount      int
}

func NewJobList(n int) []Job {
	j := make([]Job, 0, n)
	for i := 1; i <= n; i++ {
		j = append(j, Job{
			ID: i,
		})
	}
	return j
}

func checkCbCounts(
	t *testing.T,
	actualValues ActualValues,
	wantValues WantValues,
) {
	t.Helper()
	if wantValues.processTaskCallCount != int(actualValues.processTaskCallCount.Load()) {
		t.Errorf(
			"expected process task count to be %d but got %d",
			wantValues.processTaskCallCount,
			actualValues.processTaskCallCount.Load(),
		)
	}

	if int(actualValues.retryConditionCount.Load()) != wantValues.retryConditionCount {
		t.Errorf(
			"expected retry condition cb count to be %d but got %d",
			wantValues.retryConditionCount,
			actualValues.retryConditionCount.Load(),
		)
	}

	if int(actualValues.getCanceledResultCount.Load()) != wantValues.getCanceledResultCount {
		t.Errorf(
			"expected get canceled result cb count to be %d but got %d",
			wantValues.getCanceledResultCount,
			actualValues.getCanceledResultCount.Load(),
		)
	}

	if actualValues.resultCbCallCount != wantValues.resultCbCallCount {
		t.Errorf(
			"expected result cb count to be %d but got %d",
			wantValues.resultCbCallCount,
			actualValues.resultCbCallCount,
		)
	}
}

func TestNewSuccessful(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name                       string
		jobs                       []Job
		workersCount               int
		cancel                     bool
		wantProcessTaskCallCount   int
		wantResultCbCallCount      int
		wantRetryConditionCount    int
		wantGetCanceledResultCount int
	}{
		{
			name:                       "success three workers",
			jobs:                       NewJobList(20),
			workersCount:               3,
			wantProcessTaskCallCount:   20,
			wantResultCbCallCount:      20,
			wantRetryConditionCount:    20,
			wantGetCanceledResultCount: 0,
		},
		{
			name:                       "success one worker",
			jobs:                       NewJobList(20),
			workersCount:               1,
			wantProcessTaskCallCount:   20,
			wantResultCbCallCount:      20,
			wantRetryConditionCount:    20,
			wantGetCanceledResultCount: 0,
		},
		{
			name:                       "success more workers than tasks",
			jobs:                       NewJobList(5),
			workersCount:               10,
			wantProcessTaskCallCount:   5,
			wantResultCbCallCount:      5,
			wantRetryConditionCount:    5,
			wantGetCanceledResultCount: 0,
		},
		{
			name:                       "canceled",
			jobs:                       NewJobList(20),
			cancel:                     true,
			workersCount:               3,
			wantProcessTaskCallCount:   0,
			wantResultCbCallCount:      0,
			wantRetryConditionCount:    0,
			wantGetCanceledResultCount: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()

				if tt.cancel {
					cancel()
				}

				var processTaskCount atomic.Int64
				var retryConditionCount atomic.Int64
				var getCanceledResultCount atomic.Int64
				resultCbCallCount := 0

				resultSlice := make([]Result, 0, len(tt.jobs))

				done := make(chan struct{})

				go func() {
					worker.New(
						ctx,
						tt.jobs,
						tt.workersCount,
						worker.ProcessCallbacks[Job, Result]{
							ProcessTask: func(ctx context.Context, job Job) Result {
								processTaskCount.Add(1)
								return Result{Status: "completed", JobID: job.ID}
							},
							RetryCondition: func(res Result) bool {
								retryConditionCount.Add(1)
								return false
							},
							GetCanceledResult: func(job Job) Result {
								getCanceledResultCount.Add(1)
								return Result{Status: "canceled", JobID: job.ID}
							},
							ProcessResult: func(r Result) {
								resultCbCallCount += 1
								resultSlice = append(resultSlice, r)
							},
						},
					)
					close(done)
				}()

				select {
				case <-done:
				case <-time.After(60 * time.Second):
					t.Fatalf("function didn't finish in 60 seconds")
				}

				checkCbCounts(
					t,
					ActualValues{
						processTaskCallCount:   &processTaskCount,
						retryConditionCount:    &retryConditionCount,
						getCanceledResultCount: &getCanceledResultCount,
						resultCbCallCount:      resultCbCallCount,
					},
					WantValues{
						processTaskCallCount:   tt.wantProcessTaskCallCount,
						retryConditionCount:    tt.wantRetryConditionCount,
						getCanceledResultCount: tt.wantGetCanceledResultCount,
						resultCbCallCount:      tt.wantResultCbCallCount,
					},
				)

				for _, r := range resultSlice {
					if r.Status != "completed" {
						t.Errorf(
							"expected status of result to be %s but got %s",
							"completed",
							r.Status,
						)
					}
				}

				resultMap := map[int]int{}
				for _, r := range resultSlice {
					resultMap[r.JobID] = resultMap[r.JobID] + 1
				}

				taskMap := map[int]int{}
				if !tt.cancel {
					for _, t := range tt.jobs {
						taskMap[t.ID] = taskMap[t.ID] + 1
					}
				}

				if !reflect.DeepEqual(resultMap, taskMap) {
					t.Errorf(
						"expected result's ids to be %v\n but got %v",
						taskMap,
						resultMap,
					)
				}
			})
		})
	}
}

func TestNewZeroJobs(t *testing.T) {
	ctx := context.Background()
	jobs := make([]int, 0)

	var processTaskCount atomic.Int64
	var retryConditionCount atomic.Int64
	var getCanceledResultCount atomic.Int64
	resultCbCallCount := 0

	done := make(chan struct{})
	go func() {
		worker.New(ctx, jobs, 3, worker.ProcessCallbacks[int, int]{
			ProcessTask: func(ctx context.Context, job int) int {
				processTaskCount.Add(1)
				return job
			},
			RetryCondition: func(res int) bool {
				retryConditionCount.Add(1)
				return false
			},
			GetCanceledResult: func(job int) int {
				getCanceledResultCount.Add(1)
				return job
			},
			ProcessResult: func(r int) {
				resultCbCallCount += 1
			},
		})
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatalf("function didn't finish in 3 seconds")
	}

	checkCbCounts(
		t,
		ActualValues{
			processTaskCallCount:   &processTaskCount,
			retryConditionCount:    &retryConditionCount,
			getCanceledResultCount: &getCanceledResultCount,
			resultCbCallCount:      resultCbCallCount,
		},
		WantValues{
			processTaskCallCount:   0,
			retryConditionCount:    0,
			getCanceledResultCount: 0,
			resultCbCallCount:      0,
		},
	)

}

func TestNewZeroWorkers(t *testing.T) {
	ctx := context.Background()
	jobs := []int{1, 2, 3, 4, 5}

	var processTaskCount atomic.Int64
	var retryConditionCount atomic.Int64
	var getCanceledResultCount atomic.Int64
	resultCbCallCount := 0

	done := make(chan struct{})
	go func() {
		worker.New(ctx, jobs, 0, worker.ProcessCallbacks[int, int]{
			ProcessTask: func(ctx context.Context, job int) int {
				processTaskCount.Add(1)
				return job
			},
			RetryCondition: func(res int) bool {
				retryConditionCount.Add(1)
				return false
			},
			GetCanceledResult: func(job int) int {
				getCanceledResultCount.Add(1)
				return job
			},
			ProcessResult: func(r int) {
				resultCbCallCount += 1
			},
		})
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatalf("function didn't finish in 3 seconds")
	}

	checkCbCounts(
		t,
		ActualValues{
			processTaskCallCount:   &processTaskCount,
			retryConditionCount:    &retryConditionCount,
			getCanceledResultCount: &getCanceledResultCount,
			resultCbCallCount:      resultCbCallCount,
		},
		WantValues{
			processTaskCallCount:   0,
			retryConditionCount:    0,
			getCanceledResultCount: 0,
			resultCbCallCount:      0,
		},
	)
}

func TestNewWithFailedWithRecover(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name                       string
		tasks                      []Job
		workersCount               int
		attemptsToSuccess          int
		wantProcessTaskCallCount   int
		wantResultCbCallCount      int
		wantRetryConditionCount    int
		wantGetCanceledResultCount int
	}{
		{
			name:                       "success three workers no success retries",
			tasks:                      NewJobList(20),
			workersCount:               3,
			attemptsToSuccess:          4,
			wantProcessTaskCallCount:   40,
			wantResultCbCallCount:      20,
			wantRetryConditionCount:    40,
			wantGetCanceledResultCount: 0,
		},
		{
			name:                       "success one worker no success retries",
			tasks:                      NewJobList(20),
			workersCount:               1,
			attemptsToSuccess:          4,
			wantProcessTaskCallCount:   40,
			wantResultCbCallCount:      20,
			wantRetryConditionCount:    40,
			wantGetCanceledResultCount: 0,
		},
		{
			name:                       "more workers than tasks no success retries",
			tasks:                      NewJobList(5),
			workersCount:               10,
			attemptsToSuccess:          4,
			wantProcessTaskCallCount:   11,
			wantResultCbCallCount:      5,
			wantRetryConditionCount:    11,
			wantGetCanceledResultCount: 0,
		},
		{
			name:                       "success success retries after second retry",
			tasks:                      NewJobList(20),
			workersCount:               3,
			attemptsToSuccess:          2,
			wantProcessTaskCallCount:   30,
			wantResultCbCallCount:      20,
			wantRetryConditionCount:    30,
			wantGetCanceledResultCount: 0,
		},
		{
			name:                       "success success retries after third retry",
			tasks:                      NewJobList(20),
			workersCount:               3,
			attemptsToSuccess:          3,
			wantProcessTaskCallCount:   40,
			wantResultCbCallCount:      20,
			wantRetryConditionCount:    40,
			wantGetCanceledResultCount: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := context.Background()

				jobs := make([]JobWithAttempts, 0, len(tt.tasks))

				for i := range tt.tasks {
					jobs = append(jobs, JobWithAttempts{
						ID:      tt.tasks[i].ID,
						Attempt: &atomic.Int64{},
					})
				}

				var processTaskCount atomic.Int64
				var retryConditionCount atomic.Int64
				var getCanceledResultCount atomic.Int64
				resultCbCallCount := 0

				resultSlice := make([]ResultWithAttempts, 0, len(tt.tasks))

				done := make(chan struct{})

				go func() {
					worker.New(
						ctx,
						jobs,
						tt.workersCount,
						worker.ProcessCallbacks[JobWithAttempts, ResultWithAttempts]{
							ProcessTask: func(ctx context.Context, job JobWithAttempts) ResultWithAttempts {
								processTaskCount.Add(1)
								job.Attempt.Add(1)
								if job.ID%2 == 0 || tt.attemptsToSuccess == int(job.Attempt.Load()) {
									return ResultWithAttempts{
										Status:  "completed",
										JobID:   job.ID,
										Attempt: int(job.Attempt.Load()),
									}
								} else {
									return ResultWithAttempts{
										Status:  "failed",
										JobID:   job.ID,
										Attempt: int(job.Attempt.Load()),
									}
								}
							},
							RetryCondition: func(res ResultWithAttempts) bool {
								retryConditionCount.Add(1)
								return res.Status == "failed"
							},
							GetCanceledResult: func(job JobWithAttempts) ResultWithAttempts {
								getCanceledResultCount.Add(1)
								return ResultWithAttempts{
									Status:  "canceled",
									JobID:   job.ID,
									Attempt: int(job.Attempt.Load()),
								}
							},
							ProcessResult: func(r ResultWithAttempts) {
								resultCbCallCount += 1
								resultSlice = append(resultSlice, r)
							},
						},
					)
					close(done)
				}()

				select {
				case <-done:
				case <-time.After(60 * time.Second):
					t.Fatalf("function didn't finish in 60 seconds")
				}

				checkCbCounts(t,
					ActualValues{
						processTaskCallCount:   &processTaskCount,
						retryConditionCount:    &retryConditionCount,
						getCanceledResultCount: &getCanceledResultCount,
						resultCbCallCount:      resultCbCallCount,
					},
					WantValues{
						processTaskCallCount:   tt.wantProcessTaskCallCount,
						retryConditionCount:    tt.wantRetryConditionCount,
						getCanceledResultCount: tt.wantGetCanceledResultCount,
						resultCbCallCount:      tt.wantResultCbCallCount,
					})

				for _, r := range resultSlice {
					if r.JobID%2 == 0 && (r.Status != "completed" || r.Attempt != 1) {
						t.Errorf(
							"expected status to be %s and attempt to be %d but got %s and %d",
							"completed",
							1,
							r.Status,
							r.Attempt,
						)
					} else if r.JobID%2 != 0 && tt.attemptsToSuccess > 3 && (r.Status != "failed" || r.Attempt != 3) {
						t.Errorf(
							"expected status to be %s and attempt to be %d but got %s and %d",
							"failed",
							3,
							r.Status,
							r.Attempt,
						)
					} else if r.JobID%2 != 0 && tt.attemptsToSuccess <= 3 && (r.Status != "completed" || r.Attempt != tt.attemptsToSuccess) {
						t.Errorf(
							"expected status to be %s and attempt to be %d but got %s and %d",
							"failed",
							tt.attemptsToSuccess,
							r.Status,
							r.Attempt,
						)
					}
				}

				resultMap := map[int]int{}
				for _, r := range resultSlice {
					resultMap[r.JobID] = resultMap[r.JobID] + 1
				}

				taskMap := map[int]int{}
				for _, t := range tt.tasks {
					taskMap[t.ID] = taskMap[t.ID] + 1
				}

				if !reflect.DeepEqual(resultMap, taskMap) {
					t.Errorf(
						"expected result's ids to be %v\n but got %v",
						taskMap,
						resultMap,
					)
				}
			})
		})
	}
}

func TestNewCancelDuringProcessing(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name                       string
		jobs                       []Job
		workersCount               int
		wantProcessTaskCallCount   int
		wantResultCbCallCount      int
		wantRetryConditionCount    int
		wantGetCanceledResultCount int
		wantTaskMap                map[int]int
	}{
		{
			name:                       "success three workers",
			jobs:                       NewJobList(20),
			workersCount:               3,
			wantProcessTaskCallCount:   3,
			wantResultCbCallCount:      3,
			wantRetryConditionCount:    3,
			wantGetCanceledResultCount: 0,
			wantTaskMap: map[int]int{
				1: 1,
				2: 1,
				3: 1,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()

				var processTaskCount atomic.Int64
				var retryConditionCount atomic.Int64
				var getCanceledResultCount atomic.Int64
				resultCbCallCount := 0

				resultSlice := make([]Result, 0, len(tt.jobs))

				done := make(chan struct{})

				var wg sync.WaitGroup

				wg.Add(tt.workersCount)

				go func() {
					worker.New(
						ctx,
						tt.jobs,
						tt.workersCount,
						worker.ProcessCallbacks[Job, Result]{
							ProcessTask: func(ctx context.Context, job Job) Result {
								processTaskCount.Add(1)
								wg.Done()
								wg.Wait()
								cancel()
								return Result{Status: "completed", JobID: job.ID}
							},
							RetryCondition: func(res Result) bool {
								retryConditionCount.Add(1)
								return false
							},
							GetCanceledResult: func(job Job) Result {
								getCanceledResultCount.Add(1)
								return Result{Status: "canceled", JobID: job.ID}
							},
							ProcessResult: func(r Result) {
								resultCbCallCount += 1
								resultSlice = append(resultSlice, r)
							},
						},
					)
					close(done)
				}()

				select {
				case <-done:
				case <-time.After(60 * time.Second):
					t.Fatalf("function didn't finish in 60 seconds")
				}

				checkCbCounts(
					t,
					ActualValues{
						processTaskCallCount:   &processTaskCount,
						retryConditionCount:    &retryConditionCount,
						getCanceledResultCount: &getCanceledResultCount,
						resultCbCallCount:      resultCbCallCount,
					},
					WantValues{
						processTaskCallCount:   tt.wantProcessTaskCallCount,
						retryConditionCount:    tt.wantRetryConditionCount,
						getCanceledResultCount: tt.wantGetCanceledResultCount,
						resultCbCallCount:      tt.wantResultCbCallCount,
					},
				)

				for _, r := range resultSlice {
					if r.Status != "completed" {
						t.Errorf(
							"expected status of result to be %s but got %s",
							"completed",
							r.Status,
						)
					}
				}

				resultMap := map[int]int{}
				for _, r := range resultSlice {
					resultMap[r.JobID] = resultMap[r.JobID] + 1
				}

				if !reflect.DeepEqual(resultMap, tt.wantTaskMap) {
					t.Errorf(
						"expected result's ids to be %v\n but got %v",
						tt.wantTaskMap,
						resultMap,
					)
				}
			})
		})
	}
}

func TestNewCancelDuringRetryConditionCall(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name                       string
		jobs                       []Job
		workersCount               int
		needRetry                  bool
		wantProcessTaskCallCount   int
		wantResultCbCallCount      int
		wantRetryConditionCount    int
		wantGetCanceledResultCount int
		wantTaskMap                map[int]int
	}{
		{
			name:                       "tasks didn't need retry",
			jobs:                       NewJobList(20),
			workersCount:               3,
			needRetry:                  false,
			wantProcessTaskCallCount:   3,
			wantResultCbCallCount:      3,
			wantRetryConditionCount:    3,
			wantGetCanceledResultCount: 0,
			wantTaskMap: map[int]int{
				1: 1,
				2: 1,
				3: 1,
			},
		},
		{
			name:                       "tasks needed retry",
			jobs:                       NewJobList(20),
			workersCount:               3,
			needRetry:                  true,
			wantProcessTaskCallCount:   3,
			wantResultCbCallCount:      3,
			wantRetryConditionCount:    3,
			wantGetCanceledResultCount: 3,
			wantTaskMap: map[int]int{
				1: 1,
				2: 1,
				3: 1,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()

				var processTaskCount atomic.Int64
				var retryConditionCount atomic.Int64
				var getCanceledResultCount atomic.Int64
				resultCbCallCount := 0

				resultSlice := make([]Result, 0, len(tt.jobs))

				done := make(chan struct{})

				var wg sync.WaitGroup
				wg.Add(tt.workersCount)

				go func() {
					worker.New(
						ctx,
						tt.jobs,
						tt.workersCount,
						worker.ProcessCallbacks[Job, Result]{
							ProcessTask: func(ctx context.Context, job Job) Result {
								processTaskCount.Add(1)
								return Result{Status: "completed", JobID: job.ID}
							},
							RetryCondition: func(res Result) bool {
								retryConditionCount.Add(1)
								wg.Done()
								wg.Wait()
								cancel()
								return tt.needRetry
							},
							GetCanceledResult: func(job Job) Result {
								getCanceledResultCount.Add(1)
								return Result{Status: "canceled", JobID: job.ID}
							},
							ProcessResult: func(r Result) {
								resultCbCallCount += 1
								resultSlice = append(resultSlice, r)
							},
						},
					)
					close(done)
				}()

				select {
				case <-done:
				case <-time.After(60 * time.Second):
					t.Fatalf("function didn't finish in 60 seconds")
				}

				checkCbCounts(
					t,
					ActualValues{
						processTaskCallCount:   &processTaskCount,
						retryConditionCount:    &retryConditionCount,
						getCanceledResultCount: &getCanceledResultCount,
						resultCbCallCount:      resultCbCallCount,
					},
					WantValues{
						processTaskCallCount:   tt.wantProcessTaskCallCount,
						retryConditionCount:    tt.wantRetryConditionCount,
						getCanceledResultCount: tt.wantGetCanceledResultCount,
						resultCbCallCount:      tt.wantResultCbCallCount,
					},
				)

				for _, r := range resultSlice {
					if tt.needRetry {
						if r.Status != "canceled" {
							t.Errorf(
								"expected status of result to be %s but got %s",
								"canceled",
								r.Status,
							)
						}
					} else {
						if r.Status != "completed" {
							t.Errorf(
								"expected status of result to be %s but got %s",
								"completed",
								r.Status,
							)
						}
					}
				}

				resultMap := map[int]int{}
				for _, r := range resultSlice {
					resultMap[r.JobID] = resultMap[r.JobID] + 1
				}

				if !reflect.DeepEqual(resultMap, tt.wantTaskMap) {
					t.Errorf(
						"expected result's ids to be %v\n but got %v",
						tt.wantTaskMap,
						resultMap,
					)
				}
			})
		})
	}
}

func TestNewCancelDuringOneSecWait(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name                       string
		jobs                       []Job
		workersCount               int
		wantProcessTaskCallCount   int
		wantResultCbCallCount      int
		wantRetryConditionCount    int
		wantGetCanceledResultCount int
		wantTaskMap                map[int]int
	}{
		{
			name:                       "success",
			jobs:                       NewJobList(20),
			workersCount:               3,
			wantProcessTaskCallCount:   3,
			wantResultCbCallCount:      3,
			wantRetryConditionCount:    3,
			wantGetCanceledResultCount: 3,
			wantTaskMap: map[int]int{
				1: 1,
				2: 1,
				3: 1,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()

				var processTaskCount atomic.Int64
				var retryConditionCount atomic.Int64
				var getCanceledResultCount atomic.Int64
				resultCbCallCount := 0

				resultSlice := make([]Result, 0, len(tt.jobs))

				done := make(chan struct{})
				go func() {
					worker.New(
						ctx,
						tt.jobs,
						tt.workersCount,
						worker.ProcessCallbacks[Job, Result]{
							ProcessTask: func(ctx context.Context, job Job) Result {
								processTaskCount.Add(1)
								return Result{Status: "completed", JobID: job.ID}
							},
							RetryCondition: func(res Result) bool {
								retryConditionCount.Add(1)
								return true
							},
							GetCanceledResult: func(job Job) Result {
								getCanceledResultCount.Add(1)
								return Result{Status: "canceled", JobID: job.ID}
							},
							ProcessResult: func(r Result) {
								resultCbCallCount += 1
								resultSlice = append(resultSlice, r)
							},
						},
					)
					close(done)
				}()

				synctest.Wait()
				timeAfterCancel := time.Now()
				cancel()

				select {
				case <-done:
					timeAfterDone := time.Now()
					if timeAfterDone != timeAfterCancel {
						t.Fatalf("cancelling took unexpected time")
					}
				case <-time.After(60 * time.Second):
					t.Fatalf("function didn't finish in 60 seconds")
				}

				checkCbCounts(
					t,
					ActualValues{
						processTaskCallCount:   &processTaskCount,
						retryConditionCount:    &retryConditionCount,
						getCanceledResultCount: &getCanceledResultCount,
						resultCbCallCount:      resultCbCallCount,
					},
					WantValues{
						processTaskCallCount:   tt.wantProcessTaskCallCount,
						retryConditionCount:    tt.wantRetryConditionCount,
						getCanceledResultCount: tt.wantGetCanceledResultCount,
						resultCbCallCount:      tt.wantResultCbCallCount,
					},
				)

				for _, r := range resultSlice {
					if r.Status != "canceled" {
						t.Errorf(
							"expected status of result to be %s but got %s",
							"canceled",
							r.Status,
						)
					}
				}

				resultMap := map[int]int{}
				for _, r := range resultSlice {
					resultMap[r.JobID] = resultMap[r.JobID] + 1
				}

				if !reflect.DeepEqual(resultMap, tt.wantTaskMap) {
					t.Errorf(
						"expected result's ids to be %v\n but got %v",
						tt.wantTaskMap,
						resultMap,
					)
				}
			})
		})
	}
}

func TestNewWorkerCount(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name                       string
		jobs                       []Job
		workersCount               int
		wantProcessTaskCallCount   int
		wantResultCbCallCount      int
		wantRetryConditionCount    int
		wantGetCanceledResultCount int
		wantTaskMap                map[int]int
	}{
		{
			name:                       "success",
			jobs:                       NewJobList(20),
			workersCount:               3,
			wantProcessTaskCallCount:   3,
			wantResultCbCallCount:      3,
			wantRetryConditionCount:    3,
			wantGetCanceledResultCount: 3,
			wantTaskMap: map[int]int{
				1: 1,
				2: 1,
				3: 1,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()

				var processTaskCount atomic.Int64
				var retryConditionCount atomic.Int64
				var getCanceledResultCount atomic.Int64
				resultCbCallCount := 0

				resultSlice := make([]Result, 0, len(tt.jobs))

				done := make(chan struct{})

				go func() {
					worker.New(
						ctx,
						tt.jobs,
						tt.workersCount,
						worker.ProcessCallbacks[Job, Result]{
							ProcessTask: func(ctx context.Context, job Job) Result {
								processTaskCount.Add(1)
								return Result{Status: "completed", JobID: job.ID}
							},
							RetryCondition: func(res Result) bool {
								retryConditionCount.Add(1)
								return true
							},
							GetCanceledResult: func(job Job) Result {
								getCanceledResultCount.Add(1)

								return Result{Status: "canceled", JobID: job.ID}
							},
							ProcessResult: func(r Result) {
								resultCbCallCount += 1
								resultSlice = append(resultSlice, r)
							},
						},
					)
					close(done)
				}()

				synctest.Wait()

				if processTaskCount.Load() != int64(tt.workersCount) {
					t.Errorf(
						"expected worker count to be %d but got %d",
						tt.workersCount,
						processTaskCount.Load(),
					)
				}
				cancel()

				select {
				case <-done:
				case <-time.After(60 * time.Second):
					t.Fatalf("function didn't finish in 60 seconds")
				}

				checkCbCounts(
					t,
					ActualValues{
						processTaskCallCount:   &processTaskCount,
						retryConditionCount:    &retryConditionCount,
						getCanceledResultCount: &getCanceledResultCount,
						resultCbCallCount:      resultCbCallCount,
					},
					WantValues{
						processTaskCallCount:   tt.wantProcessTaskCallCount,
						retryConditionCount:    tt.wantRetryConditionCount,
						getCanceledResultCount: tt.wantGetCanceledResultCount,
						resultCbCallCount:      tt.wantResultCbCallCount,
					},
				)

				for _, r := range resultSlice {
					if r.Status != "canceled" {
						t.Errorf(
							"expected status of result to be %s but got %s",
							"canceled",
							r.Status,
						)
					}
				}

				resultMap := map[int]int{}
				for _, r := range resultSlice {
					resultMap[r.JobID] = resultMap[r.JobID] + 1
				}

				if !reflect.DeepEqual(resultMap, tt.wantTaskMap) {
					t.Errorf(
						"expected result's ids to be %v\n but got %v",
						tt.wantTaskMap,
						resultMap,
					)
				}
			})
		})
	}
}

func TestNewSaveFailedOnCancelOnThirdRetry(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name                       string
		tasks                      []Job
		workersCount               int
		wantProcessTaskCallCount   int
		wantResultCbCallCount      int
		wantRetryConditionCount    int
		wantGetCanceledResultCount int
	}{
		{
			name:                       "failed even when canceled",
			tasks:                      NewJobList(1),
			workersCount:               1,
			wantProcessTaskCallCount:   3,
			wantResultCbCallCount:      1,
			wantRetryConditionCount:    3,
			wantGetCanceledResultCount: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())

				jobs := make([]JobWithAttempts, 0, len(tt.tasks))

				for i := range tt.tasks {
					jobs = append(jobs, JobWithAttempts{
						ID:      tt.tasks[i].ID,
						Attempt: &atomic.Int64{},
					})
				}

				var processTaskCount atomic.Int64
				var retryConditionCount atomic.Int64
				var getCanceledResultCount atomic.Int64
				resultCbCallCount := 0
				resultSlice := make([]ResultWithAttempts, 0, len(tt.tasks))
				done := make(chan struct{})

				go func() {
					worker.New(
						ctx,
						jobs,
						tt.workersCount,
						worker.ProcessCallbacks[JobWithAttempts, ResultWithAttempts]{
							ProcessTask: func(ctx context.Context, job JobWithAttempts) ResultWithAttempts {
								processTaskCount.Add(1)
								job.Attempt.Add(1)
								if job.Attempt.Load() == 3 {
									cancel()
								}
								return ResultWithAttempts{
									Status:  "failed",
									JobID:   job.ID,
									Attempt: int(job.Attempt.Load()),
								}
							},
							RetryCondition: func(res ResultWithAttempts) bool {
								retryConditionCount.Add(1)
								return true
							},
							GetCanceledResult: func(job JobWithAttempts) ResultWithAttempts {
								getCanceledResultCount.Add(1)
								return ResultWithAttempts{
									Status:  "canceled",
									JobID:   job.ID,
									Attempt: int(job.Attempt.Load()),
								}
							},
							ProcessResult: func(r ResultWithAttempts) {
								resultCbCallCount += 1
								resultSlice = append(resultSlice, r)
							},
						},
					)
					close(done)
				}()

				select {
				case <-done:
				case <-time.After(5 * time.Second):
					t.Fatalf("function didn't finish in 5 seconds")
				}

				checkCbCounts(t,
					ActualValues{
						processTaskCallCount:   &processTaskCount,
						retryConditionCount:    &retryConditionCount,
						getCanceledResultCount: &getCanceledResultCount,
						resultCbCallCount:      resultCbCallCount,
					},
					WantValues{
						processTaskCallCount:   tt.wantProcessTaskCallCount,
						retryConditionCount:    tt.wantRetryConditionCount,
						getCanceledResultCount: tt.wantGetCanceledResultCount,
						resultCbCallCount:      tt.wantResultCbCallCount,
					})

				for _, r := range resultSlice {
					if r.Status != "failed" || r.Attempt != 3 {
						t.Errorf(
							"expected status of result to be %s but got %s",
							"failed",
							r.Status,
						)
					}
				}

				resultMap := map[int]int{}
				for _, r := range resultSlice {
					resultMap[r.JobID] = resultMap[r.JobID] + 1
				}

				taskMap := map[int]int{}
				for _, t := range tt.tasks {
					taskMap[t.ID] = taskMap[t.ID] + 1
				}

				if !reflect.DeepEqual(resultMap, taskMap) {
					t.Errorf(
						"expected result's ids to be %v\n but got %v",
						taskMap,
						resultMap,
					)
				}
			})
		})
	}
}

func TestNewCanceledOnSecondAttempt(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name                       string
		tasks                      []Job
		workersCount               int
		wantProcessTaskCallCount   int
		wantResultCbCallCount      int
		wantRetryConditionCount    int
		wantGetCanceledResultCount int
	}{
		{
			name:                       "success",
			tasks:                      NewJobList(1),
			workersCount:               1,
			wantProcessTaskCallCount:   2,
			wantResultCbCallCount:      1,
			wantRetryConditionCount:    2,
			wantGetCanceledResultCount: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())

				jobs := make([]JobWithAttempts, 0, len(tt.tasks))

				for i := range tt.tasks {
					jobs = append(jobs, JobWithAttempts{
						ID:      tt.tasks[i].ID,
						Attempt: &atomic.Int64{},
					})
				}

				var processTaskCount atomic.Int64
				var retryConditionCount atomic.Int64
				var getCanceledResultCount atomic.Int64
				resultCbCallCount := 0
				resultSlice := make([]ResultWithAttempts, 0, len(tt.tasks))
				done := make(chan struct{})

				go func() {
					worker.New(
						ctx,
						jobs,
						tt.workersCount,
						worker.ProcessCallbacks[JobWithAttempts, ResultWithAttempts]{
							ProcessTask: func(ctx context.Context, job JobWithAttempts) ResultWithAttempts {
								if processTaskCount.Load() == 1 {
									cancel()
								}
								processTaskCount.Add(1)
								job.Attempt.Add(1)
								return ResultWithAttempts{
									Status:  "failed",
									JobID:   job.ID,
									Attempt: int(job.Attempt.Load()),
								}
							},
							RetryCondition: func(res ResultWithAttempts) bool {
								retryConditionCount.Add(1)
								return true
							},
							GetCanceledResult: func(job JobWithAttempts) ResultWithAttempts {
								getCanceledResultCount.Add(1)
								return ResultWithAttempts{
									Status:  "canceled",
									JobID:   job.ID,
									Attempt: int(job.Attempt.Load()),
								}
							},
							ProcessResult: func(r ResultWithAttempts) {
								resultCbCallCount += 1
								resultSlice = append(resultSlice, r)
							},
						},
					)
					close(done)
				}()

				select {
				case <-done:
				case <-time.After(5 * time.Second):
					t.Fatalf("function didn't finish in 5 seconds")
				}

				checkCbCounts(t,
					ActualValues{
						processTaskCallCount:   &processTaskCount,
						retryConditionCount:    &retryConditionCount,
						getCanceledResultCount: &getCanceledResultCount,
						resultCbCallCount:      resultCbCallCount,
					},
					WantValues{
						processTaskCallCount:   tt.wantProcessTaskCallCount,
						retryConditionCount:    tt.wantRetryConditionCount,
						getCanceledResultCount: tt.wantGetCanceledResultCount,
						resultCbCallCount:      tt.wantResultCbCallCount,
					})

				for _, r := range resultSlice {
					if r.Status != "canceled" {
						t.Errorf(
							"expected status of result to be %s but got %s",
							"failed",
							r.Status,
						)
					}
				}

				resultMap := map[int]int{}
				for _, r := range resultSlice {
					resultMap[r.JobID] = resultMap[r.JobID] + 1
				}

				taskMap := map[int]int{}
				for _, t := range tt.tasks {
					taskMap[t.ID] = taskMap[t.ID] + 1
				}

				if !reflect.DeepEqual(resultMap, taskMap) {
					t.Errorf(
						"expected result's ids to be %v\n but got %v",
						taskMap,
						resultMap,
					)
				}
			})
		})
	}
}

func TestNewNoRetry(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name                       string
		tasks                      []Job
		workersCount               int
		wantProcessTaskCallCount   int
		wantResultCbCallCount      int
		wantRetryConditionCount    int
		wantGetCanceledResultCount int
	}{
		{
			name:                       "success",
			tasks:                      NewJobList(1),
			workersCount:               1,
			wantProcessTaskCallCount:   1,
			wantResultCbCallCount:      1,
			wantRetryConditionCount:    1,
			wantGetCanceledResultCount: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := context.Background()

				jobs := make([]JobWithAttempts, 0, len(tt.tasks))

				for i := range tt.tasks {
					jobs = append(jobs, JobWithAttempts{
						ID:      tt.tasks[i].ID,
						Attempt: &atomic.Int64{},
					})
				}

				var processTaskCount atomic.Int64
				var retryConditionCount atomic.Int64
				var getCanceledResultCount atomic.Int64
				resultCbCallCount := 0
				resultSlice := make([]ResultWithAttempts, 0, len(tt.tasks))
				done := make(chan struct{})

				go func() {
					worker.New(
						ctx,
						jobs,
						tt.workersCount,
						worker.ProcessCallbacks[JobWithAttempts, ResultWithAttempts]{
							ProcessTask: func(ctx context.Context, job JobWithAttempts) ResultWithAttempts {
								processTaskCount.Add(1)
								job.Attempt.Add(1)
								return ResultWithAttempts{
									Status:  "failed",
									JobID:   job.ID,
									Attempt: int(job.Attempt.Load()),
								}
							},
							RetryCondition: func(res ResultWithAttempts) bool {
								retryConditionCount.Add(1)
								return false
							},
							GetCanceledResult: func(job JobWithAttempts) ResultWithAttempts {
								getCanceledResultCount.Add(1)
								return ResultWithAttempts{
									Status:  "canceled",
									JobID:   job.ID,
									Attempt: int(job.Attempt.Load()),
								}
							},
							ProcessResult: func(r ResultWithAttempts) {
								resultCbCallCount += 1
								resultSlice = append(resultSlice, r)
							},
						},
					)
					close(done)
				}()

				select {
				case <-done:
				case <-time.After(5 * time.Second):
					t.Fatalf("function didn't finish in 5 seconds")
				}

				checkCbCounts(
					t,
					ActualValues{
						processTaskCallCount:   &processTaskCount,
						retryConditionCount:    &retryConditionCount,
						getCanceledResultCount: &getCanceledResultCount,
						resultCbCallCount:      resultCbCallCount,
					},
					WantValues{
						processTaskCallCount:   tt.wantProcessTaskCallCount,
						retryConditionCount:    tt.wantRetryConditionCount,
						getCanceledResultCount: tt.wantGetCanceledResultCount,
						resultCbCallCount:      tt.wantResultCbCallCount,
					})

				for _, r := range resultSlice {
					if r.Status != "failed" {
						t.Errorf(
							"expected status of result to be %s but got %s",
							"failed",
							r.Status,
						)
					}
					if r.Attempt != 1 {
						t.Errorf(
							"expected amount of attempts of result to be %d but got %d",
							1,
							r.Attempt,
						)
					}
				}

				resultMap := map[int]int{}
				for _, r := range resultSlice {
					resultMap[r.JobID] = resultMap[r.JobID] + 1
				}

				taskMap := map[int]int{}
				for _, t := range tt.tasks {
					taskMap[t.ID] = taskMap[t.ID] + 1
				}

				if !reflect.DeepEqual(resultMap, taskMap) {
					t.Errorf(
						"expected result's ids to be %v\n but got %v",
						taskMap,
						resultMap,
					)
				}
			})
		})
	}
}

func TestNewOneSecDelayBetweenRetries(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name                       string
		jobs                       []Job
		workersCount               int
		wantProcessTaskCallCount   int
		wantResultCbCallCount      int
		wantRetryConditionCount    int
		wantGetCanceledResultCount int
	}{
		{
			name:                       "success",
			jobs:                       NewJobList(1),
			workersCount:               1,
			wantProcessTaskCallCount:   3,
			wantResultCbCallCount:      1,
			wantRetryConditionCount:    3,
			wantGetCanceledResultCount: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := context.Background()

				jobs := make([]JobWithAttempts, 0, len(tt.jobs))

				for i := range tt.jobs {
					jobs = append(jobs, JobWithAttempts{
						ID:      tt.jobs[i].ID,
						Attempt: &atomic.Int64{},
					})
				}

				var processTaskCount atomic.Int64
				var retryConditionCount atomic.Int64
				var getCanceledResultCount atomic.Int64
				resultCbCallCount := 0

				resultSlice := make([]ResultWithAttempts, 0, len(tt.jobs))

				timeBetween := time.Now()

				done := make(chan struct{})
				go func() {
					worker.New(
						ctx,
						jobs,
						tt.workersCount,
						worker.ProcessCallbacks[JobWithAttempts, ResultWithAttempts]{
							ProcessTask: func(ctx context.Context, job JobWithAttempts) ResultWithAttempts {
								// Почему именно тут я не понял
								if processTaskCount.Load() >= 1 {
									if time.Since(timeBetween) != 1*time.Second {
										t.Errorf(
											"expected delay between retries to be %d sec but got %d",
											1,
											time.Since(timeBetween),
										)
									}
									timeBetween = time.Now()
								}
								processTaskCount.Add(1)
								job.Attempt.Add(1)
								return ResultWithAttempts{
									Status:  "failed",
									JobID:   job.ID,
									Attempt: int(job.Attempt.Load()),
								}
							},
							RetryCondition: func(res ResultWithAttempts) bool {
								retryConditionCount.Add(1)
								return true
							},
							GetCanceledResult: func(job JobWithAttempts) ResultWithAttempts {
								getCanceledResultCount.Add(1)
								return ResultWithAttempts{
									Status:  "canceled",
									JobID:   job.ID,
									Attempt: int(job.Attempt.Load()),
								}
							},
							ProcessResult: func(r ResultWithAttempts) {
								resultCbCallCount += 1
								resultSlice = append(resultSlice, r)
							},
						},
					)
					close(done)
				}()

				select {
				case <-done:
				case <-time.After(3 * time.Second):
					t.Fatalf("function didn't finish in 3 seconds")
				}

				checkCbCounts(
					t,
					ActualValues{
						processTaskCallCount:   &processTaskCount,
						retryConditionCount:    &retryConditionCount,
						getCanceledResultCount: &getCanceledResultCount,
						resultCbCallCount:      resultCbCallCount,
					},
					WantValues{
						processTaskCallCount:   tt.wantProcessTaskCallCount,
						retryConditionCount:    tt.wantRetryConditionCount,
						getCanceledResultCount: tt.wantGetCanceledResultCount,
						resultCbCallCount:      tt.wantResultCbCallCount,
					},
				)

				for _, r := range resultSlice {
					if r.Status != "failed" {
						t.Errorf(
							"expected status of result to be %s but got %s",
							"failed",
							r.Status,
						)
					}

					if r.Attempt != 3 {
						t.Errorf(
							"expected attmepts of result to be %d but got %d",
							3,
							r.Attempt,
						)
					}
				}

			})
		})
	}
}

func TestNewCanceledWhenHasRetry(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name                       string
		jobs                       []Job
		workersCount               int
		wantProcessTaskCallCount   int
		wantResultCbCallCount      int
		wantRetryConditionCount    int
		wantGetCanceledResultCount int
	}{
		{
			name:                       "success",
			jobs:                       NewJobList(10),
			workersCount:               1,
			wantProcessTaskCallCount:   2,
			wantResultCbCallCount:      2,
			wantRetryConditionCount:    2,
			wantGetCanceledResultCount: 2,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()

				jobs := make([]JobWithAttempts, 0, len(tt.jobs))

				for i := range tt.jobs {
					jobs = append(jobs, JobWithAttempts{
						ID:      tt.jobs[i].ID,
						Attempt: &atomic.Int64{},
					})
				}

				var processTaskCount atomic.Int64
				var retryConditionCount atomic.Int64
				var getCanceledResultCount atomic.Int64
				var resultCbCallCount atomic.Int64

				failedJobs := 0
				resultSlice := make([]ResultWithAttempts, 0, len(tt.jobs))
				done := make(chan struct{})
				go func() {
					worker.New(
						ctx,
						jobs,
						tt.workersCount,
						worker.ProcessCallbacks[JobWithAttempts, ResultWithAttempts]{
							ProcessTask: func(ctx context.Context, job JobWithAttempts) ResultWithAttempts {
								if processTaskCount.Load() >= 1 &&
									job.Attempt.Load() == 0 &&
									failedJobs > 0 {
									cancel()
								}
								failedJobs++
								processTaskCount.Add(1)
								job.Attempt.Add(1)
								return ResultWithAttempts{
									Status:  "failed",
									JobID:   job.ID,
									Attempt: int(job.Attempt.Load()),
								}
							},
							RetryCondition: func(res ResultWithAttempts) bool {
								retryConditionCount.Add(1)
								return true
							},
							GetCanceledResult: func(job JobWithAttempts) ResultWithAttempts {
								getCanceledResultCount.Add(1)
								return ResultWithAttempts{
									Status:  "canceled",
									JobID:   job.ID,
									Attempt: int(job.Attempt.Load()),
								}
							},
							ProcessResult: func(r ResultWithAttempts) {
								if failedJobs > 0 {
									failedJobs -= 3
								}
								resultCbCallCount.Add(1)
								resultSlice = append(resultSlice, r)
							},
						},
					)
					close(done)
				}()

				select {
				case <-done:
				case <-time.After(60 * time.Second):
					t.Fatalf("function didn't finish in 60 seconds")
				}

				checkCbCounts(
					t,
					ActualValues{
						processTaskCallCount:   &processTaskCount,
						retryConditionCount:    &retryConditionCount,
						getCanceledResultCount: &getCanceledResultCount,
						resultCbCallCount:      int(resultCbCallCount.Load()),
					},
					WantValues{
						processTaskCallCount:   tt.wantProcessTaskCallCount,
						retryConditionCount:    tt.wantRetryConditionCount,
						getCanceledResultCount: tt.wantGetCanceledResultCount,
						resultCbCallCount:      tt.wantResultCbCallCount,
					},
				)

				for _, r := range resultSlice {
					if r.Status != "canceled" {
						t.Errorf(
							"expected status of result to be %s but got %s",
							"canceled",
							r.Status,
						)
					}

					if r.Attempt != 1 {
						t.Errorf(
							"expected attempts of result to be %d but got %d",
							1,
							r.Attempt,
						)
					}
				}
				fmt.Println(resultSlice, "resultSlice")
				fmt.Println(failedJobs, "failedJobs")
			})
		})
	}
}

func TestNewStress(t *testing.T) {
	t.Parallel()

	type JobWithWait struct {
		ID, Wait int
		Attempt  *atomic.Int64
	}

	newJobList := func(n int) []JobWithWait {
		j := make([]JobWithWait, 0, n)
		for i := 1; i <= n; i++ {
			j = append(j, JobWithWait{
				ID:      i,
				Wait:    rand.IntN(3-1+1) + 1,
				Attempt: &atomic.Int64{},
			})
		}
		return j
	}

	tests := []struct {
		name         string
		jobs         []JobWithWait
		workersCount int
	}{
		{
			name:         "success",
			jobs:         newJobList(100),
			workersCount: 10,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()

				resultSlice := make([]ResultWithAttempts, 0, len(tt.jobs))

				var mu sync.Mutex
				jobMap := make(map[int]int)

				done := make(chan struct{})
				go func() {
					worker.New(
						ctx,
						tt.jobs,
						tt.workersCount,
						worker.ProcessCallbacks[JobWithWait, ResultWithAttempts]{
							ProcessTask: func(ctx context.Context, job JobWithWait) ResultWithAttempts {
								job.Attempt.Add(1)
								mu.Lock()
								jobMap[job.ID] = job.ID
								mu.Unlock()
								select {
								case <-ctx.Done():
									return ResultWithAttempts{
										JobID:   job.ID,
										Status:  "canceled",
										Attempt: int(job.Attempt.Load()),
									}
								case <-time.After(time.Duration(job.Wait) * time.Second):
									if ctx.Err() != nil {
										return ResultWithAttempts{
											JobID:   job.ID,
											Status:  "canceled",
											Attempt: int(job.Attempt.Load()),
										}
									} else {
										status := [2]string{"failed", "completed"}
										result := ResultWithAttempts{
											JobID:   job.ID,
											Status:  status[rand.IntN(2)],
											Attempt: int(job.Attempt.Load()),
										}
										return result
									}
								}
							},
							RetryCondition: func(res ResultWithAttempts) bool {
								return res.Status == "failed"
							},
							GetCanceledResult: func(job JobWithWait) ResultWithAttempts {
								mu.Lock()
								jobMap[job.ID] = jobMap[job.ID]
								mu.Unlock()
								return ResultWithAttempts{
									JobID:   job.ID,
									Status:  "canceled",
									Attempt: int(job.Attempt.Load()),
								}
							},
							ProcessResult: func(r ResultWithAttempts) {
								resultSlice = append(resultSlice, r)
							},
						},
					)
					close(done)
				}()

				time.Sleep(time.Duration(rand.IntN(40-1+1)+1) * time.Second)
				cancel()

				select {
				case <-done:
				case <-time.After(60 * time.Second):
					t.Fatalf("function didn't finish in 60 seconds")
				}

				for _, r := range resultSlice {
					if r.Attempt > 3 {
						t.Errorf(
							"expected attempts of result to be %d but got %d",
							3,
							r.Attempt,
						)
					}
				}

				resultProcessedCount := 0

				resultMap := map[int]int{}
				for _, r := range resultSlice {
					resultMap[r.JobID] = resultMap[r.JobID] + 1
					if resultMap[r.JobID] > 1 {
						t.Errorf(
							"unexpected duplicate of job appeared in the results with id %d which is duplicated %d times",
							r.JobID,
							resultMap[r.JobID],
						)
					}
					_, ok := jobMap[r.JobID]
					resultProcessedCount++
					if !ok {
						t.Errorf(
							"lost job, whickh didn't make it to the process callback, id - %d",
							r.JobID,
						)
					}
				}

				if resultProcessedCount != len(resultSlice) {
					t.Errorf(
						"some of the jobs are lost and they didn't make it to the process callback",
					)
				}
			})
		})
	}
}
