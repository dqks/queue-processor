package worker_test

import (
	"context"
	"queue-processor/worker"
	"reflect"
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
			"expected retry condition cb count to be %d but got %d",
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

func TestNewWithFailedUnrecovered(t *testing.T) {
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
				type JobWithAttempts struct {
					ID      int
					Attempt *atomic.Int64
				}

				type ResultWithAttempts struct {
					Status  string
					JobID   int
					Attempt int
				}

				jobs := make([]JobWithAttempts, 0, len(tt.tasks))

				for i := range tt.tasks {
					jobs = append(jobs, JobWithAttempts{
						ID:      tt.tasks[i].ID,
						Attempt: &atomic.Int64{},
					})
					jobs[i].Attempt.Store(1)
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
								if job.ID%2 == 0 || tt.attemptsToSuccess == int(job.Attempt.Load()) {
									job.Attempt.Add(1)
									return ResultWithAttempts{
										Status:  "completed",
										JobID:   job.ID,
										Attempt: int(job.Attempt.Load()),
									}
								} else {
									job.Attempt.Add(1)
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
					t.Fatalf("function didn't finish in 3 seconds")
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
					if r.JobID%2 != 0 && r.Status != "failed" && tt.attemptsToSuccess == r.Attempt {
						t.Errorf(
							"expected status of result to be %s but got %s",
							"failed",
							r.Status,
						)
					} else if r.JobID%2 == 0 && r.Status != "completed" {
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

// func TestNewCanceledDuringProcessing(t *testing.T) {
// 	t.Parallel()

// 	tests := []struct {
// 		name                     string
// 		tasks                    []task.Task
// 		workersCount             int
// 		wantProcessTaskCallCount int
// 		wantResultCbCallCount    int
// 		wantResultLen            int
// 		wantTaskMap              map[int]int
// 		wantCompletedCount       int
// 		wantCanceledCount        int
// 	}{
// 		{
// 			name:                     "success canceled",
// 			tasks:                    NewTaskList(20, 0),
// 			workersCount:             3,
// 			wantProcessTaskCallCount: 3,
// 			wantResultCbCallCount:    6,
// 			wantResultLen:            6,
// 			wantTaskMap: map[int]int{
// 				1: 1,
// 				2: 1,
// 				3: 1,
// 				4: 1,
// 				5: 1,
// 				6: 1,
// 			},
// 			wantCompletedCount: 3,
// 			wantCanceledCount:  3,
// 		},
// 	}

// 	for _, tt := range tests {
// 		t.Run(tt.name, func(t *testing.T) {
// 			ctx, cancel := context.WithCancel(context.Background())
// 			defer cancel()

// 			var processCbCallCount atomic.Int64
// 			var processTaskCount atomic.Int64
// 			var processCount atomic.Int64
// 			resultCbCallCount := 0
// 			var canceled atomic.Bool
// 			var unlocked atomic.Bool
// 			var wg sync.WaitGroup
// 			var mu sync.Mutex

// 			wg.Add(tt.workersCount)
// 			processCb := func(
// 				ctx context.Context,
// 				workerIndex int,
// 				sendValue func(Result),
// 				sendRetry func(value task.Task),
// 				readTask func() (task.Task, bool)) {
// 				processCbCallCount.Add(1)
// 				processTask := func(workerIndex int, job task.Task) Result {
// 					defer processTaskCount.Add(1)
// 					return Result{
// 						WorkerIndex: workerIndex,
// 						JobID:       job.ID,
// 						Status:      "completed",
// 					}
// 				}

// 				for {
// 					mu.Lock()

// 					job, opened := readTask()
// 					if !opened {
// 						mu.Unlock()
// 						return
// 					}

// 					if processCount.Load() >= 3 && !canceled.Load() {
// 						wg.Done()
// 						unlocked.Store(true)
// 						mu.Unlock()
// 						wg.Wait()
// 						cancel()
// 						canceled.Store(true)
// 					}

// 					processCount.Add(1)

// 					select {
// 					case <-ctx.Done():
// 						sendValue(Result{
// 							WorkerIndex: workerIndex,
// 							JobID:       job.ID,
// 							Status:      "canceled",
// 						})
// 					case <-time.After(0):
// 						if ctx.Err() != nil {
// 							sendValue(Result{
// 								WorkerIndex: workerIndex,
// 								JobID:       job.ID,
// 								Status:      "canceled",
// 							})
// 						} else {
// 							res := processTask(workerIndex, job)
// 							if res.Status == "failed" && job.Attempt < 3 {
// 								select {
// 								case <-time.After(0):
// 									if ctx.Err() != nil {
// 										res.Status = "canceled"
// 										sendValue(res)
// 										mu.Unlock()
// 									} else {
// 										job.Attempt += 1
// 										sendRetry(job)
// 										mu.Unlock()
// 									}
// 								case <-ctx.Done():
// 									res.Status = "canceled"
// 									sendValue(res)

// 								}
// 							} else {
// 								sendValue(res)
// 							}
// 						}
// 					}
// 					if !unlocked.Load() {
// 						mu.Unlock()
// 					}
// 				}
// 			}
// 			resultSlice := make([]Result, 0, len(tt.tasks))

// 			resultCb := func(r Result) {
// 				resultCbCallCount += 1
// 				resultSlice = append(resultSlice, r)
// 			}

// 			done := make(chan struct{})

// 			go func() {
// 				worker.New(
// 					ctx,
// 					tt.tasks,
// 					tt.workersCount,
// 					processCb,
// 					resultCb,
// 				)
// 				close(done)
// 			}()

// 			select {
// 			case <-done:
// 			case <-time.After(3 * time.Second):
// 				t.Fatalf("function didn't finish in 3 seconds")
// 			}

// 			if tt.workersCount != int(processCbCallCount.Load()) {
// 				t.Errorf(
// 					"expected workers count to be %d but got %d",
// 					tt.workersCount,
// 					processCbCallCount.Load(),
// 				)
// 			}

// 			if tt.wantProcessTaskCallCount != int(processTaskCount.Load()) {
// 				t.Errorf(
// 					"expected process task count to be %d but got %d",
// 					tt.wantProcessTaskCallCount,
// 					processTaskCount.Load(),
// 				)
// 			}

// 			if resultCbCallCount != tt.wantResultCbCallCount {
// 				t.Errorf(
// 					"expected result cb count to be %d but got %d",
// 					tt.wantResultCbCallCount,
// 					resultCbCallCount,
// 				)
// 			}

// 			if len(resultSlice) != tt.wantResultLen {
// 				t.Errorf(
// 					"expected len of results to be %d but got %d",
// 					len(tt.tasks),
// 					len(resultSlice),
// 				)
// 			}

// 			completedCount := 0
// 			canceledCount := 0
// 			for _, r := range resultSlice {
// 				if r.Status == "completed" {
// 					completedCount++
// 				}
// 				if r.Status == "canceled" {
// 					canceledCount++
// 				}
// 			}

// 			if tt.wantCompletedCount != completedCount {
// 				t.Errorf(
// 					"expected amount of completed tasks to be %d but got %d",
// 					tt.wantCompletedCount,
// 					completedCount,
// 				)
// 			}

// 			if tt.wantCanceledCount != canceledCount {
// 				t.Errorf(
// 					"expected amount of canceled tasks to be %d but got %d",
// 					tt.wantCanceledCount,
// 					canceledCount,
// 				)
// 			}

// 			resultMap := map[int]int{}
// 			for _, r := range resultSlice {
// 				resultMap[r.JobID] = resultMap[r.JobID] + 1
// 			}

// 			if !reflect.DeepEqual(resultMap, tt.wantTaskMap) {
// 				t.Errorf(
// 					"expected result's ids to be %v\n but got %v",
// 					tt.wantTaskMap,
// 					resultMap,
// 				)
// 			}
// 		})
// 	}
// }
