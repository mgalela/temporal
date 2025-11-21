# Cara Kerja Code Temporal Server - Dokumentasi Detil

## Daftar Isi
1. [Ringkasan Eksekusi](#ringkasan-eksekusi)
2. [Flow Eksekusi Workflow End-to-End](#flow-eksekusi-workflow-end-to-end)
3. [Mekanisme Event Sourcing](#mekanisme-event-sourcing)
4. [Sistem Sharding dan Partitioning](#sistem-sharding-dan-partitioning)
5. [Queue Processing Architecture](#queue-processing-architecture)
6. [State Machine Management](#state-machine-management)
7. [Persistence Layer](#persistence-layer)
8. [Task Routing dan Matching](#task-routing-dan-matching)
9. [Mekanisme Retry dan Failure Handling](#mekanisme-retry-dan-failure-handling)
10. [Replication dan Multi-Cluster](#replication-dan-multi-cluster)

---

## Ringkasan Eksekusi

Temporal Server adalah platform untuk **durable execution** - sistem yang menjamin eksekusi workflow akan terus berjalan dengan benar meskipun terjadi kegagalan infrastruktur. Ini dicapai melalui kombinasi beberapa teknik:

- **Event Sourcing**: Setiap perubahan state dicatat sebagai event immutable
- **Deterministic Replay**: Workflow di-replay dari history untuk merekonstruksi state
- **Sharding**: Eksekusi workflow di-partisi untuk scalability
- **Queue-based Task Distribution**: Task didistribusikan melalui durable queue
- **At-least-once Delivery**: Sistem menjamin setiap task akan dieksekusi minimal sekali

---

## Flow Eksekusi Workflow End-to-End

### 1. Workflow Start Request

**Entry Point**: `service/frontend/workflow_handler.go:StartWorkflowExecution()`

```
Client → Frontend Service (gRPC Port 7233)
         ↓
     [Validasi Request]
         ↓
     [Namespace Resolution]
         ↓
     [Authorization Check]
         ↓
     [Route ke History Service]
```

**Proses Detail**:

1. **Frontend Service menerima request**:
   - Validasi workflow ID, task queue name, workflow type
   - Resolve namespace dari registry (in-memory cache dengan refresh periodik)
   - Check authorization berdasarkan JWT token atau mTLS certificate
   - Rate limiting check berdasarkan namespace quota

2. **Frontend menentukan shard target**:
   ```go
   // Algoritma sharding
   shardID = hash(namespaceID, workflowID) % numShards
   ```
   - Number of shards ditentukan saat cluster creation (tidak bisa diubah)
   - Hash function: MurmurHash3 untuk distribusi uniform

3. **Forward request ke History Service**:
   - Lookup shard owner melalui Ringpop membership
   - gRPC call ke History Service yang memiliki shard tersebut
   - Retry otomatis jika shard sedang transfer ownership

### 2. History Service - Workflow Creation

**Location**: `service/history/api/startworkflow/starter.go`

**Flow**:
```
History RPC Handler
    ↓
[Load Shard Context]
    ↓
[Acquire Shard Lock]
    ↓
[Create MutableState]
    ↓
[Generate Events]
    ↓
[Persist to Database + Create Tasks]
    ↓
[Release Lock]
    ↓
[Return Workflow Run ID]
```

**Detail Persistence Transaction**:

```go
// Pseudo-code dari actual implementation
func (s *Shard) CreateWorkflow(request) error {
    // 1. Generate Event IDs
    nextEventID := 1

    // 2. Create Initial Events
    events := []*HistoryEvent{
        {EventID: 1, EventType: WorkflowExecutionStarted, ...},
    }

    // 3. Create MutableState (in-memory representation)
    mutableState := NewMutableState()
    mutableState.ApplyEvents(events)

    // 4. Generate Tasks
    tasks := []Task{
        &WorkflowTask{
            TaskQueue: request.TaskQueue,
            ScheduledEventID: 1,
        },
    }

    // 5. TRANSACTION START
    tx := db.BeginTransaction()

    // 5a. Insert execution record
    tx.CreateWorkflowExecution(mutableState.GetExecutionInfo())

    // 5b. Append history events
    tx.AppendHistoryEvents(events)

    // 5c. Insert tasks ke Transfer Queue
    tx.CreateTasks(tasks)

    // 5d. COMMIT
    tx.Commit()

    // 6. Update in-memory cache
    s.mutableStateCache.Put(workflowKey, mutableState)

    return nil
}
```

**Critical Points**:
- **Atomicity**: Events + Tasks harus di-commit dalam satu transaksi
- **Conditional Update**: Menggunakan version check untuk mencegah race condition
- **Task Duplication**: Karena at-least-once semantics, task bisa duplikat (idempotency penting!)

### 3. Transfer Queue Processing

**Location**: `service/history/queues/executable.go`

Queue processor berjalan sebagai background goroutine di setiap shard:

```go
// Simplified queue processor loop
func (p *transferQueueProcessor) run() {
    for {
        // 1. Fetch batch of tasks from database
        tasks := p.readTasksFromDB(batchSize)

        // 2. Process each task
        for _, task := range tasks {
            p.processTask(task)
        }

        // 3. Update checkpoint
        p.updateCheckpoint(lastTaskID)

        // 4. Sleep or wait for notification
        time.Sleep(pollInterval)
    }
}
```

**Task Processing**:

```go
func (p *transferQueueProcessor) processWorkflowTask(task *WorkflowTask) {
    // 1. Load MutableState dari cache atau database
    mutableState := p.loadMutableState(task.WorkflowID)

    // 2. Verify task masih valid (belum cancelled/completed)
    if !mutableState.IsWorkflowExecutionRunning() {
        return // Skip task
    }

    // 3. Forward task ke Matching Service
    err := p.matchingClient.AddWorkflowTask(context, &AddTaskRequest{
        TaskQueue: task.TaskQueue,
        Task: task,
    })

    // 4. Handle errors
    if err != nil {
        // Retry dengan exponential backoff
        p.retryQueue.Add(task)
    }
}
```

### 4. Matching Service - Task Queue Management

**Location**: `service/matching/matching_engine.go`

Matching Service mengelola task queue dengan partitioning untuk scalability:

```
TaskQueue: "my-task-queue"
    ├── Partition 0 (owned by matching-node-1)
    ├── Partition 1 (owned by matching-node-2)
    ├── Partition 2 (owned by matching-node-3)
    └── Partition 3 (owned by matching-node-4)
```

**Add Task Flow**:

```go
func (e *matchingEngine) AddWorkflowTask(task *Task) error {
    // 1. Determine partition
    partition := e.loadBalancer.PickPartition()

    // 2. Check if we own this partition
    if !e.ownsPartition(partition) {
        // Forward to correct matching node
        return e.forwardToPartitionOwner(partition, task)
    }

    // 3. Try immediate dispatch to waiting poller
    if poller := e.pollWaitList.Pop(); poller != nil {
        poller.responseChan <- task
        return nil
    }

    // 4. No waiting poller - persist to database
    return e.taskManager.PersistTask(task)
}
```

**Long Polling Mechanism**:

```go
func (e *matchingEngine) PollWorkflowTask(taskQueue string) (*Task, error) {
    // 1. Check local buffer first
    if task := e.taskBuffer.Pop(); task != nil {
        return task, nil
    }

    // 2. Register poller in wait list
    poller := &Poller{
        responseChan: make(chan *Task, 1),
        timeout: 60 * time.Second,
    }
    e.pollWaitList.Add(poller)

    // 3. Wait for task or timeout
    select {
    case task := <-poller.responseChan:
        return task, nil
    case <-time.After(poller.timeout):
        return nil, ErrTimeout
    }
}
```

### 5. Worker Polling dan Task Execution

**Worker Side** (menggunakan Temporal Go SDK):

```go
// Worker application code
func main() {
    c, _ := client.Dial(client.Options{
        HostPort: "localhost:7233",
    })

    w := worker.New(c, "my-task-queue", worker.Options{})

    // Register workflow implementation
    w.RegisterWorkflow(MyWorkflow)

    // Start polling (blocking call)
    w.Run()
}
```

**Internal Polling Loop** (dari SDK):

```go
func (w *Worker) pollWorkflowTask() {
    for {
        // 1. Long poll ke Matching Service
        task := w.service.PollWorkflowTaskQueue(&PollRequest{
            TaskQueue: w.taskQueue,
            Identity: w.identity,
        })

        // 2. Load workflow history
        history := w.service.GetWorkflowExecutionHistory(
            task.WorkflowExecution,
        )

        // 3. Replay workflow dari history
        decisions := w.replayWorkflow(history)

        // 4. Return decisions ke server
        w.service.RespondWorkflowTaskCompleted(&Response{
            TaskToken: task.TaskToken,
            Commands: decisions,
        })
    }
}
```

### 6. Workflow Task Completion

**Location**: `service/history/api/respondworkflowtaskcompleted/api.go`

```go
func (h *Handler) RespondWorkflowTaskCompleted(request) error {
    // 1. Load MutableState
    mutableState := h.loadMutableState(request.WorkflowID)

    // 2. Validate task token (prevent duplicates)
    if !mutableState.IsWorkflowTaskValid(request.TaskToken) {
        return ErrInvalidTaskToken
    }

    // 3. Process commands from worker
    for _, command := range request.Commands {
        switch command.Type {
        case CommandType_ScheduleActivity:
            h.processScheduleActivity(mutableState, command)
        case CommandType_StartTimer:
            h.processStartTimer(mutableState, command)
        case CommandType_CompleteWorkflow:
            h.processCompleteWorkflow(mutableState, command)
        }
    }

    // 4. Generate new events
    events := mutableState.FlushBufferedEvents()

    // 5. Persist (TRANSACTION)
    tx := db.BeginTransaction()
    tx.UpdateWorkflowExecution(mutableState)
    tx.AppendHistoryEvents(events)
    tx.CreateTasks(mutableState.GetTransferTasks())
    tx.Commit()

    return nil
}
```

**Command Processing - Schedule Activity**:

```go
func (ms *MutableStateImpl) AddActivityScheduledEvent(command) error {
    // 1. Generate event
    event := &HistoryEvent{
        EventID: ms.GetNextEventID(),
        EventType: EventType_ActivityTaskScheduled,
        Attributes: &ActivityTaskScheduledEventAttributes{
            ActivityID: command.ActivityID,
            ActivityType: command.ActivityType,
            TaskQueue: command.TaskQueue,
            ScheduleToCloseTimeout: command.Timeout,
        },
    }

    // 2. Add to pending activities
    ms.pendingActivities[command.ActivityID] = &ActivityInfo{
        ScheduledEventID: event.EventID,
        StartedEventID: common.EmptyEventID,
        State: ActivityStateScheduled,
    }

    // 3. Create transfer task
    task := &ActivityTask{
        TaskQueue: command.TaskQueue,
        ScheduledEventID: event.EventID,
    }
    ms.transferTasks = append(ms.transferTasks, task)

    // 4. Append event to history
    ms.hBuilder.AddEvent(event)

    return nil
}
```

---

## Mekanisme Event Sourcing

### Konsep Fundamental

**Event Sourcing** adalah pattern dimana state system **tidak disimpan langsung**, melainkan **direkonstruksi dari sequence of events**.

```
Traditional State Storage:
Database: { workflowState: "RUNNING", counter: 5, ... }

Event Sourcing:
Events: [
    {EventID:1, Type:WorkflowStarted},
    {EventID:2, Type:ActivityScheduled, ActivityID:"act1"},
    {EventID:3, Type:ActivityCompleted, ActivityID:"act1", Result:"42"},
    {EventID:4, Type:ActivityScheduled, ActivityID:"act2"},
    ...
]

State = Replay(Events)
```

### Implementation di Temporal

**History Storage**: `service/history/persistence/`

```go
// History disimpan sebagai tree of nodes
type HistoryNode struct {
    NodeID          int64          // Tree structure untuk pagination
    PrevNodeID      int64
    TransactionID   int64
    Events          []*HistoryEvent // Batch of events
}

// Database schema (simplified)
CREATE TABLE history_node (
    shard_id        INT,
    namespace_id    BINARY(16),
    workflow_id     VARCHAR(255),
    run_id          BINARY(16),
    node_id         BIGINT,
    prev_node_id    BIGINT,
    transaction_id  BIGINT,
    data            BLOB,           -- Serialized events
    data_encoding   VARCHAR(16),    -- proto3, json
    PRIMARY KEY (shard_id, namespace_id, workflow_id, run_id, node_id)
);
```

**Event Append** (Immutable Log):

```go
func (s *ExecutionStore) AppendHistoryEvents(request) error {
    // 1. Events NEVER diubah - hanya append
    // 2. TransactionID untuk versioning
    // 3. Batching untuk efficiency

    nodeID := s.getNextNodeID()

    historyNode := &HistoryNode{
        NodeID: nodeID,
        PrevNodeID: request.LastNodeID,
        TransactionID: request.TransactionID,
        Events: request.Events,
    }

    // Serialize events (protobuf)
    data := proto.Marshal(historyNode.Events)

    // Insert ke database
    _, err := db.Exec(`
        INSERT INTO history_node
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
    `, shardID, namespaceID, workflowID, runID,
       nodeID, prevNodeID, transactionID, data, "proto3")

    return err
}
```

**State Reconstruction** (Replay):

```go
func (ms *MutableStateImpl) ApplyEvents(events []*HistoryEvent) error {
    for _, event := range events {
        switch event.EventType {
        case EventType_WorkflowExecutionStarted:
            ms.executionInfo.State = WorkflowStateRunning
            ms.executionInfo.StartTime = event.EventTime

        case EventType_ActivityTaskScheduled:
            attrs := event.GetActivityTaskScheduledEventAttributes()
            ms.pendingActivities[attrs.ActivityID] = &ActivityInfo{
                ScheduledEventID: event.EventID,
                State: ActivityStateScheduled,
                ActivityType: attrs.ActivityType,
            }

        case EventType_ActivityTaskCompleted:
            attrs := event.GetActivityTaskCompletedEventAttributes()
            delete(ms.pendingActivities, attrs.ScheduledEventID)

        case EventType_WorkflowExecutionCompleted:
            ms.executionInfo.State = WorkflowStateCompleted
            ms.executionInfo.CloseTime = event.EventTime
        }
    }

    ms.nextEventID = events[len(events)-1].EventID + 1
    return nil
}
```

### Deterministic Replay

**Critical Requirement**: Workflow code HARUS deterministik!

```go
// ❌ NON-DETERMINISTIC (WRONG!)
func MyWorkflow(ctx workflow.Context) error {
    // rand.Intn() akan return value berbeda setiap replay!
    sleepDuration := time.Duration(rand.Intn(10)) * time.Second
    workflow.Sleep(ctx, sleepDuration)
    return nil
}

// ✅ DETERMINISTIC (CORRECT!)
func MyWorkflow(ctx workflow.Context) error {
    // workflow.SideEffect() dicatat dalam history
    var sleepDuration time.Duration
    workflow.SideEffect(ctx, func(ctx workflow.Context) interface{} {
        return time.Duration(rand.Intn(10)) * time.Second
    }).Get(&sleepDuration)

    workflow.Sleep(ctx, sleepDuration)
    return nil
}
```

**Replay Verification**:

```go
// Server melakukan replay verification
func (h *HistoryBuilder) VerifyReplay(newEvent *HistoryEvent) error {
    expectedEvent := h.history[h.replayIndex]

    // Event type HARUS sama
    if newEvent.EventType != expectedEvent.EventType {
        return &NonDeterministicError{
            Expected: expectedEvent.EventType,
            Got: newEvent.EventType,
        }
    }

    // Attributes HARUS sama
    if !proto.Equal(newEvent.Attributes, expectedEvent.Attributes) {
        return &NonDeterministicError{...}
    }

    h.replayIndex++
    return nil
}
```

---

## Sistem Sharding dan Partitioning

### History Sharding

**Purpose**: Membagi workflow executions ke multiple processes untuk horizontal scalability.

**Sharding Strategy**:

```go
// Number of shards FIXED at cluster creation
numShards := 4096  // Common production value

// Deterministic shard assignment
func GetShardID(namespaceID, workflowID string) int {
    h := murmur3.New32()
    h.Write([]byte(namespaceID))
    h.Write([]byte(workflowID))
    hash := h.Sum32()

    return int(hash % uint32(numShards))
}
```

**Shard Ownership**:

```
History Service Cluster:
    Node 1: Owns shards [0-1023]
    Node 2: Owns shards [1024-2047]
    Node 3: Owns shards [2048-3071]
    Node 4: Owns shards [3072-4095]
```

**Shard Context** (`service/history/shard/context_impl.go`):

```go
type ContextImpl struct {
    shardID              int32
    rangeID              int64           // Fencing token
    executionManager     persistence.ExecutionManager
    transferQueueProcessor    queues.Queue
    timerQueueProcessor       queues.Queue

    // Cache untuk performance
    mutableStateCache    cache.Cache

    // Ownership
    ownershipLost        atomic.Bool
}
```

**Fencing dengan RangeID**:

```go
// Setiap shard punya monotonic RangeID
// RangeID di-increment setiap shard ownership change
func (s *ContextImpl) AcquireOwnership() error {
    // 1. Read current RangeID from database
    shardInfo, err := s.executionManager.GetShard(s.shardID)
    if err != nil {
        return err
    }

    // 2. Increment RangeID
    newRangeID := shardInfo.RangeID + 1

    // 3. Update dengan conditional write
    err = s.executionManager.UpdateShard(&UpdateShardRequest{
        ShardID: s.shardID,
        RangeID: newRangeID,
        PreviousRangeID: shardInfo.RangeID,  // Conditional!
    })

    if err != nil {
        return ErrShardOwnershipLost
    }

    // 4. Start queue processors dengan new RangeID
    s.rangeID = newRangeID
    s.startQueueProcessors()

    return nil
}

// Setiap database write includes RangeID check
func (s *ContextImpl) UpdateWorkflowExecution(request) error {
    request.RangeID = s.rangeID  // Attach current RangeID

    err := s.executionManager.UpdateWorkflowExecution(request)
    if err == ErrShardOwnershipLost {
        // Another node acquired ownership!
        s.ownershipLost.Store(true)
        s.stop()
    }
    return err
}
```

### Task Queue Partitioning (Matching Service)

```go
// Dynamic partitioning based on load
type TaskQueuePartition struct {
    taskQueue    string
    partitionID  int
    ownerHost    string

    // Task buffer untuk immediate dispatch
    taskBuffer   *ring.Buffer

    // Poller registry
    pollers      map[string]*PollerInfo
}

// Load-based partitioning
func (e *MatchingEngine) AddTask(taskQueue string, task *Task) error {
    // 1. Get partition count (dynamic!)
    partitions := e.getPartitionCount(taskQueue)

    // 2. Pick partition dengan least load
    partition := e.loadBalancer.PickWritePartition(
        taskQueue,
        partitions,
    )

    // 3. Forward jika bukan owner
    if partition.Owner != e.hostName {
        return e.forwardToHost(partition.Owner, task)
    }

    // 4. Add to local buffer
    return e.addTaskToPartition(partition, task)
}
```

---

## Queue Processing Architecture

Temporal menggunakan **4 tipe queue** untuk task distribution:

### 1. Transfer Queue (Immediate Tasks)

**Purpose**: Immediate task delivery (activities, workflow tasks, child workflows)

**Characteristics**:
- FIFO ordering per shard
- Low latency processing
- No scheduling - immediate dispatch

**Schema**:
```sql
CREATE TABLE transfer_tasks (
    shard_id         INT,
    task_id          BIGINT,      -- Monotonic per shard
    namespace_id     BINARY(16),
    workflow_id      VARCHAR(255),
    run_id           BINARY(16),
    task_type        INT,         -- WorkflowTask, ActivityTask, etc.
    task_data        BLOB,        -- Serialized task info
    visibility_time  TIMESTAMP,   -- Always NOW for transfer queue
    PRIMARY KEY (shard_id, task_id)
);
```

**Processing Loop**:

```go
func (p *transferQueueProcessor) processEventLoop() {
    checkpointTaskID := p.loadCheckpoint()

    for {
        // 1. Read batch
        tasks, err := p.readTasks(checkpointTaskID, batchSize)

        // 2. Process each task
        for _, task := range tasks {
            p.submitTask(task)  // Async submission to worker pool
        }

        // 3. Wait for completion
        p.waitForTaskCompletion(tasks)

        // 4. Update checkpoint
        checkpointTaskID = tasks[len(tasks)-1].TaskID
        p.updateCheckpoint(checkpointTaskID)

        // 5. Notify if new tasks available
        select {
        case <-p.notifyChan:
            continue  // Process immediately
        case <-time.After(100 * time.Millisecond):
            continue  // Polling fallback
        }
    }
}
```

### 2. Timer Queue (Scheduled Tasks)

**Purpose**: Time-based task scheduling (workflow timers, activity timeouts, retry delays)

**Characteristics**:
- Ordered by fire time
- Range scan untuk efficiency
- Automatic rescheduling for periodic tasks

**Schema**:
```sql
CREATE TABLE timer_tasks (
    shard_id         INT,
    visibility_time  TIMESTAMP,   -- Fire time
    task_id          BIGINT,
    namespace_id     BINARY(16),
    workflow_id      VARCHAR(255),
    run_id           BINARY(16),
    task_type        INT,         -- UserTimer, ActivityTimeout, etc.
    task_data        BLOB,
    PRIMARY KEY (shard_id, visibility_time, task_id)
);
```

**Processing**:

```go
func (p *timerQueueProcessor) processEventLoop() {
    for {
        now := time.Now()

        // 1. Range scan: visibility_time <= now
        tasks, err := p.readTasks(
            minVisibilityTime,
            now,
            batchSize,
        )

        // 2. Process fired timers
        for _, task := range tasks {
            p.processTimerTask(task)
        }

        // 3. Calculate next fire time
        nextTask := p.peekNextTask()
        if nextTask != nil {
            sleepDuration := nextTask.VisibilityTime.Sub(now)

            select {
            case <-time.After(sleepDuration):
                continue
            case <-p.notifyChan:
                continue  // New timer added
            }
        } else {
            time.Sleep(1 * time.Second)
        }
    }
}
```

**Timer Task Types**:

```go
const (
    TaskTypeUserTimer                // workflow.Sleep()
    TaskTypeActivityTimeout          // Activity ScheduleToClose timeout
    TaskTypeWorkflowTaskTimeout      // Workflow task timeout
    TaskTypeWorkflowTimeout          // Workflow execution timeout
    TaskTypeDeleteHistoryEvent       // Retention-based deletion
    TaskTypeActivityRetry            // Activity retry backoff
)
```

### 3. Visibility Queue (Async Indexing)

**Purpose**: Asynchronous update ke visibility store (Elasticsearch)

**Why Separate Queue**:
- Visibility update tidak boleh block workflow execution
- Elasticsearch bisa down - workflow tetap jalan
- Batch updates untuk efficiency

```go
func (p *visibilityQueueProcessor) processTask(task *VisibilityTask) error {
    // 1. Load workflow execution info
    execution := p.loadExecution(task.WorkflowID, task.RunID)

    // 2. Build search document
    doc := &VisibilityDocument{
        NamespaceID: execution.NamespaceID,
        WorkflowID: execution.WorkflowID,
        WorkflowType: execution.WorkflowType,
        StartTime: execution.StartTime,
        CloseTime: execution.CloseTime,
        Status: execution.Status,
        SearchAttributes: execution.SearchAttributes,
    }

    // 3. Upsert to Elasticsearch
    err := p.visibilityStore.UpsertWorkflowExecution(doc)

    // 4. Retry on failure (with backoff)
    if err != nil {
        return err  // Task akan di-retry
    }

    return nil
}
```

### 4. Replication Queue (Multi-Cluster)

**Purpose**: Cross-cluster replication untuk multi-DC deployments

**Replication Event**:

```go
type ReplicationTask struct {
    TaskID           int64
    SourceCluster    string
    TargetClusters   []string

    // Replicated data
    Events           []*HistoryEvent
    NewRunEvents     []*HistoryEvent  // For continue-as-new
    VersionHistory   *VersionHistory   // Conflict resolution
}
```

**Processing**:

```go
func (p *replicationQueueProcessor) processTask(task *ReplicationTask) error {
    for _, targetCluster := range task.TargetClusters {
        // 1. Get remote client
        client := p.clusterMetadata.GetRemoteClient(targetCluster)

        // 2. Send replication message
        err := client.ReplicateEvents(&ReplicationRequest{
            Events: task.Events,
            VersionHistory: task.VersionHistory,
        })

        if err != nil {
            return err  // Retry
        }
    }

    return nil
}
```

---

## State Machine Management

### CHASM Framework

**CHASM** = Coordinated Heterogeneous Application State Machines

**Location**: `/chasm/tree.go` (94,000+ lines!)

**Konsep**:

```
Workflow Execution (Root State Machine)
    ├── Activity State Machine (child)
    │   ├── Scheduled → Started → Completed
    │   └── Retry Policy State
    ├── Child Workflow State Machine
    │   └── Waiting → Running → Completed
    ├── Timer State Machine
    │   └── Created → Fired
    └── Signal State Machine
        └── Received → Processed
```

**Component Tree**:

```go
type Component struct {
    // Tree structure
    Parent   *Component
    Children map[string]*Component

    // State machine definition
    Archetype  Archetype      // Type definition
    Execution  Execution      // Runtime instance

    // Metadata
    Path       string          // e.g., "workflow/activity/act-123"
    State      State           // Current state
}

type Archetype interface {
    // State machine definition
    GetStates() []State
    GetTransitions() []Transition

    // Task generation
    GetTasks(execution Execution) []Task
}
```

**State Transition**:

```go
func (c *Component) Transition(event Event) error {
    // 1. Validate transition legal
    currentState := c.State
    if !c.Archetype.IsValidTransition(currentState, event) {
        return ErrInvalidTransition
    }

    // 2. Apply state change
    newState := c.Archetype.GetNextState(currentState, event)
    c.State = newState

    // 3. Generate tasks
    tasks := c.Archetype.GetTasks(c.Execution)

    // 4. Record state change in history
    historyEvent := &HistoryEvent{
        EventType: c.getEventType(event),
        Attributes: c.getEventAttributes(event),
    }

    // 5. Propagate to children
    for _, child := range c.Children {
        child.OnParentStateChange(newState)
    }

    return nil
}
```

### MutableState Interface

**Location**: `service/history/workflow/mutable_state.go`

**Purpose**: In-memory representation of workflow execution state

**Interface** (200+ methods!):

```go
type MutableState interface {
    // Workflow lifecycle
    AddWorkflowExecutionStartedEvent(...)
    AddWorkflowExecutionCompletedEvent(...)

    // Activities
    AddActivityTaskScheduledEvent(...)
    AddActivityTaskStartedEvent(...)
    AddActivityTaskCompletedEvent(...)

    // Timers
    AddTimerStartedEvent(...)
    AddTimerFiredEvent(...)

    // Child workflows
    AddStartChildWorkflowExecutionInitiatedEvent(...)
    AddChildWorkflowExecutionStartedEvent(...)

    // State queries
    GetExecutionInfo() *WorkflowExecutionInfo
    GetExecutionState() *WorkflowExecutionState
    GetPendingActivities() map[int64]*ActivityInfo
    GetPendingTimers() map[string]*TimerInfo

    // History management
    GetNextEventID() int64
    FlushBufferedEvents() []*HistoryEvent
}
```

**Implementation Snippet**:

```go
type MutableStateImpl struct {
    executionInfo   *WorkflowExecutionInfo
    executionState  *WorkflowExecutionState

    // Pending items
    pendingActivities    map[int64]*ActivityInfo
    pendingTimers        map[string]*TimerInfo
    pendingChildWorkflows map[int64]*ChildWorkflowInfo
    pendingSignals       map[int64]*SignalInfo

    // History
    hBuilder         *HistoryBuilder
    nextEventID      int64

    // Tasks to generate
    transferTasks    []Task
    timerTasks       []Task
    visibilityTasks  []Task
}
```

---

## Persistence Layer

### Abstraction Layers

```
Application Code
    ↓
Persistence Interface (Go interfaces)
    ↓
Serialization Layer (Protobuf)
    ↓
Metrics Wrapper (Prometheus)
    ↓
Rate Limiter Wrapper
    ↓
Retry Wrapper
    ↓
Database Driver (Cassandra/MySQL/PostgreSQL/SQLite)
```

### Key Interfaces

```go
// Factory for creating stores
type DataStoreFactory interface {
    NewExecutionStore() (ExecutionStore, error)
    NewTaskStore() (TaskStore, error)
    NewMetadataStore() (MetadataStore, error)
    NewShardStore() (ShardStore, error)
    NewQueueV2() (QueueV2, error)
    Close()
}

// Workflow execution storage
type ExecutionStore interface {
    CreateWorkflowExecution(*CreateWorkflowExecutionRequest) error
    UpdateWorkflowExecution(*UpdateWorkflowExecutionRequest) error
    GetWorkflowExecution(*GetWorkflowExecutionRequest) (*GetWorkflowExecutionResponse, error)
    DeleteWorkflowExecution(*DeleteWorkflowExecutionRequest) error

    // History
    AppendHistoryEvents(*AppendHistoryEventsRequest) error
    ReadHistoryBranch(*ReadHistoryBranchRequest) (*ReadHistoryBranchResponse, error)
}

// Task queue storage
type TaskStore interface {
    CreateTasks(*CreateTasksRequest) error
    GetTasks(*GetTasksRequest) (*GetTasksResponse, error)
    CompleteTask(*CompleteTaskRequest) error
    CompleteTasksLessThan(*CompleteTasksLessThanRequest) error
}
```

### Conditional Updates (Optimistic Concurrency)

```go
type UpdateWorkflowExecutionRequest struct {
    // Condition: update only if current state matches
    Condition int64  // Previous NextEventID

    // New state
    UpdatedInfo  *WorkflowExecutionInfo
    NewEvents    []*HistoryEvent
    NewTasks     []Task
}

func (s *SQLExecutionStore) UpdateWorkflowExecution(req) error {
    result, err := db.Exec(`
        UPDATE executions
        SET
            execution_state = ?,
            next_event_id = ?,
            last_update_time = ?
        WHERE
            shard_id = ? AND
            namespace_id = ? AND
            workflow_id = ? AND
            run_id = ? AND
            next_event_id = ?  -- CONDITIONAL!
    `, newState, newNextEventID, now,
       shardID, namespaceID, workflowID, runID,
       req.Condition)  // Only update if matches!

    if result.RowsAffected == 0 {
        return &ConditionFailedError{
            Expected: req.Condition,
            Actual: s.getCurrentNextEventID(),
        }
    }

    return nil
}
```

### Serialization

**Protobuf Encoding**:

```go
func serializeWorkflowExecutionInfo(info *WorkflowExecutionInfo) ([]byte, error) {
    // Convert internal struct to protobuf
    proto := &persistencespb.WorkflowExecutionInfo{
        NamespaceId: info.NamespaceID,
        WorkflowId: info.WorkflowID,
        TaskQueue: info.TaskQueue,
        WorkflowTypeName: info.WorkflowType.Name,
        // ... 50+ fields
    }

    // Serialize to bytes
    data, err := proto.Marshal()
    return data, err
}
```

**Compression** (untuk large history):

```go
func compressHistoryEvents(events []*HistoryEvent) ([]byte, error) {
    // 1. Serialize to protobuf
    data, _ := proto.Marshal(&historypb.History{Events: events})

    // 2. Compress dengan zstd
    compressed := zstd.Compress(data)

    return compressed, nil
}
```

---

## Task Routing dan Matching

### Task Queue Hierarchy

```
Root Task Queue: "my-tasks"
    ├── Partition 0
    │   ├── Normal Priority Queue
    │   └── Sticky Queue (worker affinity)
    ├── Partition 1
    │   ├── Normal Priority Queue
    │   └── Sticky Queue
    └── Partition 2
        ├── Normal Priority Queue
        └── Sticky Queue
```

### Sticky Execution

**Purpose**: Route workflow tasks ke worker yang ter-akhir execute workflow tersebut (cache warm!)

```go
func (e *MatchingEngine) AddWorkflowTask(task *WorkflowTask) error {
    // 1. Check jika workflow punya sticky worker
    if stickyQueue := task.StickyTaskQueue; stickyQueue != "" {
        // Try sticky queue first (dengan timeout)
        ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
        defer cancel()

        err := e.addTaskToQueue(ctx, stickyQueue, task)
        if err == nil {
            return nil  // Success - fast path!
        }

        // Sticky timeout - fallback ke normal queue
    }

    // 2. Add to normal queue
    return e.addTaskToQueue(context.Background(), task.TaskQueue, task)
}
```

### Load Balancing

**Algorithm**: Weighted round-robin berdasarkan partition load

```go
func (lb *LoadBalancer) PickPartition() int {
    lb.mu.Lock()
    defer lb.mu.Unlock()

    // Get partition stats
    minLoad := math.MaxInt64
    selectedPartition := 0

    for i := 0; i < lb.numPartitions; i++ {
        load := lb.partitionLoads[i]
        if load < minLoad {
            minLoad = load
            selectedPartition = i
        }
    }

    // Update load
    lb.partitionLoads[selectedPartition]++

    return selectedPartition
}
```

---

## Mekanisme Retry dan Failure Handling

### Activity Retry Policy

```go
type RetryPolicy struct {
    InitialInterval    time.Duration  // e.g., 1s
    BackoffCoefficient float64        // e.g., 2.0
    MaximumInterval    time.Duration  // e.g., 60s
    MaximumAttempts    int32          // e.g., 10
    NonRetryableErrors []string       // e.g., ["InvalidArgument"]
}

func calculateNextRetry(policy *RetryPolicy, attempt int32) time.Duration {
    backoff := policy.InitialInterval *
               time.Duration(math.Pow(policy.BackoffCoefficient, float64(attempt)))

    if backoff > policy.MaximumInterval {
        backoff = policy.MaximumInterval
    }

    // Add jitter (10%)
    jitter := time.Duration(rand.Float64() * 0.1 * float64(backoff))
    return backoff + jitter
}
```

**Activity Retry Flow**:

```go
func (h *Handler) HandleActivityTaskCompleted(response) error {
    if response.Failed {
        activityInfo := h.getActivityInfo(response.ScheduledEventID)

        // Check retry policy
        if h.shouldRetry(activityInfo, response.Failure) {
            // Calculate backoff
            backoff := calculateNextRetry(
                activityInfo.RetryPolicy,
                activityInfo.Attempt,
            )

            // Schedule retry via timer queue
            h.addTimerTask(&TimerTask{
                TaskType: TaskTypeActivityRetry,
                VisibilityTime: time.Now().Add(backoff),
                ActivityID: activityInfo.ActivityID,
            })

            // Record retry event
            h.addEvent(&HistoryEvent{
                EventType: EventType_ActivityTaskFailed,
                Attributes: &ActivityTaskFailedEventAttributes{
                    Failure: response.Failure,
                    RetryState: RetryState_InProgress,
                },
            })

            return nil
        }

        // No more retries - fail permanently
        h.failActivity(activityInfo, response.Failure)
    }

    return nil
}
```

### Workflow Retry

**Difference dari Activity Retry**: Entire workflow di-restart dengan new run ID!

```go
func (h *Handler) HandleWorkflowExecutionFailed(failure) error {
    workflowInfo := h.getWorkflowExecutionInfo()

    if h.shouldRetryWorkflow(workflowInfo, failure) {
        // 1. Close current run
        h.addEvent(&HistoryEvent{
            EventType: EventType_WorkflowExecutionFailed,
            Attributes: &WorkflowExecutionFailedEventAttributes{
                Failure: failure,
                RetryState: RetryState_InProgress,
                NewRunID: generateRunID(),
            },
        })

        // 2. Calculate backoff
        backoff := calculateNextRetry(
            workflowInfo.RetryPolicy,
            workflowInfo.Attempt + 1,
        )

        // 3. Create new run (dengan timer)
        h.createNewRun(&CreateWorkflowRequest{
            WorkflowID: workflowInfo.WorkflowID,
            Attempt: workflowInfo.Attempt + 1,
            FirstWorkflowTaskBackoff: backoff,
        })
    }

    return nil
}
```

### Continue-As-New

**Purpose**: Reset workflow history untuk avoid unbounded growth

```go
func MyLongRunningWorkflow(ctx workflow.Context) error {
    iteration := 0

    for {
        // Process batch
        processBatch(ctx)

        iteration++

        // After 1000 iterations, continue-as-new
        if iteration >= 1000 {
            return workflow.NewContinueAsNewError(
                ctx,
                MyLongRunningWorkflow,  // Same workflow
                /* new args */,
            )
        }
    }
}
```

**Server-side Handling**:

```go
func (h *Handler) HandleContinueAsNew(request) error {
    // 1. Close current execution
    h.addEvent(&HistoryEvent{
        EventType: EventType_WorkflowExecutionContinuedAsNew,
        Attributes: &WorkflowExecutionContinuedAsNewEventAttributes{
            NewRunID: generateRunID(),
            WorkflowType: request.WorkflowType,
            TaskQueue: request.TaskQueue,
            Input: request.Input,
        },
    })

    // 2. Create new execution immediately
    h.createWorkflowExecution(&CreateWorkflowRequest{
        WorkflowID: currentWorkflowID,  // SAME workflow ID!
        RunID: newRunID,                // NEW run ID!
        WorkflowType: request.WorkflowType,
        ContinuedFrom: currentRunID,    // Link to previous run
    })

    return nil
}
```

---

## Replication dan Multi-Cluster

### Architecture

```
Cluster A (Primary)                    Cluster B (Standby)
    Frontend                               Frontend
        ↓                                      ↓
    History ──── Replication Queue ────→  History
        ↓                                      ↓
    Database A                             Database B
```

### Version History

**Purpose**: Conflict detection untuk concurrent updates di different clusters

```go
type VersionHistory struct {
    BranchToken []byte
    Items       []*VersionHistoryItem
}

type VersionHistoryItem struct {
    EventID  int64   // Last event at this version
    Version  int64   // Version number (cluster ID + counter)
}

// Example:
// Cluster A events: [1,2,3,4,5] → Version: 100005
// Cluster B events: [1,2,3,6,7] → Version: 200007
//
// Common ancestor: Event 3
// Divergence: Event 4 onwards
```

**Replication Event Processing**:

```go
func (h *ReplicationHandler) ApplyEvents(request) error {
    // 1. Load current version history
    currentHistory := h.getVersionHistory(request.WorkflowID)

    // 2. Check for conflicts
    if h.hasConflict(currentHistory, request.VersionHistory) {
        // Conflict resolution: last-write-wins by version
        if request.VersionHistory.GetLastVersion() >
           currentHistory.GetLastVersion() {
            // Remote wins - apply events
            h.rebuildFromRemoteHistory(request)
        } else {
            // Local wins - ignore remote events
            return nil
        }
    } else {
        // No conflict - append events
        h.appendEvents(request.Events)
    }

    // 3. Update version history
    h.updateVersionHistory(request.VersionHistory)

    return nil
}
```

### Failover

```go
func (c *ClusterMetadata) FailoverNamespace(namespace, targetCluster string) error {
    // 1. Update namespace config
    c.updateNamespaceActiveCluster(namespace, targetCluster)

    // 2. Drain replication queues
    c.drainReplicationQueue(namespace)

    // 3. Update global state
    c.broadcastNamespaceUpdate(namespace)

    // 4. Redirect traffic
    c.updateRoutingTable(namespace, targetCluster)

    return nil
}
```

---

## Ringkasan

Temporal Server adalah sistem terdistribusi yang kompleks dengan beberapa karakteristik unik:

1. **Event Sourcing**: State di-reconstruct dari immutable event log
2. **Sharding**: Horizontal scalability melalui fixed sharding
3. **Queue-based Architecture**: 4 tipe queue untuk different concerns
4. **Fencing**: RangeID untuk prevent split-brain
5. **Hierarchical State Machines**: CHASM framework untuk complex state management
6. **At-least-once Delivery**: Idempotency critical!
7. **Multi-layer Abstraction**: Interface-based design untuk flexibility

**Key Insight**: Complexity ini NECESSARY untuk provide durable execution guarantees!
