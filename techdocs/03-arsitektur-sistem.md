# Arsitektur Sistem Temporal Server

## Daftar Isi

1. [C4 Model - System Context](#c4-model---system-context)
2. [C4 Model - Container Diagram](#c4-model---container-diagram)
3. [C4 Model - Component Diagram](#c4-model---component-diagram)
4. [C4 Model - Code Diagram](#c4-model---code-diagram)
5. [Design Patterns](#design-patterns)
6. [Go Interface Patterns](#go-interface-patterns)
7. [Critical Parts](#critical-parts)
8. [Database Schema](#database-schema)
9. [Deployment Architecture](#deployment-architecture)

---

## C4 Model - System Context

### Level 1: System Context Diagram

```
┌─────────────────────────────────────────────────────────────────────┐
│                         SYSTEM CONTEXT                               │
└─────────────────────────────────────────────────────────────────────┘

                    ┌──────────────────────┐
                    │   Application        │
                    │   Developers         │
                    │                      │
                    │ (Build durable       │
                    │  applications)       │
                    └──────────┬───────────┘
                               │
                               │ SDK (Go/Java/Python/etc)
                               ▼
        ┌────────────────────────────────────────────┐
        │                                            │
        │         TEMPORAL SERVER                    │
        │                                            │
        │  Durable Execution Platform                │
        │  - Event Sourcing                          │
        │  - Workflow Orchestration                  │
        │  - Task Distribution                       │
        │  - State Management                        │
        │                                            │
        └────┬──────────┬──────────┬─────────────┬───┘
             │          │          │             │
             │          │          │             │
             ▼          ▼          ▼             ▼
    ┌────────────┐ ┌────────┐ ┌──────────┐ ┌──────────┐
    │ Database   │ │ Cache  │ │  Search  │ │ Archival │
    │            │ │ (Redis)│ │  Engine  │ │ Storage  │
    │ Cassandra/ │ │        │ │          │ │ (S3/GCS) │
    │ MySQL/     │ │        │ │ Elastic  │ │          │
    │ PostgreSQL │ │        │ │ search   │ │          │
    └────────────┘ └────────┘ └──────────┘ └──────────┘

         ▲                              ▲
         │                              │
         │                              │
    ┌────┴─────┐                  ┌─────┴──────┐
    │  Worker  │                  │   Admin    │
    │  Process │                  │   Tools    │
    │          │                  │   (tctl)   │
    │(Execute  │                  │            │
    │ workflow │                  └────────────┘
    │  code)   │
    └──────────┘
```

### Context Description

**Temporal Server** adalah platform terdistribusi yang menyediakan durable execution guarantees untuk aplikasi.

**Actors**:

1. **Application Developers**
   - Menulis workflow dan activity code
   - Deploy worker processes
   - Interact via SDK (Go, Java, Python, TypeScript, .NET, PHP)

2. **Worker Processes**
   - Hosted di infrastruktur developer
   - Poll untuk tasks
   - Execute workflow dan activity code
   - Report results kembali ke server

3. **Admin/Operators**
   - Manage cluster via tctl CLI
   - Monitor workflows
   - Perform operational tasks

**External Systems**:

1. **Database** (Cassandra/MySQL/PostgreSQL/SQLite)
   - Primary persistence layer
   - Stores: workflow executions, history events, tasks, metadata
   - Provides: consistency, durability

2. **Cache** (Optional - Redis)
   - Performance optimization
   - Caches: mutable state, namespace metadata
   - Reduces: database load

3. **Search Engine** (Optional - Elasticsearch)
   - Advanced visibility
   - Enables: complex queries, filtering, sorting
   - Indexes: workflow metadata, search attributes

4. **Archival Storage** (Optional - S3/GCS)
   - Long-term retention
   - Stores: old workflow histories
   - Reduces: primary database size

---

## C4 Model - Container Diagram

### Level 2: Container Diagram

```
┌───────────────────────────────────────────────────────────────────────┐
│                        TEMPORAL CLUSTER                                │
├───────────────────────────────────────────────────────────────────────┤
│                                                                         │
│   ┌─────────────────────────────────────────────────────────────┐    │
│   │  Frontend Service (Port 7233 gRPC, 7243 HTTP)               │    │
│   │  ─────────────────────────────────────────────              │    │
│   │  • API Gateway untuk client requests                        │    │
│   │  • Authentication & Authorization                           │    │
│   │  • Request validation & routing                             │    │
│   │  • Rate limiting                                            │    │
│   │  • Namespace management                                     │    │
│   │  • Nexus HTTP endpoint                                      │    │
│   └────────────┬────────────────────────────────────────────────┘    │
│                │                                                       │
│                │ gRPC                                                  │
│                ▼                                                       │
│   ┌─────────────────────────────────────────────────────────────┐    │
│   │  History Service (Port 7234) - SHARDED                      │    │
│   │  ───────────────────────────────────────                    │    │
│   │  • Workflow execution engine (core!)                        │    │
│   │  • Event sourcing & state management                        │    │
│   │  • Mutable state management                                 │    │
│   │  • Queue processing (Transfer/Timer/Visibility/Replication) │    │
│   │  • History event persistence                                │    │
│   │  • Shard ownership management                               │    │
│   │                                                              │    │
│   │  ┌─────────┐  ┌─────────┐  ┌─────────┐  ┌─────────┐        │    │
│   │  │ Shard 0 │  │ Shard 1 │  │ Shard 2 │  │ Shard N │        │    │
│   │  └─────────┘  └─────────┘  └─────────┘  └─────────┘        │    │
│   └────────────┬────────────────────────────────────────────────┘    │
│                │                                                       │
│                │ gRPC                                                  │
│                ▼                                                       │
│   ┌─────────────────────────────────────────────────────────────┐    │
│   │  Matching Service (Port 7235) - PARTITIONED                 │    │
│   │  ────────────────────────────────────────                   │    │
│   │  • Task queue management                                    │    │
│   │  • Worker polling (long-poll)                               │    │
│   │  • Task dispatching                                         │    │
│   │  • Load balancing across partitions                         │    │
│   │  • Sticky task queue routing                                │    │
│   │                                                              │    │
│   │  ┌──────────┐  ┌──────────┐  ┌──────────┐                  │    │
│   │  │ Part 0   │  │ Part 1   │  │ Part N   │                  │    │
│   │  └──────────┘  └──────────┘  └──────────┘                  │    │
│   └────────────┬────────────────────────────────────────────────┘    │
│                │                                                       │
│                │                                                       │
│                ▼                                                       │
│   ┌─────────────────────────────────────────────────────────────┐    │
│   │  Worker Service (Port 7239)                                 │    │
│   │  ──────────────────────────                                 │    │
│   │  • Internal background workers                              │    │
│   │  • Replicator (cross-cluster sync)                          │    │
│   │  • Batcher (batch operations)                               │    │
│   │  • Scanner (cleanup & maintenance)                          │    │
│   │  • Scheduler (scheduled workflows)                          │    │
│   │  • DLQ processor                                            │    │
│   └─────────────────────────────────────────────────────────────┘    │
│                                                                         │
│                                                                         │
│   ┌─────────────────────────────────────────────────────────────┐    │
│   │  Persistence Layer                                          │    │
│   │  ─────────────────                                          │    │
│   │                                                              │    │
│   │  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐     │    │
│   │  │ Execution    │  │ Task         │  │ Metadata     │     │    │
│   │  │ Store        │  │ Store        │  │ Store        │     │    │
│   │  │              │  │              │  │              │     │    │
│   │  │ - Workflows  │  │ - Transfer   │  │ - Namespaces │     │    │
│   │  │ - History    │  │ - Timer      │  │ - Cluster    │     │    │
│   │  │ - Events     │  │ - Visibility │  │   Config     │     │    │
│   │  └──────┬───────┘  └──────┬───────┘  └──────┬───────┘     │    │
│   │         │                  │                  │             │    │
│   │         └──────────────────┴──────────────────┘             │    │
│   │                            ▼                                │    │
│   │              ┌──────────────────────────┐                  │    │
│   │              │  Database Abstraction    │                  │    │
│   │              │  ────────────────────    │                  │    │
│   │              │  • SQL / NoSQL           │                  │    │
│   │              │  • Serialization         │                  │    │
│   │              │  • Metrics wrapper       │                  │    │
│   │              │  • Rate limiting         │                  │    │
│   │              └────────────┬─────────────┘                  │    │
│   │                           │                                │    │
│   └───────────────────────────┼────────────────────────────────┘    │
│                               │                                      │
└───────────────────────────────┼──────────────────────────────────────┘
                                ▼
              ┌───────────────────────────────┐
              │    Physical Database          │
              │                               │
              │  Cassandra / MySQL /          │
              │  PostgreSQL / SQLite          │
              └───────────────────────────────┘


     External Clients                    External Workers
           │                                    │
           │ gRPC/HTTP                          │ gRPC (Poll)
           ▼                                    ▼
    ┌─────────────┐                      ┌──────────┐
    │   SDK       │                      │  Worker  │
    │             │                      │  Process │
    │ Go/Java/    │                      │          │
    │ Python/etc  │                      │ (User    │
    └─────────────┘                      │  Code)   │
                                         └──────────┘
```

### Container Responsibilities

#### 1. Frontend Service
- **Entry point** untuk semua client requests
- **Stateless** - bisa scale horizontal tanpa koordinasi
- **Routing**: Hash-based routing ke History shards
- **API**: gRPC (workflow operations), HTTP (Nexus)

#### 2. History Service
- **Core execution engine** - paling complex!
- **Stateful** - owns workflow execution state
- **Sharded**: Fixed sharding (determined at cluster creation)
- **Event sourcing**: Append-only history log
- **Queue processing**: Background task processing

#### 3. Matching Service
- **Task queue broker** antara server dan workers
- **Long-polling**: Efficient task distribution
- **Partitioned**: Dynamic partitioning untuk scalability
- **Sticky routing**: Worker affinity untuk performance

#### 4. Worker Service
- **Internal workers** untuk cluster operations
- **Not user workflows** - system maintenance only
- **Replication**: Cross-cluster sync
- **Batch ops**: Admin operations

---

## C4 Model - Component Diagram

### Level 3: Component Diagram - History Service

```
┌────────────────────────────────────────────────────────────────────────┐
│                         HISTORY SERVICE                                 │
├────────────────────────────────────────────────────────────────────────┤
│                                                                          │
│  ┌────────────────────────────────────────────────────────────────┐   │
│  │  RPC Handlers Layer (/api/)                                    │   │
│  │  ──────────────────────────                                    │   │
│  │                                                                 │   │
│  │  ┌─────────────┐  ┌──────────────┐  ┌─────────────────┐      │   │
│  │  │StartWorkflow│  │RespondTask   │  │Signal/Query/    │      │   │
│  │  │Handler      │  │Handler       │  │Update Handlers  │      │   │
│  │  └──────┬──────┘  └──────┬───────┘  └────────┬────────┘      │   │
│  │         │                │                    │               │   │
│  └─────────┼────────────────┼────────────────────┼───────────────┘   │
│            │                │                    │                    │
│            ▼                ▼                    ▼                    │
│  ┌─────────────────────────────────────────────────────────────┐    │
│  │  Shard Controller (/shard/)                                 │    │
│  │  ──────────────────────────                                 │    │
│  │  • Shard lifecycle management                               │    │
│  │  • RangeID-based fencing                                    │    │
│  │  • Ownership acquisition/release                            │    │
│  │  • Membership integration (Ringpop)                         │    │
│  │                                                              │    │
│  │  ┌────────────┐  ┌────────────┐  ┌────────────┐           │    │
│  │  │ Context    │  │ Context    │  │ Context    │           │    │
│  │  │ (Shard 0)  │  │ (Shard 1)  │  │ (Shard N)  │           │    │
│  │  │            │  │            │  │            │           │    │
│  │  │ RangeID: X │  │ RangeID: Y │  │ RangeID: Z │           │    │
│  │  └─────┬──────┘  └─────┬──────┘  └─────┬──────┘           │    │
│  └────────┼───────────────┼───────────────┼────────────────────┘    │
│           │               │               │                         │
│           ▼               ▼               ▼                         │
│  ┌──────────────────────────────────────────────────────────────┐  │
│  │  Workflow State Machine Layer (/workflow/)                   │  │
│  │  ─────────────────────────────────────────                   │  │
│  │                                                               │  │
│  │  ┌────────────────────────────────────────────────┐         │  │
│  │  │  MutableState (Interface - 200+ methods!)      │         │  │
│  │  │  ────────────────────────────────────────      │         │  │
│  │  │  • In-memory workflow state representation     │         │  │
│  │  │  • Event application & generation              │         │  │
│  │  │  • Command processing                          │         │  │
│  │  │  • Task generation                             │         │  │
│  │  │  • State queries                               │         │  │
│  │  │                                                 │         │  │
│  │  │  Implementation: MutableStateImpl              │         │  │
│  │  │  ─────────────────────────────────             │         │  │
│  │  │  - executionInfo                               │         │  │
│  │  │  - pendingActivities: map[int64]ActivityInfo   │         │  │
│  │  │  - pendingTimers: map[string]TimerInfo         │         │  │
│  │  │  - pendingChildWorkflows                       │         │  │
│  │  │  - historyBuilder                              │         │  │
│  │  │  - transferTasks: []Task                       │         │  │
│  │  │  - timerTasks: []Task                          │         │  │
│  │  └────────────────────────────────────────────────┘         │  │
│  │                                                               │  │
│  │  ┌────────────────────────────────────────────────┐         │  │
│  │  │  History Builder                               │         │  │
│  │  │  ───────────────                               │         │  │
│  │  │  • Event ID management                         │         │  │
│  │  │  • Event buffering                             │         │  │
│  │  │  • Replay verification                         │         │  │
│  │  └────────────────────────────────────────────────┘         │  │
│  │                                                               │  │
│  └───────────────────────────────┬───────────────────────────────┘  │
│                                  │                                  │
│                                  ▼                                  │
│  ┌──────────────────────────────────────────────────────────────┐  │
│  │  CHASM Framework (/chasm/ & /hsm/)                           │  │
│  │  ─────────────────────────────────                           │  │
│  │  Hierarchical State Machine Framework                        │  │
│  │                                                               │  │
│  │  Component Tree:                                             │  │
│  │  ────────────────                                            │  │
│  │  Root (Workflow Execution)                                   │  │
│  │    ├── Activity State Machines                              │  │
│  │    ├── Timer State Machines                                 │  │
│  │    ├── Child Workflow State Machines                        │  │
│  │    ├── Signal State Machines                                │  │
│  │    └── Update State Machines                                │  │
│  │                                                               │  │
│  │  • Archetype: State machine type definition                 │  │
│  │  • Execution: Runtime instance                              │  │
│  │  • Transitions: State change logic                          │  │
│  │  • Task generation: From state changes                      │  │
│  └──────────────────────────────────────────────────────────────┘  │
│                                                                     │
│  ┌──────────────────────────────────────────────────────────────┐  │
│  │  Queue Processing Layer (/queues/)                          │  │
│  │  ──────────────────────────────────                          │  │
│  │                                                               │  │
│  │  ┌────────────┐  ┌────────────┐  ┌────────────┐            │  │
│  │  │ Transfer   │  │ Timer      │  │ Visibility │            │  │
│  │  │ Queue      │  │ Queue      │  │ Queue      │            │  │
│  │  │ Processor  │  │ Processor  │  │ Processor  │            │  │
│  │  │            │  │            │  │            │            │  │
│  │  │ Immediate  │  │ Scheduled  │  │ Async      │            │  │
│  │  │ tasks      │  │ tasks      │  │ indexing   │            │  │
│  │  └────────────┘  └────────────┘  └────────────┘            │  │
│  │                                                               │  │
│  │  Common Queue Interface:                                     │  │
│  │  ────────────────────────                                    │  │
│  │  • readTasks() - Fetch batch from DB                        │  │
│  │  • processTask() - Execute task logic                       │  │
│  │  • updateCheckpoint() - Track progress                      │  │
│  │  • Category-based processing                                │  │
│  └──────────────────────────────────────────────────────────────┘  │
│                                                                     │
│  ┌──────────────────────────────────────────────────────────────┐  │
│  │  Cache Layer                                                 │  │
│  │  ───────────                                                 │  │
│  │  • MutableState cache (LRU)                                 │  │
│  │  • Reduces DB reads for hot workflows                       │  │
│  │  • Invalidation on updates                                  │  │
│  └──────────────────────────────────────────────────────────────┘  │
│                                                                     │
│                              │                                      │
│                              ▼                                      │
│  ┌──────────────────────────────────────────────────────────────┐  │
│  │  Persistence Client                                          │  │
│  │  ──────────────────                                          │  │
│  │  • ExecutionStore: Workflows, events, state                 │  │
│  │  • TaskStore: Transfer/Timer/Visibility tasks               │  │
│  │  • Transactional updates with conditional writes            │  │
│  └──────────────────────────────────────────────────────────────┘  │
│                                                                     │
└─────────────────────────────────────────────────────────────────────┘
```

### Data Flow - Start Workflow

```
1. RPC Handler (StartWorkflowHandler)
        ↓
   Determine ShardID = hash(namespaceID, workflowID) % numShards
        ↓
2. Shard Controller
        ↓
   Check shard ownership (RangeID validation)
        ↓
3. Create MutableState (in-memory)
        ↓
   - Initialize executionInfo
   - Generate WorkflowExecutionStarted event
   - Create WorkflowTask for transfer queue
        ↓
4. Persistence Transaction
        ↓
   BEGIN TRANSACTION
     - INSERT execution record
     - APPEND history events
     - INSERT transfer task
   COMMIT (with RangeID check!)
        ↓
5. Update Cache
        ↓
   Cache.Put(workflowKey, mutableState)
        ↓
6. Notify Queue Processor
        ↓
   Transfer queue picks up task → forwards to Matching
```

---

## C4 Model - Code Diagram

### Level 4: Code Structure - MutableState

```go
┌────────────────────────────────────────────────────────────────┐
│  MutableState Interface                                        │
│  (service/history/workflow/mutable_state.go)                   │
├────────────────────────────────────────────────────────────────┤
│                                                                 │
│  // Lifecycle methods                                          │
│  AddWorkflowExecutionStartedEvent(...)                         │
│  AddWorkflowExecutionCompletedEvent(...)                       │
│  AddWorkflowExecutionFailedEvent(...)                          │
│  AddWorkflowExecutionCanceledEvent(...)                        │
│  AddWorkflowExecutionTerminatedEvent(...)                      │
│  AddContinueAsNewEvent(...)                                    │
│                                                                 │
│  // Workflow task methods                                      │
│  AddWorkflowTaskScheduledEvent(...)                            │
│  AddWorkflowTaskStartedEvent(...)                              │
│  AddWorkflowTaskCompletedEvent(...)                            │
│  AddWorkflowTaskFailedEvent(...)                               │
│                                                                 │
│  // Activity methods                                           │
│  AddActivityTaskScheduledEvent(...)                            │
│  AddActivityTaskStartedEvent(...)                              │
│  AddActivityTaskCompletedEvent(...)                            │
│  AddActivityTaskFailedEvent(...)                               │
│  AddActivityTaskTimedOutEvent(...)                             │
│  AddActivityTaskCanceledEvent(...)                             │
│                                                                 │
│  // Timer methods                                              │
│  AddTimerStartedEvent(...)                                     │
│  AddTimerFiredEvent(...)                                       │
│  AddTimerCanceledEvent(...)                                    │
│                                                                 │
│  // Child workflow methods                                     │
│  AddStartChildWorkflowExecutionInitiatedEvent(...)             │
│  AddChildWorkflowExecutionStartedEvent(...)                    │
│  AddChildWorkflowExecutionCompletedEvent(...)                  │
│  AddChildWorkflowExecutionFailedEvent(...)                     │
│                                                                 │
│  // Signal methods                                             │
│  AddWorkflowExecutionSignaledEvent(...)                        │
│                                                                 │
│  // State queries                                              │
│  GetExecutionInfo() *WorkflowExecutionInfo                     │
│  GetExecutionState() *WorkflowExecutionState                   │
│  GetPendingActivities() map[int64]*ActivityInfo                │
│  GetPendingTimers() map[string]*TimerInfo                      │
│  GetPendingChildWorkflows() map[int64]*ChildWorkflowInfo       │
│  GetNextEventID() int64                                        │
│  IsWorkflowExecutionRunning() bool                             │
│                                                                 │
│  // Task generation                                            │
│  GetTransferTasks() []tasks.Task                               │
│  GetTimerTasks() []tasks.Task                                  │
│  GetVisibilityTasks() []tasks.Task                             │
│                                                                 │
│  // History management                                         │
│  FlushBufferedEvents() []*historypb.HistoryEvent               │
│  HasBufferedEvents() bool                                      │
│                                                                 │
└────────────────────────────────────────────────────────────────┘
                            │
                            │ implements
                            ▼
┌────────────────────────────────────────────────────────────────┐
│  MutableStateImpl Struct                                       │
│  (service/history/workflow/mutable_state_impl.go)              │
├────────────────────────────────────────────────────────────────┤
│                                                                 │
│  type MutableStateImpl struct {                                │
│      // Core execution info                                    │
│      executionInfo    *persistencespb.WorkflowExecutionInfo    │
│      executionState   *persistencespb.WorkflowExecutionState   │
│                                                                 │
│      // Pending activities                                     │
│      pendingActivities map[int64]*persistencespb.ActivityInfo  │
│                                                                 │
│      // Pending timers                                         │
│      pendingTimers     map[string]*persistencespb.TimerInfo    │
│                                                                 │
│      // Pending child workflows                                │
│      pendingChildWorkflows map[int64]*persistencespb.          │
│                                          ChildExecutionInfo     │
│                                                                 │
│      // Pending signals                                        │
│      pendingSignals    map[int64]*persistencespb.SignalInfo    │
│                                                                 │
│      // History builder                                        │
│      hBuilder          *HistoryBuilder                         │
│      nextEventID       int64                                   │
│                                                                 │
│      // Tasks to be persisted                                  │
│      transferTasks     []tasks.Task                            │
│      timerTasks        []tasks.Task                            │
│      visibilityTasks   []tasks.Task                            │
│      replicationTasks  []tasks.Task                            │
│                                                                 │
│      // Dependencies                                           │
│      shard             shard.Context                           │
│      clusterMetadata   cluster.Metadata                        │
│      namespaceRegistry namespace.Registry                      │
│      logger            log.Logger                              │
│  }                                                              │
│                                                                 │
└────────────────────────────────────────────────────────────────┘
```

### Key Method Implementation Example

```go
// AddActivityTaskScheduledEvent implementation
func (ms *MutableStateImpl) AddActivityTaskScheduledEvent(
    workflowTaskCompletedEventID int64,
    command *commandpb.ScheduleActivityTaskCommandAttributes,
) (*historypb.HistoryEvent, *persistencespb.ActivityInfo, error) {

    // 1. Validate state
    if !ms.IsWorkflowExecutionRunning() {
        return nil, nil, serviceerror.NewInternal("workflow not running")
    }

    // 2. Generate event
    event := ms.hBuilder.AddActivityTaskScheduledEvent(
        workflowTaskCompletedEventID,
        command,
    )

    // 3. Create activity info (pending state)
    ai := &persistencespb.ActivityInfo{
        Version:              ms.GetCurrentVersion(),
        ScheduledEventId:     event.GetEventId(),
        ScheduledTime:        event.GetEventTime(),
        StartedEventId:       common.EmptyEventID,
        ActivityId:           command.GetActivityId(),
        ActivityType:         command.GetActivityType(),
        TaskQueue:            command.GetTaskQueue(),
        ScheduleToStartTimeout: command.GetScheduleToStartTimeout(),
        ScheduleToCloseTimeout: command.GetScheduleToCloseTimeout(),
        StartToCloseTimeout:    command.GetStartToCloseTimeout(),
        HeartbeatTimeout:       command.GetHeartbeatTimeout(),
        RetryPolicy:            command.GetRetryPolicy(),
    }

    // 4. Store in pending activities
    ms.pendingActivities[ai.ScheduledEventId] = ai

    // 5. Generate transfer task (to be dispatched to Matching)
    task := &tasks.ActivityTask{
        WorkflowKey:      ms.GetWorkflowKey(),
        TaskID:           ms.shard.GenerateTaskID(),
        TaskQueue:        command.GetTaskQueue().GetName(),
        ScheduledEventID: event.GetEventId(),
    }
    ms.transferTasks = append(ms.transferTasks, task)

    // 6. Generate visibility task (async indexing)
    visTask := &tasks.UpsertWorkflowSearchAttributesTask{
        WorkflowKey: ms.GetWorkflowKey(),
        TaskID:      ms.shard.GenerateTaskID(),
    }
    ms.visibilityTasks = append(ms.visibilityTasks, visTask)

    return event, ai, nil
}
```

---

## Design Patterns

### 1. Event Sourcing Pattern

**Implementation**: Core architecture pattern

```
┌─────────────────────────────────────────────────┐
│  Event Sourcing Architecture                    │
└─────────────────────────────────────────────────┘

State Management:
   Current State = Replay(Event Log)

┌──────────────┐
│ Event Store  │  (Append-only, immutable)
│ ────────────│
│ Event 1: WorkflowStarted
│ Event 2: ActivityScheduled
│ Event 3: ActivityCompleted
│ Event 4: TimerStarted
│ Event 5: WorkflowCompleted
└──────────────┘
       │
       │ Replay
       ▼
┌──────────────┐
│ Mutable      │  (Reconstructed in-memory)
│ State        │
└──────────────┘
```

**Benefits**:
- **Audit trail**: Complete history of all changes
- **Time travel**: Replay to any point in time
- **Debugging**: Inspect exact event sequence
- **Recovery**: Rebuild state from events

**Code Location**: `service/history/workflow/mutable_state_impl.go`

### 2. CQRS (Command Query Responsibility Segregation)

**Commands** (State modifications):
```go
// Write side - Commands
StartWorkflowExecution()
SignalWorkflowExecution()
TerminateWorkflowExecution()
```

**Queries** (State reads):
```go
// Read side - Queries
QueryWorkflow()  // Real-time state query
GetWorkflowExecutionHistory()  // Event log
ListWorkflowExecutions()  // Via visibility store
```

**Separation**:
- Commands: Go through History service
- Queries: Can use visibility store (Elasticsearch) for advanced filtering

### 3. Saga Pattern (Compensation)

**Implementation**: Workflow-level compensation

```go
func BookTripWorkflow(ctx workflow.Context) error {
    // 1. Book flight
    var flightID string
    err := workflow.ExecuteActivity(ctx, BookFlight).Get(ctx, &flightID)
    if err != nil {
        return err
    }

    // 2. Book hotel
    var hotelID string
    err = workflow.ExecuteActivity(ctx, BookHotel).Get(ctx, &hotelID)
    if err != nil {
        // COMPENSATION: Cancel flight
        workflow.ExecuteActivity(ctx, CancelFlight, flightID)
        return err
    }

    // 3. Book car
    var carID string
    err = workflow.ExecuteActivity(ctx, BookCar).Get(ctx, &carID)
    if err != nil {
        // COMPENSATION: Cancel hotel and flight
        workflow.ExecuteActivity(ctx, CancelHotel, hotelID)
        workflow.ExecuteActivity(ctx, CancelFlight, flightID)
        return err
    }

    return nil
}
```

**Alternative**: Defer-based cleanup

```go
func OrderWorkflow(ctx workflow.Context, order Order) error {
    var inventoryReservationID string
    err := workflow.ExecuteActivity(ctx, ReserveInventory, order).
           Get(ctx, &inventoryReservationID)

    // Setup compensation
    defer func() {
        if !workflow.IsReplaying(ctx) && shouldCompensate() {
            detachedCtx, _ := workflow.NewDisconnectedContext(ctx)
            workflow.ExecuteActivity(detachedCtx,
                ReleaseInventory,
                inventoryReservationID)
        }
    }()

    // Continue with order processing...
}
```

### 4. Transactional Outbox Pattern

**Problem**: Atomically update database AND send message to external system

**Solution**: Store outgoing messages (tasks) in same transaction as state update

```go
// Pseudo-code
func UpdateWorkflowExecution() error {
    tx := db.BeginTransaction()

    // 1. Update workflow state
    tx.UpdateExecution(newState)

    // 2. Append events
    tx.AppendHistoryEvents(events)

    // 3. Create tasks (outbox!)
    tx.InsertTasks(transferTasks)

    // 4. Commit atomically
    tx.Commit()

    // Background processor reads tasks and dispatches
    // (at-least-once delivery)
}
```

**Code Location**: `service/history/shard/context_impl.go`

### 5. Sharding Pattern

**Purpose**: Horizontal scalability

```
Hash Ring (Consistent Hashing):
┌────────────────────────────────────┐
│         0° (Shard 0)               │
│    315°         45°                │
│        ◊────●────◊                 │
│    270° │   ▲    │ 90°            │
│        ◊│   │    │◊                │
│         │   │    │                 │
│    225° │   │    │ 135°           │
│        ◊│   │    │◊                │
│         │   │    │                 │
│    180° ◊───┴────◊                 │
│      (Shard 2048)                  │
└────────────────────────────────────┘

● = Workflow ID hashed position
◊ = Shard boundary
```

**Sharding Algorithm**:
```go
func GetShardID(namespaceID, workflowID string) int32 {
    h := murmur3.New32()
    h.Write([]byte(namespaceID))
    h.Write([]byte(workflowID))
    hash := h.Sum32()

    return int32(hash % uint32(numShards))
}
```

**Shard Ownership** (via Ringpop):
- Dynamic assignment based on cluster membership
- Rebalancing on node join/leave
- RangeID fencing for split-brain prevention

### 6. Fencing Pattern (RangeID)

**Problem**: Prevent dual ownership of shard

**Solution**: Monotonic generation number (RangeID)

```
Time ──────────────────────────────────────►

Node A owns Shard 1 (RangeID: 5)
│
│ Network partition
│
├────► Node A thinks it owns shard (RangeID: 5)
│
└────► Node B acquires shard (RangeID: 6)

When partition heals:
- Node A writes with RangeID=5 → REJECTED!
- Node B writes with RangeID=6 → SUCCESS
```

**Implementation**:
```go
func (s *ContextImpl) UpdateWorkflowExecution(request) error {
    request.RangeID = s.currentRangeID

    err := s.executionManager.UpdateWorkflowExecution(request)

    if err == ErrShardOwnershipLost {
        // Another node acquired shard!
        s.finishStop()
        return err
    }

    return nil
}

// Database-level check
func (db *ExecutionStore) UpdateWorkflowExecution(req) error {
    result := db.Exec(`
        UPDATE shard
        SET range_id = ?
        WHERE shard_id = ? AND range_id = ?
    `, req.RangeID+1, req.ShardID, req.RangeID)

    if result.RowsAffected == 0 {
        return ErrShardOwnershipLost
    }
}
```

### 7. Circuit Breaker Pattern

**Implementation**: Activity retry policies

```go
type RetryPolicy struct {
    InitialInterval    time.Duration
    BackoffCoefficient float64
    MaximumInterval    time.Duration
    MaximumAttempts    int32
    NonRetryableErrors []string
}
```

**Exponential Backoff**:
```
Attempt 1: 1s
Attempt 2: 2s  (1s * 2^1)
Attempt 3: 4s  (1s * 2^2)
Attempt 4: 8s  (1s * 2^3)
Attempt 5: 16s (1s * 2^4)
Attempt 6: 32s (1s * 2^5)
Attempt 7: 60s (capped at MaximumInterval)
Attempt 8: 60s
...
```

### 8. Long Polling Pattern

**Implementation**: Matching Service

```go
func (e *MatchingEngine) PollWorkflowTask(ctx, request) (*Task, error) {
    // 1. Try immediate dispatch
    if task := e.taskBuffer.Pop(); task != nil {
        return task, nil
    }

    // 2. Register long-poll waiter
    waiter := &Poller{
        responseChan: make(chan *Task, 1),
        timeout:      60 * time.Second,
    }
    e.pollers.Add(waiter)

    // 3. Wait for task or timeout
    select {
    case task := <-waiter.responseChan:
        return task, nil
    case <-time.After(waiter.timeout):
        return nil, ErrNoTasksAvailable
    case <-ctx.Done():
        return nil, ctx.Err()
    }
}

func (e *MatchingEngine) AddTask(task *Task) error {
    // Try to dispatch immediately to waiting poller
    if poller := e.pollers.Pop(); poller != nil {
        poller.responseChan <- task
        return nil
    }

    // No waiters - persist to database
    return e.taskManager.CreateTask(task)
}
```

**Benefits**:
- Low latency (immediate dispatch when possible)
- Efficient (no polling overhead)
- Scalable (stateless matching nodes)

### 9. Decorator Pattern

**Implementation**: Persistence layer wrappers

```
ExecutionStore Interface
    │
    ├─► MetricsExecutionStore (records metrics)
    │       │
    │       └─► RateLimitedExecutionStore (rate limiting)
    │               │
    │               └─► RetryableExecutionStore (retry logic)
    │                       │
    │                       └─► CassandraExecutionStore (actual impl)
```

**Code**:
```go
// Base interface
type ExecutionStore interface {
    CreateWorkflowExecution(...) error
    UpdateWorkflowExecution(...) error
}

// Metrics decorator
type metricsExecutionStore struct {
    base          ExecutionStore
    metricsClient metrics.Client
}

func (m *metricsExecutionStore) CreateWorkflowExecution(req) error {
    start := time.Now()
    defer func() {
        m.metricsClient.RecordTimer(
            metrics.PersistenceLatency,
            time.Since(start),
        )
    }()

    err := m.base.CreateWorkflowExecution(req)

    if err != nil {
        m.metricsClient.IncCounter(metrics.PersistenceErrors)
    }

    return err
}
```

### 10. Factory Pattern

**Implementation**: DataStoreFactory

```go
type DataStoreFactory interface {
    NewExecutionStore() (ExecutionStore, error)
    NewTaskStore() (TaskStore, error)
    NewShardStore() (ShardStore, error)
    NewMetadataStore() (MetadataStore, error)
    Close()
}

// SQL implementation
type sqlDataStoreFactory struct {
    db *sql.DB
    logger log.Logger
}

func (f *sqlDataStoreFactory) NewExecutionStore() (ExecutionStore, error) {
    return &sqlExecutionStore{
        db: f.db,
        logger: f.logger,
    }, nil
}

// Cassandra implementation
type cassandraDataStoreFactory struct {
    session *gocql.Session
    logger log.Logger
}

func (f *cassandraDataStoreFactory) NewExecutionStore() (ExecutionStore, error) {
    return &cassandraExecutionStore{
        session: f.session,
        logger: f.logger,
    }, nil
}
```

---

## Go Interface Patterns

### 1. Interface Segregation Principle

**Temporal extensively uses small, focused interfaces**:

```go
// Small interfaces
type ExecutionManager interface {
    CreateWorkflowExecution(...)
    UpdateWorkflowExecution(...)
    GetWorkflowExecution(...)
}

type TaskManager interface {
    CreateTasks(...)
    GetTasks(...)
    CompleteTask(...)
}

// Composed when needed
type ShardContext interface {
    GetExecutionManager() ExecutionManager
    GetTaskManager() TaskManager
    GetShardID() int32
}
```

### 2. Interface-based Dependency Injection

**Pattern**: Accept interfaces, return structs

```go
// Function signature: accept interface
func NewShardController(
    shard shard.Context,           // Interface
    executionMgr persistence.ExecutionManager,  // Interface
    logger log.Logger,             // Interface
) *ShardControllerImpl {           // Return concrete type
    return &ShardControllerImpl{
        shard: shard,
        executionMgr: executionMgr,
        logger: logger,
    }
}
```

**Benefits**:
- Easy mocking for tests
- Loose coupling
- Flexibility to swap implementations

### 3. Embedding for Interface Composition

```go
type Reader interface {
    Read(p []byte) (n int, err error)
}

type Writer interface {
    Write(p []byte) (n int, err error)
}

// Composition via embedding
type ReadWriter interface {
    Reader
    Writer
}

// Temporal example
type MutableState interface {
    WorkflowLifecycleMethods
    ActivityMethods
    TimerMethods
    ChildWorkflowMethods
    SignalMethods
    QueryMethods
    UpdateMethods
}
```

### 4. Type Assertion for Optional Interfaces

```go
// Core interface
type Activity interface {
    Execute(ctx context.Context) error
}

// Optional interface
type ActivityWithHeartbeat interface {
    Activity
    Heartbeat(details []byte)
}

// Usage
func executeActivity(activity Activity) {
    // Type assertion to check for optional capability
    if heartbeater, ok := activity.(ActivityWithHeartbeat); ok {
        heartbeater.Heartbeat([]byte("progress"))
    }

    activity.Execute(ctx)
}
```

### 5. Context-based Interface (Go idiom)

```go
// Temporal heavily uses context.Context
func (h *Handler) StartWorkflowExecution(
    ctx context.Context,
    request *workflowservice.StartWorkflowExecutionRequest,
) (*workflowservice.StartWorkflowExecutionResponse, error) {

    // Extract metadata from context
    namespace := namespace.FromContext(ctx)

    // Propagate cancellation
    if err := ctx.Err(); err != nil {
        return nil, err
    }

    // ...
}
```

### 6. Functional Options Pattern

```go
type WorkflowOptions struct {
    ID                       string
    TaskQueue                string
    WorkflowExecutionTimeout time.Duration
    RetryPolicy              *RetryPolicy
}

type WorkflowOption func(*WorkflowOptions)

func WithWorkflowID(id string) WorkflowOption {
    return func(opts *WorkflowOptions) {
        opts.ID = id
    }
}

func WithTaskQueue(tq string) WorkflowOption {
    return func(opts *WorkflowOptions) {
        opts.TaskQueue = tq
    }
}

// Usage
func StartWorkflow(workflow interface{}, opts ...WorkflowOption) {
    options := &WorkflowOptions{}
    for _, opt := range opts {
        opt(options)
    }
    // ...
}

StartWorkflow(MyWorkflow,
    WithWorkflowID("my-workflow-123"),
    WithTaskQueue("my-tasks"),
)
```

### 7. Interface for Testing (Mock Generation)

**Pattern**: Generate mocks from interfaces

```go
//go:generate mockgen -source=mutable_state.go -destination=mutable_state_mock.go -package=workflow

type MutableState interface {
    AddWorkflowExecutionStartedEvent(...)
    AddActivityTaskScheduledEvent(...)
    // ... 200+ methods
}

// Generated mock (by mockgen)
type MockMutableState struct {
    ctrl     *gomock.Controller
    recorder *MockMutableStateMockRecorder
}

// Test usage
func TestWorkflowExecution(t *testing.T) {
    ctrl := gomock.NewController(t)
    mockMutableState := NewMockMutableState(ctrl)

    mockMutableState.EXPECT().
        AddWorkflowExecutionStartedEvent(gomock.Any()).
        Return(event, nil)

    // Test code...
}
```

### 8. Interface-based Plugin Architecture

```go
// Archiver interface (pluggable backends)
type HistoryArchiver interface {
    Archive(ctx context.Context, URI string, request *ArchiveRequest) error
    Get(ctx context.Context, URI string, request *GetRequest) (*GetResponse, error)
    ValidateURI(URI string) error
}

// Implementations
type S3Archiver struct { ... }
type GCSArchiver struct { ... }
type FileSystemArchiver struct { ... }

// Registry
type ArchiverProvider interface {
    GetHistoryArchiver(scheme string) (HistoryArchiver, error)
}
```

---

## Critical Parts

### 1. ⚠️ MutableState Management

**Location**: `service/history/workflow/mutable_state_impl.go`

**Why Critical**:
- **Single source of truth** untuk workflow state
- **200+ methods** - extremely complex
- **Cache coherency** - must stay in sync dengan database
- **Concurrency** - accessed by multiple queue processors

**Critical Invariants**:
```go
// MUST maintain these invariants!
assert(mutableState.nextEventID == len(history) + 1)
assert(All pending activities exist in pendingActivities map)
assert(Event IDs are monotonically increasing)
assert(State transitions are valid)
```

**Pitfalls**:
- ❌ Forgetting to generate task saat state change
- ❌ Not updating nextEventID after adding event
- ❌ Cache staleness (reading old state)
- ❌ Non-deterministic replay

### 2. ⚠️ RangeID-based Fencing

**Location**: `service/history/shard/context_impl.go`

**Why Critical**:
- **Prevents split-brain** scenarios
- **Database consistency** depends on this!
- **Shard ownership** correctness

**Critical Code**:
```go
func (s *ContextImpl) updateShard() error {
    // CRITICAL: Conditional update with RangeID
    err := s.executionManager.UpdateShard(&UpdateShardRequest{
        ShardID:         s.shardID,
        RangeID:         s.rangeID + 1,
        PreviousRangeID: s.rangeID,  // Condition!
    })

    if err == ErrShardOwnershipLost {
        // MUST stop all processing immediately!
        s.transition(contextStateAcquiring)
        return err
    }

    s.rangeID++
    return nil
}
```

**Pitfalls**:
- ❌ Continuing to process after ownership loss
- ❌ Not including RangeID in every database write
- ❌ RangeID integer overflow (theoretical, but possible after billions of ownership changes)

### 3. ⚠️ History Event Ordering

**Location**: `service/history/workflow/history_builder.go`

**Why Critical**:
- **Deterministic replay** depends on event order
- **Event IDs must be monotonic** per workflow
- **Buffered events** must be flushed correctly

**Critical Guarantees**:
```
For any workflow execution:
- Event IDs: 1, 2, 3, 4, ... (no gaps!)
- Event N must be causally after Event N-1
- Events are immutable once persisted
```

**Pitfalls**:
- ❌ Duplicate event IDs
- ❌ Event ID gaps
- ❌ Reordering events during replay
- ❌ Mutating events after creation

### 4. ⚠️ Queue Checkpoint Management

**Location**: `service/history/queues/queue_base.go`

**Why Critical**:
- **At-least-once delivery** depends on checkpoints
- **Task duplication** if checkpoint not advanced
- **Task loss** if checkpoint advanced too early

**Critical Logic**:
```go
func (q *queueBase) processTaskBatch() error {
    // 1. Read tasks
    tasks := q.readTasks(q.checkpoint, batchSize)

    // 2. Process ALL tasks
    for _, task := range tasks {
        q.processTask(task)  // MUST complete!
    }

    // 3. ONLY update checkpoint after ALL tasks complete
    q.updateCheckpoint(tasks[len(tasks)-1].TaskID)

    // If crash between step 2 and 3:
    // → Tasks will be reprocessed (at-least-once!)
}
```

**Pitfalls**:
- ❌ Updating checkpoint before task completion
- ❌ Not handling task processing errors
- ❌ Checkpoint not persisted durably

### 5. ⚠️ Transactional Boundaries

**Location**: `common/persistence/*`

**Why Critical**:
- **Atomicity** of state + task updates
- **Consistency** between execution state and history events

**Critical Transaction**:
```go
func (s *ExecutionStore) UpdateWorkflowExecution(req) error {
    tx := s.db.BeginTransaction()

    // MUST be in same transaction!
    tx.UpdateExecution(req.UpdatedInfo)      // State
    tx.AppendHistoryEvents(req.NewEvents)    // Events
    tx.InsertTransferTasks(req.TransferTasks) // Tasks
    tx.InsertTimerTasks(req.TimerTasks)      // Tasks

    // ATOMIC commit!
    return tx.Commit()
}
```

**Pitfalls**:
- ❌ Committing state without tasks
- ❌ Committing tasks without events
- ❌ Using multiple transactions instead of one

### 6. ⚠️ Namespace Isolation

**Location**: `common/namespace/registry.go`

**Why Critical**:
- **Security boundary** between tenants
- **Rate limiting** per namespace
- **Cross-namespace attacks** must be prevented

**Critical Checks**:
```go
func (h *Handler) StartWorkflowExecution(ctx, req) error {
    // 1. MUST extract namespace from request
    namespace := req.GetNamespace()

    // 2. MUST validate namespace exists
    nsEntry, err := h.namespaceRegistry.GetNamespace(namespace)
    if err != nil {
        return serviceerror.NewNamespaceNotFound(namespace)
    }

    // 3. MUST check authorization
    if err := h.authorizer.Authorize(ctx, nsEntry); err != nil {
        return serviceerror.NewPermissionDenied(...)
    }

    // 4. MUST enforce namespace rate limits
    if err := h.rateLimiter.Allow(nsEntry.ID()); err != nil {
        return serviceerror.NewResourceExhausted(...)
    }

    // ...
}
```

**Pitfalls**:
- ❌ Using user-provided namespace without validation
- ❌ Bypassing authorization checks
- ❌ Leaking data across namespaces

### 7. ⚠️ Worker Versioning

**Location**: `service/history/workflow/version.go`

**Why Critical**:
- **Code deployment safety**
- **Non-determinism detection**
- **Backward compatibility**

**Critical Pattern**:
```go
func MyWorkflow(ctx workflow.Context) error {
    // GetVersion MUST be called in same order on replay!
    v := workflow.GetVersion(ctx, "feature-name",
                             workflow.DefaultVersion, 2)

    if v == workflow.DefaultVersion {
        // Old behavior (for workflows started before upgrade)
        oldImplementation(ctx)
    } else if v == 1 {
        // First update
        firstUpdate(ctx)
    } else {
        // v == 2
        // Latest behavior
        latestImplementation(ctx)
    }
}
```

**Pitfalls**:
- ❌ Calling GetVersion in different order on replay
- ❌ Changing changeID string
- ❌ Removing GetVersion calls (breaks old workflows)
- ❌ Conditional GetVersion calls

### 8. ⚠️ Deterministic Execution

**Why Critical**:
- **Replay correctness** depends on this!
- **State reconstruction** from events

**FORBIDDEN in workflow code**:
```go
// ❌ NON-DETERMINISTIC!
func BadWorkflow(ctx workflow.Context) error {
    // ❌ Don't use time.Now()
    now := time.Now()

    // ❌ Don't use rand without SideEffect
    x := rand.Intn(100)

    // ❌ Don't iterate over maps
    for key, val := range myMap {  // Map iteration order non-deterministic!
        // ...
    }

    // ❌ Don't access external state
    value := globalVariable

    // ❌ Don't launch goroutines
    go func() { ... }()

    return nil
}
```

**CORRECT patterns**:
```go
func GoodWorkflow(ctx workflow.Context) error {
    // ✅ Use workflow.Now()
    now := workflow.Now(ctx)

    // ✅ Use SideEffect for random
    var x int
    workflow.SideEffect(ctx, func(ctx workflow.Context) interface{} {
        return rand.Intn(100)
    }).Get(&x)

    // ✅ Use deterministic iteration (slice or sorted keys)
    keys := make([]string, 0, len(myMap))
    for k := range myMap {
        keys = append(keys, k)
    }
    sort.Strings(keys)
    for _, key := range keys {
        val := myMap[key]
        // ...
    }

    // ✅ Access external state via activities
    var value string
    workflow.ExecuteActivity(ctx, GetExternalValue).Get(ctx, &value)

    // ✅ Use workflow.Go for concurrency
    workflow.Go(ctx, func(ctx workflow.Context) {
        // ...
    })

    return nil
}
```

### 9. ⚠️ Activity Idempotency

**Why Critical**:
- **At-least-once delivery** means activities can be retried
- **Duplicate execution** possible

**Critical Pattern**:
```go
func ChargePaymentActivity(ctx context.Context, amount float64) error {
    // Get idempotency key from activity info
    info := activity.GetInfo(ctx)
    idempotencyKey := info.WorkflowExecution.ID + "-" +
                      strconv.FormatInt(info.ScheduledEventID, 10)

    // Use idempotency key in external API call
    result, err := paymentGateway.Charge(&ChargeRequest{
        Amount:         amount,
        IdempotencyKey: idempotencyKey,  // CRITICAL!
    })

    return err
}
```

**Pitfalls**:
- ❌ Not using idempotency keys
- ❌ Using non-deterministic idempotency keys (like UUID.Random())
- ❌ Assuming activity runs exactly once

### 10. ⚠️ Multi-cluster Replication Conflicts

**Location**: `service/history/replication/`

**Why Critical**:
- **Data corruption** if conflicts not handled
- **Split-brain** scenarios in active-active

**Critical Conflict Resolution**:
```go
func (r *ReplicationHandler) ApplyEvents(request) error {
    localHistory := r.getVersionHistory(request.WorkflowID)
    remoteHistory := request.VersionHistory

    // Find common ancestor
    lca := findLowestCommonAncestor(localHistory, remoteHistory)

    if localHistory.GetLastEventID() == lca.EventID {
        // No conflict - simple append
        r.appendEvents(request.Events)
    } else {
        // CONFLICT! Both clusters have diverged

        // Resolution: Last-write-wins by version
        if remoteHistory.GetLastVersion() > localHistory.GetLastVersion() {
            // Remote wins - rebuild local from remote
            r.rebuildFromEvents(request.Events, lca.EventID)
        } else {
            // Local wins - ignore remote events
            r.logger.Warn("Discarding remote events due to conflict",
                          "local_version", localHistory.GetLastVersion(),
                          "remote_version", remoteHistory.GetLastVersion())
        }
    }
}
```

**Pitfalls**:
- ❌ Not detecting conflicts
- ❌ Inconsistent conflict resolution
- ❌ Data loss during conflict resolution

---

## Database Schema

### Core Tables

#### 1. Executions Table

```sql
CREATE TABLE executions (
    shard_id           INT NOT NULL,
    namespace_id       BINARY(16) NOT NULL,
    workflow_id        VARCHAR(255) NOT NULL,
    run_id             BINARY(16) NOT NULL,

    -- Execution state (protobuf serialized)
    execution_state    BLOB,
    execution_state_encoding VARCHAR(16),

    -- Version control
    db_record_version  BIGINT NOT NULL,
    next_event_id      BIGINT NOT NULL,

    -- Workflow info
    workflow_type_name VARCHAR(255),
    task_queue         VARCHAR(255),
    workflow_timeout   BIGINT,

    -- State
    state              INT,  -- RUNNING, COMPLETED, etc.
    status             INT,  -- Success, Failure, etc.

    -- Timestamps
    start_time         TIMESTAMP,
    last_update_time   TIMESTAMP,
    close_time         TIMESTAMP,

    PRIMARY KEY (shard_id, namespace_id, workflow_id, run_id)
);

CREATE INDEX idx_executions_by_type
    ON executions(namespace_id, workflow_type_name, close_time);
```

#### 2. History Tables

```sql
-- History tree structure
CREATE TABLE history_tree (
    shard_id         INT NOT NULL,
    tree_id          BINARY(16) NOT NULL,
    branch_id        BINARY(16) NOT NULL,

    -- Branching info (for workflow reset)
    ancestors        BLOB,
    create_time      TIMESTAMP,

    PRIMARY KEY (shard_id, tree_id, branch_id)
);

-- History nodes (batches of events)
CREATE TABLE history_node (
    shard_id         INT NOT NULL,
    tree_id          BINARY(16) NOT NULL,
    branch_id        BINARY(16) NOT NULL,
    node_id          BIGINT NOT NULL,
    prev_txn_id      BIGINT,
    txn_id           BIGINT NOT NULL,

    -- Events (protobuf serialized, possibly compressed)
    data             BLOB NOT NULL,
    data_encoding    VARCHAR(16) NOT NULL,

    PRIMARY KEY (shard_id, tree_id, branch_id, node_id)
);
```

#### 3. Transfer Tasks

```sql
CREATE TABLE transfer_tasks (
    shard_id         INT NOT NULL,
    task_id          BIGINT NOT NULL,

    -- Task data
    data             BLOB NOT NULL,
    data_encoding    VARCHAR(16) NOT NULL,

    PRIMARY KEY (shard_id, task_id)
);

-- Efficient range scans for queue processing
CREATE INDEX idx_transfer_tasks_range
    ON transfer_tasks(shard_id, task_id);
```

#### 4. Timer Tasks

```sql
CREATE TABLE timer_tasks (
    shard_id         INT NOT NULL,
    visibility_timestamp TIMESTAMP NOT NULL,
    task_id          BIGINT NOT NULL,

    -- Task data
    data             BLOB NOT NULL,
    data_encoding    VARCHAR(16) NOT NULL,

    PRIMARY KEY (shard_id, visibility_timestamp, task_id)
);
```

#### 5. Namespaces

```sql
CREATE TABLE namespaces (
    partition_id     INT NOT NULL,
    id               BINARY(16) NOT NULL,
    name             VARCHAR(255) UNIQUE NOT NULL,

    -- Namespace config (protobuf)
    data             BLOB,
    data_encoding    VARCHAR(16),

    -- State
    is_global        BOOLEAN,
    state            INT,

    PRIMARY KEY (partition_id, id)
);
```

---

## Deployment Architecture

### Production Deployment

```
┌──────────────────────────────────────────────────────────────┐
│                    LOAD BALANCER                              │
│                 (HAProxy / NGINX / ALB)                       │
└──────────────────┬───────────────────────────────────────────┘
                   │
        ┌──────────┴──────────┐
        │                     │
        ▼                     ▼
┌──────────────┐      ┌──────────────┐
│  Frontend    │      │  Frontend    │
│  Service     │      │  Service     │
│  (Pod 1)     │      │  (Pod 2)     │
│              │      │              │
│  Stateless   │      │  Stateless   │
│  Can scale   │      │  Can scale   │
│  horizontally│      │  horizontally│
└──────┬───────┘      └──────┬───────┘
       │                     │
       │    ┌────────────────┘
       │    │
       ▼    ▼
┌────────────────────────────────────┐
│     Service Discovery              │
│     (Ringpop / Kubernetes)         │
└────────────┬───────────────────────┘
             │
    ┌────────┴────────┐
    ▼                 ▼
┌─────────┐       ┌─────────┐       ┌─────────┐       ┌─────────┐
│History  │       │History  │       │History  │       │History  │
│Service  │       │Service  │       │Service  │       │Service  │
│Node 1   │       │Node 2   │       │Node 3   │       │Node 4   │
│         │       │         │       │         │       │         │
│Shards:  │       │Shards:  │       │Shards:  │       │Shards:  │
│0-1023   │       │1024-2047│       │2048-3071│       │3072-4095│
└────┬────┘       └────┬────┘       └────┬────┘       └────┬────┘
     │                 │                 │                 │
     └─────────────────┴─────────────────┴─────────────────┘
                       │
                       ▼
           ┌───────────────────────┐
           │   Cassandra Cluster   │
           │   (Replication: 3)    │
           │                       │
           │   Data Centers:       │
           │   - DC1 (3 nodes)     │
           │   - DC2 (3 nodes)     │
           │   - DC3 (3 nodes)     │
           └───────────────────────┘

Workers (Customer-hosted):
┌──────────┐  ┌──────────┐  ┌──────────┐
│ Worker 1 │  │ Worker 2 │  │ Worker N │
│          │  │          │  │          │
│ Poll:    │  │ Poll:    │  │ Poll:    │
│ frontend │  │ frontend │  │ frontend │
└──────────┘  └──────────┘  └──────────┘
```

### Kubernetes Deployment Example

```yaml
# Frontend Deployment
apiVersion: apps/v1
kind: Deployment
metadata:
  name: temporal-frontend
spec:
  replicas: 3
  selector:
    matchLabels:
      app: temporal-frontend
  template:
    metadata:
      labels:
        app: temporal-frontend
    spec:
      containers:
      - name: frontend
        image: temporal/server:latest
        args:
          - "start"
          - "--service"
          - "frontend"
        env:
        - name: TEMPORAL_SERVICES
          value: "frontend"
        ports:
        - containerPort: 7233
          name: grpc
        - containerPort: 7243
          name: http
        resources:
          requests:
            memory: "512Mi"
            cpu: "500m"
          limits:
            memory: "2Gi"
            cpu: "2000m"

---
# History Deployment (StatefulSet for stable identity)
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: temporal-history
spec:
  serviceName: temporal-history
  replicas: 4
  selector:
    matchLabels:
      app: temporal-history
  template:
    metadata:
      labels:
        app: temporal-history
    spec:
      containers:
      - name: history
        image: temporal/server:latest
        args:
          - "start"
          - "--service"
          - "history"
        env:
        - name: TEMPORAL_SERVICES
          value: "history"
        ports:
        - containerPort: 7234
          name: grpc
        resources:
          requests:
            memory: "2Gi"
            cpu: "1000m"
          limits:
            memory: "8Gi"
            cpu: "4000m"
```

### Capacity Planning

**Guidelines**:

| Component | CPU | Memory | Notes |
|-----------|-----|--------|-------|
| Frontend | 2-4 cores | 2-4 GB | Scales with request rate |
| History | 4-8 cores | 8-16 GB | Most resource-intensive |
| Matching | 2-4 cores | 2-4 GB | Scales with task throughput |
| Worker | 1-2 cores | 1-2 GB | Internal workers, low load |

**Shards**:
- **Development**: 4 shards
- **Small production**: 512 shards
- **Medium production**: 2048 shards
- **Large production**: 4096-8192 shards

**Database**:
- **Cassandra**: RF=3, 3+ nodes per DC
- **MySQL**: Master-replica setup, connection pooling
- **PostgreSQL**: Similar to MySQL

---

Dokumentasi arsitektur ini memberikan pemahaman mendalam tentang:
- ✅ **C4 Model lengkap** (4 levels)
- ✅ **10+ design patterns** yang digunakan
- ✅ **Go interface patterns** ekstensif
- ✅ **10 critical parts** yang perlu perhatian khusus
- ✅ **Database schema** detail
- ✅ **Deployment architecture** production-ready

Temporal Server adalah salah satu distributed system paling sophisticated di ekosistem Go!
