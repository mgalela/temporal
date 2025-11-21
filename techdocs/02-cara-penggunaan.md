# Cara Penggunaan Temporal Server - Use Case Kompleks

## Daftar Isi

1. [Setup dan Instalasi](#setup-dan-instalasi)
2. [Use Case Kompleks: E-Commerce Order Processing](#use-case-kompleks-e-commerce-order-processing)
3. [Implementasi Lengkap](#implementasi-lengkap)
4. [Advanced Features](#advanced-features)
5. [Operational Tasks](#operational-tasks)
6. [Best Practices](#best-practices)

---

## Setup dan Instalasi

### 1. Build Temporal Server

```bash
# Clone repository
git clone https://github.com/temporalio/temporal.git
cd temporal

# Build server
make build

# Atau build dengan Docker
make docker-build
```

### 2. Start Server (Development Mode)

#### Opsi A: SQLite (Paling Mudah)

```bash
# Start dengan in-memory SQLite
./temporal-server start-dev

# Server akan listen di:
# - gRPC: localhost:7233
# - HTTP/Nexus: localhost:7243
# - UI: localhost:8233 (Web UI)
```

#### Opsi B: Custom Configuration

```bash
# Buat config file
cat > config/development-custom.yaml <<EOF
log:
  stdout: true
  level: info

persistence:
  defaultStore: mysql-default
  visibilityStore: mysql-visibility
  numHistoryShards: 4
  datastores:
    mysql-default:
      sql:
        pluginName: "mysql8"
        databaseName: "temporal"
        connectAddr: "localhost:3306"
        connectProtocol: "tcp"
        user: "temporal"
        password: "temporal"
        maxConns: 20
        maxIdleConns: 5

services:
  frontend:
    rpc:
      grpcPort: 7233
      httpPort: 7243
  history:
    rpc:
      grpcPort: 7234
  matching:
    rpc:
      grpcPort: 7235
  worker:
    rpc:
      grpcPort: 7239

clusterMetadata:
  enableGlobalNamespace: false
  failoverVersionIncrement: 10
  masterClusterName: "active"
  currentClusterName: "active"
  clusterInformation:
    active:
      enabled: true
      initialFailoverVersion: 1
      rpcAddress: "localhost:7233"
EOF

# Setup database schema
./temporal-sql-tool \
    --plugin mysql8 \
    --endpoint localhost:3306 \
    --user temporal \
    --password temporal \
    create-database \
    --database temporal

./temporal-sql-tool \
    --plugin mysql8 \
    --endpoint localhost:3306 \
    --user temporal \
    --password temporal \
    --database temporal \
    setup-schema \
    --version 0.0

./temporal-sql-tool \
    --plugin mysql8 \
    --endpoint localhost:3306 \
    --user temporal \
    --password temporal \
    --database temporal \
    update-schema \
    --schema-dir schema/mysql/v8/temporal/versioned

# Start server
./temporal-server --root . --env development-custom start
```

#### Opsi C: Docker Compose

```bash
# Gunakan official docker compose
git clone https://github.com/temporalio/docker-compose.git
cd docker-compose

# Start semua services (PostgreSQL + Elasticsearch + Temporal)
docker-compose up -d

# Check status
docker-compose ps
```

### 3. Install Temporal CLI

```bash
# Install tctl (Temporal CLI)
brew install temporal  # macOS
# atau
go install go.temporal.io/server/tools/tctl@latest

# Verify
tctl --namespace default namespace describe
```

---

## Use Case Kompleks: E-Commerce Order Processing

Kita akan implementasi sistem order processing yang mencakup **hampir semua fitur Temporal**:

### Skenario Bisnis

**FlowMart E-Commerce Order Fulfillment System**

**Requirements**:
1. **Payment Processing** - External payment gateway integration
2. **Inventory Management** - Reserve dan allocate inventory
3. **Fraud Detection** - ML-based fraud check (long-running)
4. **Order Fulfillment** - Multi-stage warehouse process
5. **Shipping** - Carrier integration dengan tracking
6. **Customer Notifications** - Email/SMS di berbagai stages
7. **Return Processing** - Reverse logistics
8. **Analytics** - Real-time dashboard updates
9. **SLA Monitoring** - Automated escalation
10. **Multi-region Support** - Cross-border orders

**Kompleksitas**:
- **20+ activities** dengan different timeouts
- **3 child workflows** (payment, fulfillment, shipping)
- **Multiple signals** untuk external events
- **Queries** untuk real-time status
- **Updates** untuk order modifications
- **Cron schedules** untuk recurring tasks
- **Retries** dengan different strategies
- **Compensation logic** untuk rollbacks
- **Long-running** (bisa sampai 30 hari)
- **High volume** (1000+ orders/second)

---

## Implementasi Lengkap

### 1. Setup Namespace dan Task Queues

```bash
# Create production namespace dengan retention
tctl --namespace flowmart namespace register \
    --description "FlowMart Production Environment" \
    --retention 30 \
    --owner-email ops@flowmart.com

# List namespaces
tctl namespace list

# Create task queues (implicit - dibuat saat worker start)
# - order-processing
# - payment-processing
# - inventory-management
# - fulfillment-operations
# - shipping-operations
# - notifications
```

### 2. Define Data Models

```go
// models/order.go
package models

import "time"

type Order struct {
    OrderID          string
    CustomerID       string
    Items            []OrderItem
    TotalAmount      float64
    Currency         string
    ShippingAddress  Address
    BillingAddress   Address
    PaymentMethod    PaymentMethod
    Status           OrderStatus
    CreatedAt        time.Time
}

type OrderItem struct {
    SKU         string
    ProductName string
    Quantity    int32
    UnitPrice   float64
    WarehouseID string
}

type Address struct {
    Street     string
    City       string
    State      string
    Country    string
    PostalCode string
}

type PaymentMethod struct {
    Type            string  // "credit_card", "paypal", "bank_transfer"
    Token           string
    Last4Digits     string
    ExpiryMonth     int
    ExpiryYear      int
}

type OrderStatus string

const (
    OrderStatusPending           OrderStatus = "PENDING"
    OrderStatusPaymentProcessing OrderStatus = "PAYMENT_PROCESSING"
    OrderStatusFraudCheck        OrderStatus = "FRAUD_CHECK"
    OrderStatusInventoryReserved OrderStatus = "INVENTORY_RESERVED"
    OrderStatusFulfilling        OrderStatus = "FULFILLING"
    OrderStatusShipped           OrderStatus = "SHIPPED"
    OrderStatusDelivered         OrderStatus = "DELIVERED"
    OrderStatusCancelled         OrderStatus = "CANCELLED"
    OrderStatusReturned          OrderStatus = "RETURNED"
)

// Workflow state (queryable)
type OrderState struct {
    Order              Order
    PaymentStatus      PaymentStatus
    FraudScore         float64
    InventoryReserved  bool
    FulfillmentStatus  FulfillmentStatus
    ShippingInfo       ShippingInfo
    NotificationsSent  []NotificationType
    SLABreached        bool
}

type PaymentStatus struct {
    TransactionID     string
    Status            string
    CapturedAmount    float64
    RefundedAmount    float64
    ProcessedAt       time.Time
}

type FulfillmentStatus struct {
    WarehouseID       string
    PickedAt          *time.Time
    PackedAt          *time.Time
    ShippedAt         *time.Time
    TrackingNumber    string
}

type ShippingInfo struct {
    Carrier           string
    TrackingNumber    string
    EstimatedDelivery time.Time
    ActualDelivery    *time.Time
    CurrentLocation   string
}

type NotificationType string

const (
    NotifOrderConfirmation   NotificationType = "ORDER_CONFIRMATION"
    NotifPaymentReceived     NotificationType = "PAYMENT_RECEIVED"
    NotifOrderShipped        NotificationType = "ORDER_SHIPPED"
    NotifOutForDelivery      NotificationType = "OUT_FOR_DELIVERY"
    NotifDelivered           NotificationType = "DELIVERED"
    NotifOrderCancelled      NotificationType = "ORDER_CANCELLED"
)
```

### 3. Workflow Implementation - Main Order Workflow

```go
// workflows/order_workflow.go
package workflows

import (
    "time"

    "go.temporal.io/sdk/workflow"
    "github.com/flowmart/ecommerce/activities"
    "github.com/flowmart/ecommerce/models"
)

// OrderWorkflow - Main workflow untuk order processing
func OrderWorkflow(ctx workflow.Context, order models.Order) error {
    // Workflow context dengan timeout
    ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
        StartToCloseTimeout: 10 * time.Minute,
        RetryPolicy: &temporal.RetryPolicy{
            InitialInterval:    1 * time.Second,
            BackoffCoefficient: 2.0,
            MaximumInterval:    60 * time.Second,
            MaximumAttempts:    5,
        },
    })

    // Initialize workflow state (untuk queries)
    state := &models.OrderState{
        Order:             order,
        NotificationsSent: []models.NotificationType{},
    }

    // Setup query handler untuk real-time status
    err := workflow.SetQueryHandler(ctx, "getOrderState", func() (models.OrderState, error) {
        return *state, nil
    })
    if err != nil {
        return err
    }

    // Setup update handler untuk order modifications
    err = workflow.SetUpdateHandler(ctx, "updateShippingAddress",
        func(ctx workflow.Context, newAddress models.Address) error {
            // Validate state
            if state.Order.Status != models.OrderStatusPending &&
               state.Order.Status != models.OrderStatusPaymentProcessing {
                return errors.New("cannot update address after fulfillment started")
            }

            state.Order.ShippingAddress = newAddress
            return nil
        })
    if err != nil {
        return err
    }

    // Setup signal handlers untuk external events
    cancelSignal := workflow.GetSignalChannel(ctx, "cancelOrder")
    returnSignal := workflow.GetSignalChannel(ctx, "initiateReturn")

    // Use selector untuk multiplexing signals dan workflow logic
    selector := workflow.NewSelector(ctx)

    // Flag untuk tracking cancellation
    cancelled := false
    var cancellationReason string

    selector.AddReceive(cancelSignal, func(c workflow.ReceiveChannel, more bool) {
        c.Receive(ctx, &cancellationReason)
        cancelled = true
    })

    // Start async operations
    futures := make([]workflow.Future, 0)

    // ==========================================
    // PHASE 1: PAYMENT PROCESSING
    // ==========================================
    state.Order.Status = models.OrderStatusPaymentProcessing

    // Send order confirmation notification (async)
    notificationFuture := workflow.ExecuteActivity(ctx, activities.SendNotification,
        order.CustomerID,
        models.NotifOrderConfirmation,
        order.OrderID,
    )
    futures = append(futures, notificationFuture)

    // Start payment child workflow dengan dedicated task queue
    paymentCtx := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
        WorkflowID: "payment-" + order.OrderID,
        TaskQueue:  "payment-processing",
        RetryPolicy: &temporal.RetryPolicy{
            MaximumAttempts: 3,
        },
    })

    paymentFuture := workflow.ExecuteChildWorkflow(paymentCtx, PaymentWorkflow,
        order.OrderID,
        order.TotalAmount,
        order.Currency,
        order.PaymentMethod,
    )

    var paymentResult models.PaymentStatus
    if err := paymentFuture.Get(ctx, &paymentResult); err != nil {
        state.Order.Status = models.OrderStatusCancelled
        workflow.ExecuteActivity(ctx, activities.SendNotification,
            order.CustomerID,
            models.NotifOrderCancelled,
            order.OrderID,
        )
        return err
    }

    state.PaymentStatus = paymentResult

    // ==========================================
    // PHASE 2: FRAUD DETECTION
    // ==========================================
    state.Order.Status = models.OrderStatusFraudCheck

    // Fraud detection dengan long timeout (bisa sampai 30 menit untuk ML model)
    fraudCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
        StartToCloseTimeout: 30 * time.Minute,
        HeartbeatTimeout:    2 * time.Minute,  // Untuk long-running activity
    })

    var fraudScore float64
    err = workflow.ExecuteActivity(fraudCtx, activities.RunFraudDetection,
        order,
        paymentResult,
    ).Get(ctx, &fraudScore)

    if err != nil {
        // Fraud check failed - refund dan cancel
        workflow.ExecuteActivity(ctx, activities.RefundPayment, paymentResult.TransactionID)
        state.Order.Status = models.OrderStatusCancelled
        return err
    }

    state.FraudScore = fraudScore

    // High fraud score - manual review needed
    if fraudScore > 0.8 {
        // Wait for signal dari fraud review team (dengan timeout)
        signalCtx, cancel := workflow.WithCancel(ctx)
        defer cancel()

        // Set timeout untuk manual review
        reviewTimer := workflow.NewTimer(signalCtx, 24*time.Hour)

        fraudReviewSignal := workflow.GetSignalChannel(ctx, "fraudReviewCompleted")
        var reviewApproved bool

        selector := workflow.NewSelector(ctx)
        selector.AddReceive(fraudReviewSignal, func(c workflow.ReceiveChannel, more bool) {
            c.Receive(ctx, &reviewApproved)
            cancel()  // Cancel timer
        })
        selector.AddFuture(reviewTimer, func(f workflow.Future) {
            reviewApproved = false  // Timeout - reject
            cancel()
        })

        selector.Select(ctx)

        if !reviewApproved {
            // Reject order
            workflow.ExecuteActivity(ctx, activities.RefundPayment, paymentResult.TransactionID)
            state.Order.Status = models.OrderStatusCancelled
            return errors.New("order rejected due to fraud risk")
        }
    }

    // ==========================================
    // PHASE 3: INVENTORY RESERVATION
    // ==========================================
    state.Order.Status = models.OrderStatusInventoryReserved

    // Saga pattern - compensating transaction jika gagal
    var inventoryReservationID string
    err = workflow.ExecuteActivity(ctx, activities.ReserveInventory,
        order.Items,
    ).Get(ctx, &inventoryReservationID)

    if err != nil {
        // Inventory tidak cukup - refund dan cancel
        workflow.ExecuteActivity(ctx, activities.RefundPayment, paymentResult.TransactionID)
        state.Order.Status = models.OrderStatusCancelled

        workflow.ExecuteActivity(ctx, activities.SendNotification,
            order.CustomerID,
            models.NotifOrderCancelled,
            order.OrderID,
        )

        return err
    }

    state.InventoryReserved = true

    // Setup defer untuk compensation jika workflow gagal setelah ini
    defer func() {
        if !workflow.IsReplaying(ctx) && state.Order.Status == models.OrderStatusCancelled {
            // Disconnect dari parent context untuk ensure compensation runs
            detachedCtx, _ := workflow.NewDisconnectedContext(ctx)

            workflow.ExecuteActivity(detachedCtx, activities.ReleaseInventory,
                inventoryReservationID,
            )
        }
    }()

    // ==========================================
    // PHASE 4: FULFILLMENT
    // ==========================================
    state.Order.Status = models.OrderStatusFulfilling

    // Start fulfillment child workflow
    fulfillmentCtx := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
        WorkflowID: "fulfillment-" + order.OrderID,
        TaskQueue:  "fulfillment-operations",
        ParentClosePolicy: enums.PARENT_CLOSE_POLICY_ABANDON,  // Continue jika parent cancelled
    })

    fulfillmentFuture := workflow.ExecuteChildWorkflow(fulfillmentCtx, FulfillmentWorkflow,
        order.OrderID,
        order.Items,
        order.ShippingAddress,
        inventoryReservationID,
    )

    // Check for cancellation while waiting for fulfillment
    selector = workflow.NewSelector(ctx)

    selector.AddFuture(fulfillmentFuture, func(f workflow.Future) {
        var fulfillmentStatus models.FulfillmentStatus
        f.Get(ctx, &fulfillmentStatus)
        state.FulfillmentStatus = fulfillmentStatus
    })

    selector.AddReceive(cancelSignal, func(c workflow.ReceiveChannel, more bool) {
        c.Receive(ctx, &cancellationReason)
        cancelled = true
    })

    selector.Select(ctx)

    if cancelled {
        // Cancel fulfillment workflow
        workflow.RequestCancelChildWorkflow(ctx, "fulfillment-"+order.OrderID)

        // Compensation
        workflow.ExecuteActivity(ctx, activities.ReleaseInventory, inventoryReservationID)
        workflow.ExecuteActivity(ctx, activities.RefundPayment, paymentResult.TransactionID)

        state.Order.Status = models.OrderStatusCancelled
        return errors.New("order cancelled: " + cancellationReason)
    }

    // ==========================================
    // PHASE 5: SHIPPING
    // ==========================================
    state.Order.Status = models.OrderStatusShipped

    // Start shipping child workflow
    shippingCtx := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
        WorkflowID: "shipping-" + order.OrderID,
        TaskQueue:  "shipping-operations",
    })

    shippingFuture := workflow.ExecuteChildWorkflow(shippingCtx, ShippingWorkflow,
        order.OrderID,
        order.ShippingAddress,
        state.FulfillmentStatus.TrackingNumber,
        order.Items,
    )

    var shippingInfo models.ShippingInfo
    if err := shippingFuture.Get(ctx, &shippingInfo); err != nil {
        // Shipping failed - already packed, cannot cancel
        // Log error dan manual intervention
        workflow.GetLogger(ctx).Error("Shipping failed after fulfillment", "error", err)
        // Trigger escalation
        workflow.ExecuteActivity(ctx, activities.CreateIncident,
            "SHIPPING_FAILED",
            order.OrderID,
            err.Error(),
        )
    }

    state.ShippingInfo = shippingInfo

    // Send shipping notification
    workflow.ExecuteActivity(ctx, activities.SendNotification,
        order.CustomerID,
        models.NotifOrderShipped,
        order.OrderID,
    )
    state.NotificationsSent = append(state.NotificationsSent, models.NotifOrderShipped)

    // ==========================================
    // PHASE 6: DELIVERY TRACKING
    // ==========================================

    // Poll shipping carrier untuk tracking updates
    deliveryTimer := workflow.NewTimer(ctx, 24*time.Hour)  // Max delivery time

    deliveryCompleteSignal := workflow.GetSignalChannel(ctx, "deliveryCompleted")

    selector = workflow.NewSelector(ctx)

    selector.AddReceive(deliveryCompleteSignal, func(c workflow.ReceiveChannel, more bool) {
        var deliveryTime time.Time
        c.Receive(ctx, &deliveryTime)
        state.ShippingInfo.ActualDelivery = &deliveryTime
        state.Order.Status = models.OrderStatusDelivered
    })

    selector.AddFuture(deliveryTimer, func(f workflow.Future) {
        // Timeout - trigger investigation
        workflow.ExecuteActivity(ctx, activities.CreateIncident,
            "DELIVERY_DELAYED",
            order.OrderID,
            "Order not delivered within SLA",
        )
        state.SLABreached = true
    })

    selector.Select(ctx)

    // Send delivery confirmation
    if state.Order.Status == models.OrderStatusDelivered {
        workflow.ExecuteActivity(ctx, activities.SendNotification,
            order.CustomerID,
            models.NotifDelivered,
            order.OrderID,
        )
        state.NotificationsSent = append(state.NotificationsSent, models.NotifDelivered)

        // Start return window timer (30 days)
        returnWindowTimer := workflow.NewTimer(ctx, 30*24*time.Hour)

        selector = workflow.NewSelector(ctx)

        selector.AddReceive(returnSignal, func(c workflow.ReceiveChannel, more bool) {
            var returnReason string
            c.Receive(ctx, &returnReason)

            // Start return workflow
            returnCtx := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
                WorkflowID: "return-" + order.OrderID,
                TaskQueue:  "return-processing",
            })

            workflow.ExecuteChildWorkflow(returnCtx, ReturnWorkflow,
                order.OrderID,
                returnReason,
            )

            state.Order.Status = models.OrderStatusReturned
        })

        selector.AddFuture(returnWindowTimer, func(f workflow.Future) {
            // Return window closed - finalize order
            workflow.GetLogger(ctx).Info("Return window closed", "orderId", order.OrderID)
        })

        selector.Select(ctx)
    }

    // ==========================================
    // FINAL: UPDATE ANALYTICS
    // ==========================================

    // Send analytics event (fire-and-forget)
    workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
        StartToCloseTimeout: 30 * time.Second,
        RetryPolicy: &temporal.RetryPolicy{
            MaximumAttempts: 1,  // Don't retry analytics
        },
    }), activities.UpdateAnalytics,
        order.OrderID,
        state,
    )

    return nil
}
```

### 4. Child Workflows

#### Payment Workflow

```go
// workflows/payment_workflow.go
func PaymentWorkflow(ctx workflow.Context,
    orderID string,
    amount float64,
    currency string,
    paymentMethod models.PaymentMethod,
) (models.PaymentStatus, error) {

    ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
        StartToCloseTimeout: 5 * time.Minute,
        RetryPolicy: &temporal.RetryPolicy{
            InitialInterval:    1 * time.Second,
            BackoffCoefficient: 2.0,
            MaximumAttempts:    3,
            NonRetryableErrorTypes: []string{
                "InvalidPaymentMethod",
                "InsufficientFunds",
            },
        },
    })

    var result models.PaymentStatus

    // Step 1: Authorize payment
    var authorizationID string
    err := workflow.ExecuteActivity(ctx, activities.AuthorizePayment,
        orderID,
        amount,
        currency,
        paymentMethod,
    ).Get(ctx, &authorizationID)

    if err != nil {
        return result, err
    }

    result.TransactionID = authorizationID
    result.Status = "AUTHORIZED"

    // Step 2: Wait for capture signal atau timeout (7 days auto-void)
    captureTimer := workflow.NewTimer(ctx, 7*24*time.Hour)
    captureSignal := workflow.GetSignalChannel(ctx, "capturePayment")

    selector := workflow.NewSelector(ctx)

    selector.AddReceive(captureSignal, func(c workflow.ReceiveChannel, more bool) {
        c.Receive(ctx, nil)

        // Capture payment
        var capturedAmount float64
        err := workflow.ExecuteActivity(ctx, activities.CapturePayment,
            authorizationID,
            amount,
        ).Get(ctx, &capturedAmount)

        if err != nil {
            workflow.GetLogger(ctx).Error("Failed to capture payment", "error", err)
            return
        }

        result.Status = "CAPTURED"
        result.CapturedAmount = capturedAmount
        result.ProcessedAt = workflow.Now(ctx)
    })

    selector.AddFuture(captureTimer, func(f workflow.Future) {
        // Auto-void after 7 days
        workflow.ExecuteActivity(ctx, activities.VoidPayment, authorizationID)
        result.Status = "VOIDED"
    })

    selector.Select(ctx)

    return result, nil
}
```

#### Fulfillment Workflow

```go
// workflows/fulfillment_workflow.go
func FulfillmentWorkflow(ctx workflow.Context,
    orderID string,
    items []models.OrderItem,
    shippingAddress models.Address,
    inventoryReservationID string,
) (models.FulfillmentStatus, error) {

    var status models.FulfillmentStatus

    ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
        StartToCloseTimeout: 2 * time.Hour,
        HeartbeatTimeout:    10 * time.Minute,
    })

    // Step 1: Assign to warehouse
    var warehouseID string
    err := workflow.ExecuteActivity(ctx, activities.AssignWarehouse,
        items,
        shippingAddress,
    ).Get(ctx, &warehouseID)

    if err != nil {
        return status, err
    }

    status.WarehouseID = warehouseID

    // Step 2: Pick items
    err = workflow.ExecuteActivity(ctx, activities.PickItems,
        warehouseID,
        items,
        inventoryReservationID,
    ).Get(ctx, nil)

    if err != nil {
        return status, err
    }

    now := workflow.Now(ctx)
    status.PickedAt = &now

    // Step 3: Pack items
    var packagingInfo models.PackagingInfo
    err = workflow.ExecuteActivity(ctx, activities.PackItems,
        warehouseID,
        orderID,
        items,
    ).Get(ctx, &packagingInfo)

    if err != nil {
        return status, err
    }

    now = workflow.Now(ctx)
    status.PackedAt = &now

    // Step 4: Generate shipping label
    var trackingNumber string
    err = workflow.ExecuteActivity(ctx, activities.GenerateShippingLabel,
        orderID,
        shippingAddress,
        packagingInfo,
    ).Get(ctx, &trackingNumber)

    if err != nil {
        return status, err
    }

    status.TrackingNumber = trackingNumber

    // Step 5: Handover to carrier
    err = workflow.ExecuteActivity(ctx, activities.HandoverToCarrier,
        warehouseID,
        trackingNumber,
    ).Get(ctx, nil)

    if err != nil {
        return status, err
    }

    now = workflow.Now(ctx)
    status.ShippedAt = &now

    return status, nil
}
```

### 5. Activities Implementation

```go
// activities/payment_activities.go
package activities

import (
    "context"
    "go.temporal.io/sdk/activity"
)

type PaymentActivities struct {
    paymentGateway PaymentGatewayClient
}

func (a *PaymentActivities) AuthorizePayment(
    ctx context.Context,
    orderID string,
    amount float64,
    currency string,
    paymentMethod models.PaymentMethod,
) (string, error) {

    logger := activity.GetLogger(ctx)
    logger.Info("Authorizing payment", "orderID", orderID, "amount", amount)

    // Call external payment gateway
    result, err := a.paymentGateway.Authorize(&PaymentRequest{
        OrderID:       orderID,
        Amount:        amount,
        Currency:      currency,
        PaymentMethod: paymentMethod,
        IdempotencyKey: activity.GetInfo(ctx).WorkflowExecution.ID + "-auth",
    })

    if err != nil {
        return "", err
    }

    return result.AuthorizationID, nil
}

func (a *PaymentActivities) CapturePayment(
    ctx context.Context,
    authorizationID string,
    amount float64,
) (float64, error) {

    logger := activity.GetLogger(ctx)
    logger.Info("Capturing payment", "authorizationID", authorizationID)

    result, err := a.paymentGateway.Capture(&CaptureRequest{
        AuthorizationID: authorizationID,
        Amount:          amount,
        IdempotencyKey: activity.GetInfo(ctx).WorkflowExecution.ID + "-capture",
    })

    if err != nil {
        return 0, err
    }

    return result.CapturedAmount, nil
}

// activities/fraud_activities.go
func (a *FraudActivities) RunFraudDetection(
    ctx context.Context,
    order models.Order,
    payment models.PaymentStatus,
) (float64, error) {

    logger := activity.GetLogger(ctx)
    logger.Info("Running fraud detection", "orderID", order.OrderID)

    // Long-running ML model - report heartbeat
    heartbeatTicker := time.NewTicker(30 * time.Second)
    defer heartbeatTicker.Stop()

    // Channel untuk results
    resultChan := make(chan float64, 1)
    errChan := make(chan error, 1)

    // Run ML model in goroutine
    go func() {
        score, err := a.fraudDetectionService.AnalyzeOrder(ctx, order, payment)
        if err != nil {
            errChan <- err
            return
        }
        resultChan <- score
    }()

    // Heartbeat loop
    for {
        select {
        case <-heartbeatTicker.C:
            activity.RecordHeartbeat(ctx, "processing")

        case score := <-resultChan:
            logger.Info("Fraud detection completed", "score", score)
            return score, nil

        case err := <-errChan:
            return 0, err

        case <-ctx.Done():
            return 0, ctx.Err()
        }
    }
}

// activities/inventory_activities.go
func (a *InventoryActivities) ReserveInventory(
    ctx context.Context,
    items []models.OrderItem,
) (string, error) {

    logger := activity.GetLogger(ctx)
    logger.Info("Reserving inventory", "itemCount", len(items))

    // Try to reserve all items in transaction
    reservationID, err := a.inventoryService.ReserveItems(ctx, items)

    if err != nil {
        // Check if it's insufficient inventory error
        if errors.Is(err, ErrInsufficientInventory) {
            return "", temporal.NewNonRetryableApplicationError(
                "insufficient inventory",
                "InsufficientInventory",
                err,
            )
        }
        return "", err
    }

    logger.Info("Inventory reserved", "reservationID", reservationID)
    return reservationID, nil
}

func (a *InventoryActivities) ReleaseInventory(
    ctx context.Context,
    reservationID string,
) error {

    logger := activity.GetLogger(ctx)
    logger.Info("Releasing inventory", "reservationID", reservationID)

    return a.inventoryService.ReleaseReservation(ctx, reservationID)
}
```

### 6. Worker Implementation

```go
// cmd/worker/main.go
package main

import (
    "log"

    "go.temporal.io/sdk/client"
    "go.temporal.io/sdk/worker"

    "github.com/flowmart/ecommerce/workflows"
    "github.com/flowmart/ecommerce/activities"
)

func main() {
    // Create Temporal client
    c, err := client.Dial(client.Options{
        HostPort:  "localhost:7233",
        Namespace: "flowmart",
    })
    if err != nil {
        log.Fatalln("Unable to create client", err)
    }
    defer c.Close()

    // Initialize dependencies
    paymentGateway := NewStripeClient()
    fraudService := NewFraudDetectionService()
    inventoryService := NewInventoryService()
    warehouseService := NewWarehouseService()
    shippingService := NewShippingService()
    notificationService := NewNotificationService()

    // Create activities instances
    paymentActivities := &activities.PaymentActivities{
        paymentGateway: paymentGateway,
    }
    fraudActivities := &activities.FraudActivities{
        fraudDetectionService: fraudService,
    }
    inventoryActivities := &activities.InventoryActivities{
        inventoryService: inventoryService,
    }
    fulfillmentActivities := &activities.FulfillmentActivities{
        warehouseService: warehouseService,
    }
    shippingActivities := &activities.ShippingActivities{
        shippingService: shippingService,
    }
    notificationActivities := &activities.NotificationActivities{
        notificationService: notificationService,
    }

    // Create worker untuk main order processing
    w := worker.New(c, "order-processing", worker.Options{
        MaxConcurrentActivityExecutionSize:      100,
        MaxConcurrentWorkflowTaskExecutionSize:  50,
        EnableSessionWorker:                     true,
    })

    // Register workflows
    w.RegisterWorkflow(workflows.OrderWorkflow)

    // Register activities
    w.RegisterActivity(paymentActivities)
    w.RegisterActivity(fraudActivities)
    w.RegisterActivity(inventoryActivities)
    w.RegisterActivity(notificationActivities)

    // Create specialized workers
    paymentWorker := worker.New(c, "payment-processing", worker.Options{})
    paymentWorker.RegisterWorkflow(workflows.PaymentWorkflow)
    paymentWorker.RegisterActivity(paymentActivities)

    fulfillmentWorker := worker.New(c, "fulfillment-operations", worker.Options{})
    fulfillmentWorker.RegisterWorkflow(workflows.FulfillmentWorkflow)
    fulfillmentWorker.RegisterActivity(fulfillmentActivities)

    shippingWorker := worker.New(c, "shipping-operations", worker.Options{})
    shippingWorker.RegisterWorkflow(workflows.ShippingWorkflow)
    shippingWorker.RegisterActivity(shippingActivities)

    // Start all workers
    go w.Run(worker.InterruptCh())
    go paymentWorker.Run(worker.InterruptCh())
    go fulfillmentWorker.Run(worker.InterruptCh())
    go shippingWorker.Run(worker.InterruptCh())

    log.Println("Workers started successfully")
    select {}  // Block forever
}
```

### 7. Client Usage - Start Workflow

```go
// cmd/api/handlers/orders.go
package handlers

import (
    "net/http"
    "github.com/gin-gonic/gin"
    "go.temporal.io/sdk/client"
)

type OrderHandler struct {
    temporalClient client.Client
}

func (h *OrderHandler) CreateOrder(c *gin.Context) {
    var order models.Order
    if err := c.ShouldBindJSON(&order); err != nil {
        c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
        return
    }

    // Generate order ID
    order.OrderID = generateOrderID()
    order.CreatedAt = time.Now()
    order.Status = models.OrderStatusPending

    // Start workflow
    workflowOptions := client.StartWorkflowOptions{
        ID:        "order-" + order.OrderID,
        TaskQueue: "order-processing",
        // Workflow akan run sampai 90 hari
        WorkflowExecutionTimeout: 90 * 24 * time.Hour,
        // Retry policy untuk workflow itu sendiri
        RetryPolicy: &temporal.RetryPolicy{
            MaximumAttempts: 1,  // Don't retry entire workflow
        },
        // Search attributes untuk visibility
        SearchAttributes: map[string]interface{}{
            "CustomerId":   order.CustomerID,
            "OrderStatus":  string(order.Status),
            "TotalAmount":  order.TotalAmount,
            "CreatedAt":    order.CreatedAt,
        },
    }

    we, err := h.temporalClient.ExecuteWorkflow(
        context.Background(),
        workflowOptions,
        workflows.OrderWorkflow,
        order,
    )

    if err != nil {
        c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
        return
    }

    c.JSON(http.StatusCreated, gin.H{
        "orderId":    order.OrderID,
        "workflowId": we.GetID(),
        "runId":      we.GetRunID(),
    })
}
```

### 8. Client Usage - Query Workflow

```go
func (h *OrderHandler) GetOrderStatus(c *gin.Context) {
    orderID := c.Param("orderId")

    // Query workflow
    response, err := h.temporalClient.QueryWorkflow(
        context.Background(),
        "order-"+orderID,
        "",  // Latest run
        "getOrderState",
    )

    if err != nil {
        c.JSON(http.StatusNotFound, gin.H{"error": "Order not found"})
        return
    }

    var state models.OrderState
    if err := response.Get(&state); err != nil {
        c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
        return
    }

    c.JSON(http.StatusOK, state)
}
```

### 9. Client Usage - Send Signal

```go
func (h *OrderHandler) CancelOrder(c *gin.Context) {
    orderID := c.Param("orderId")

    var request struct {
        Reason string `json:"reason"`
    }

    if err := c.ShouldBindJSON(&request); err != nil {
        c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
        return
    }

    // Send signal
    err := h.temporalClient.SignalWorkflow(
        context.Background(),
        "order-"+orderID,
        "",  // Latest run
        "cancelOrder",
        request.Reason,
    )

    if err != nil {
        c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
        return
    }

    c.JSON(http.StatusOK, gin.H{"message": "Cancellation requested"})
}
```

### 10. Client Usage - Update Workflow

```go
func (h *OrderHandler) UpdateShippingAddress(c *gin.Context) {
    orderID := c.Param("orderId")

    var newAddress models.Address
    if err := c.ShouldBindJSON(&newAddress); err != nil {
        c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
        return
    }

    // Send update (synchronous!)
    updateHandle, err := h.temporalClient.UpdateWorkflow(
        context.Background(),
        client.UpdateWorkflowOptions{
            WorkflowID:   "order-" + orderID,
            UpdateName:   "updateShippingAddress",
            Args:         []interface{}{newAddress},
            WaitForStage: client.WorkflowUpdateStageCompleted,
        },
    )

    if err != nil {
        c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
        return
    }

    // Wait for update to complete
    err = updateHandle.Get(context.Background(), nil)
    if err != nil {
        c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
        return
    }

    c.JSON(http.StatusOK, gin.H{"message": "Address updated successfully"})
}
```

---

## Advanced Features

### 1. Cron Workflows - Daily Sales Report

```go
// workflows/analytics_workflows.go
func DailySalesReportWorkflow(ctx workflow.Context) error {
    ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
        StartToCloseTimeout: 30 * time.Minute,
    })

    // Get yesterday's date
    reportDate := workflow.Now(ctx).AddDate(0, 0, -1)

    // Generate report
    var report models.SalesReport
    err := workflow.ExecuteActivity(ctx, activities.GenerateSalesReport,
        reportDate,
    ).Get(ctx, &report)

    if err != nil {
        return err
    }

    // Send report to stakeholders
    err = workflow.ExecuteActivity(ctx, activities.SendReportEmail,
        report,
        []string{"ceo@flowmart.com", "cfo@flowmart.com"},
    ).Get(ctx, nil)

    return err
}

// Start cron workflow
func main() {
    // ...
    _, err := temporalClient.ExecuteWorkflow(
        context.Background(),
        client.StartWorkflowOptions{
            ID:           "daily-sales-report",
            TaskQueue:    "analytics",
            CronSchedule: "0 2 * * *",  // 2 AM daily
        },
        workflows.DailySalesReportWorkflow,
    )
}
```

### 2. Schedules - Complex Scheduling

```bash
# Create schedule via tctl
tctl schedule create \
    --schedule-id "weekly-inventory-audit" \
    --workflow-id "inventory-audit-{{.ScheduledTime.Format \"2006-01-02\"}}" \
    --task-queue "audit-operations" \
    --workflow-type "InventoryAuditWorkflow" \
    --cron "0 0 * * 0" \
    --overlap-policy "Skip" \
    --catchup-window "1h" \
    --pause-on-failure

# List schedules
tctl schedule list

# Describe schedule
tctl schedule describe --schedule-id "weekly-inventory-audit"

# Trigger immediately
tctl schedule trigger --schedule-id "weekly-inventory-audit"

# Pause schedule
tctl schedule toggle --schedule-id "weekly-inventory-audit" --pause --reason "Holiday period"
```

### 3. Worker Versioning - Safe Deployments

```go
// Version 1.0 - Initial deployment
func OrderWorkflow_V1(ctx workflow.Context, order models.Order) error {
    // Original implementation
    // ...
}

// Worker registration - V1
w := worker.New(c, "order-processing", worker.Options{
    BuildID:                 "v1.0.0",
    UseBuildIDForVersioning: true,
})
w.RegisterWorkflow(OrderWorkflow_V1)

// Version 2.0 - New implementation
func OrderWorkflow_V2(ctx workflow.Context, order models.Order) error {
    // Workflow dengan GetVersion untuk compatibility
    v := workflow.GetVersion(ctx, "fraud-check-enhancement", workflow.DefaultVersion, 2)

    if v == workflow.DefaultVersion {
        // Old behavior
        err = runBasicFraudCheck(ctx, order)
    } else {
        // New behavior - ML-based fraud detection
        err = runMLFraudCheck(ctx, order)
    }

    // ...
}

// Worker registration - V2
w := worker.New(c, "order-processing", worker.Options{
    BuildID:                 "v2.0.0",
    UseBuildIDForVersioning: true,
})
w.RegisterWorkflow(OrderWorkflow_V2)

// Create deployment
tctl task-queue update-build-ids add-new-default \
    --task-queue order-processing \
    --build-id "v2.0.0"

// Gradually shift traffic
tctl task-queue update-build-ids add-new-compatible \
    --task-queue order-processing \
    --build-id "v2.0.0" \
    --existing-compatible-build-id "v1.0.0"
```

### 4. Nexus Operations - Cross-Namespace RPC

```go
// Define Nexus service
type InventoryService struct{}

func (s *InventoryService) CheckAvailability(
    ctx context.Context,
    sku string,
) (int32, error) {
    // Implementation
    return s.db.GetAvailableQuantity(sku)
}

// Register Nexus service
w.RegisterNexusService(NexusService{
    Name: "inventory-service",
    Handler: &InventoryService{},
})

// Call dari workflow di different namespace
func OrderWorkflow(ctx workflow.Context, order models.Order) error {
    // Execute Nexus operation
    nexusCtx := workflow.WithNexusOperationOptions(ctx, workflow.NexusOperationOptions{
        Endpoint:            "inventory-service",
        Service:             "inventory-service",
        Operation:           "CheckAvailability",
        ScheduleToCloseTimeout: 10 * time.Second,
    })

    var quantity int32
    err := workflow.ExecuteNexusOperation(nexusCtx,
        "CheckAvailability",
        order.Items[0].SKU,
    ).Get(ctx, &quantity)

    // ...
}
```

### 5. Sessions - Resource Affinity

```go
func FileProcessingWorkflow(ctx workflow.Context, fileURL string) error {
    // Create session untuk ensure activities run on same worker
    sessionCtx, err := workflow.CreateSession(ctx, &workflow.SessionOptions{
        CreationTimeout:  time.Minute,
        ExecutionTimeout: time.Hour,
    })
    if err != nil {
        return err
    }
    defer workflow.CompleteSession(sessionCtx)

    // All activities dalam session run pada same worker
    // Ini berguna untuk file processing yang perlu local disk cache

    var localPath string
    err = workflow.ExecuteActivity(sessionCtx, activities.DownloadFile,
        fileURL,
    ).Get(sessionCtx, &localPath)

    // File sudah di-download, process di same worker
    err = workflow.ExecuteActivity(sessionCtx, activities.ProcessFile,
        localPath,
    ).Get(sessionCtx, nil)

    // Upload result dari same worker
    err = workflow.ExecuteActivity(sessionCtx, activities.UploadResult,
        localPath,
    ).Get(sessionCtx, nil)

    return nil
}
```

---

## Operational Tasks

### 1. Monitoring dengan tctl

```bash
# List running workflows
tctl workflow list

# Filter by status
tctl workflow list --query "WorkflowType='OrderWorkflow' AND ExecutionStatus='Running'"

# Show workflow details
tctl workflow show --workflow-id "order-ORD-12345"

# Describe workflow execution
tctl workflow describe --workflow-id "order-ORD-12345"

# View workflow history
tctl workflow show --workflow-id "order-ORD-12345" --show-detail

# Stack trace (untuk debugging stuck workflows)
tctl workflow stack --workflow-id "order-ORD-12345"
```

### 2. Admin Operations

```bash
# Terminate workflow (hard stop - no cleanup)
tctl workflow terminate --workflow-id "order-ORD-12345" --reason "Duplicate order"

# Cancel workflow (graceful - allows cleanup)
tctl workflow cancel --workflow-id "order-ORD-12345" --reason "Customer request"

# Reset workflow (time-travel debugging)
tctl workflow reset --workflow-id "order-ORD-12345" \
    --event-id 25 \
    --reason "Replay from payment completion"

# Batch operations
tctl workflow batch start \
    --query "WorkflowType='OrderWorkflow' AND CloseTime BETWEEN '2024-01-01' AND '2024-01-31'" \
    --reason "Data migration" \
    --batch-type "terminate"
```

### 3. Search Attributes

```bash
# List search attributes
tctl admin cluster get-search-attributes

# Add custom search attribute
tctl admin cluster add-search-attributes \
    --name "OrderPriority" \
    --type "Keyword"

# Query workflows
tctl workflow list \
    --query "CustomerId='CUST-123' AND OrderStatus='SHIPPED'"

# Complex query
tctl workflow list \
    --query "TotalAmount > 1000 AND CreatedAt > '2024-01-01T00:00:00Z'"
```

### 4. Archival

```bash
# Configure archival
cat > archival-config.yaml <<EOF
archival:
  history:
    state: "enabled"
    enableRead: true
    provider:
      s3:
        region: "us-west-2"
        bucket: "temporal-archival"
  visibility:
    state: "enabled"
    enableRead: true
    provider:
      s3:
        region: "us-west-2"
        bucket: "temporal-archival-visibility"
EOF

# Update namespace untuk enable archival
tctl namespace update flowmart \
    --history-archival-state "enabled" \
    --history-uri "s3://temporal-archival/history" \
    --visibility-archival-state "enabled" \
    --visibility-uri "s3://temporal-archival/visibility"

# Query archived workflows
tctl workflow list --archived --query "CloseTime < '2023-01-01T00:00:00Z'"
```

---

## Best Practices

### 1. Workflow Design

✅ **DO**:
- Keep workflows deterministic
- Use `workflow.Now()` instead of `time.Now()`
- Use `workflow.Sleep()` instead of `time.Sleep()`
- Use `workflow.SideEffect()` untuk non-deterministic operations
- Keep business logic di activities
- Use child workflows untuk modularity
- Implement idempotency di activities
- Use proper timeouts
- Handle cancellation gracefully

❌ **DON'T**:
- Jangan gunakan random numbers tanpa `SideEffect`
- Jangan access external state directly
- Jangan iterate over maps (non-deterministic order!)
- Jangan launch goroutines di workflow code
- Jangan use global variables yang mutate

### 2. Error Handling

```go
// Good - Structured error handling
func ProcessOrderActivity(ctx context.Context, order Order) error {
    // Transient error - will retry
    if err := db.SaveOrder(order); err != nil {
        return err
    }

    // Non-retryable error
    if order.Amount < 0 {
        return temporal.NewNonRetryableApplicationError(
            "invalid order amount",
            "InvalidAmount",
            nil,
        )
    }

    return nil
}
```

### 3. Performance

```go
// Use local activities untuk fast operations
ctx = workflow.WithLocalActivityOptions(ctx, workflow.LocalActivityOptions{
    ScheduleToCloseTimeout: 5 * time.Second,
})

err := workflow.ExecuteLocalActivity(ctx, ValidateOrder, order).Get(ctx, nil)

// Parallel execution
futures := []workflow.Future{}
for _, item := range order.Items {
    future := workflow.ExecuteActivity(ctx, CheckInventory, item)
    futures = append(futures, future)
}

// Wait all
for _, future := range futures {
    future.Get(ctx, nil)
}
```

### 4. Testing

```go
func TestOrderWorkflow(t *testing.T) {
    testSuite := &testsuite.WorkflowTestSuite{}
    env := testSuite.NewTestWorkflowEnvironment()

    // Mock activities
    env.OnActivity(activities.AuthorizePayment, mock.Anything, mock.Anything).
        Return("AUTH-123", nil)

    env.OnActivity(activities.ReserveInventory, mock.Anything, mock.Anything).
        Return("RES-456", nil)

    // Execute workflow
    env.ExecuteWorkflow(OrderWorkflow, testOrder)

    // Assertions
    require.True(t, env.IsWorkflowCompleted())
    require.NoError(t, env.GetWorkflowError())

    // Verify activity calls
    env.AssertExpectations(t)
}
```

---

## Kesimpulan

Use case e-commerce order processing ini mendemonstrasikan hampir semua fitur Temporal:

✅ **Features Covered**:
- Main workflows dan child workflows
- Activities dengan different retry policies
- Signals untuk external events
- Queries untuk real-time state
- Updates untuk synchronous modifications
- Long-running workflows (30+ days)
- Saga pattern untuk compensation
- Heartbeats untuk long activities
- Sessions untuk resource affinity
- Cron schedules
- Worker versioning
- Search attributes
- Nexus operations
- Error handling dan retries
- Cancellation handling
- Multiple task queues

Sistem ini production-ready dan bisa handle **high-volume traffic** dengan **strong durability guarantees**!
