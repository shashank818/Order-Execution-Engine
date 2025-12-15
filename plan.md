# Order Execution Engine - Detailed Implementation Plan

This document provides a comprehensive breakdown of the system architecture, flow, and implementation details.

---

## 📌 Table of Contents

1. [Requirements Summary](#requirements-summary)
2. [System Components](#system-components)
3. [Detailed Flow Diagrams](#detailed-flow-diagrams)
4. [Implementation Phases](#implementation-phases)
5. [File Structure & Responsibilities](#file-structure--responsibilities)
6. [Database Schema](#database-schema)
7. [API Specifications](#api-specifications)
8. [WebSocket Protocol](#websocket-protocol)
9. [Queue System Design](#queue-system-design)
10. [DEX Router Logic](#dex-router-logic)
11. [Error Handling & Retry Strategy](#error-handling--retry-strategy)
12. [Testing Strategy](#testing-strategy)
13. [Deployment Checklist](#deployment-checklist)

---

## 1. Requirements Summary

### Core Requirements (Must Have)

| Requirement | Description | Priority |
|-------------|-------------|----------|
| Market Order Execution | Execute swaps at current market price | HIGH |
| DEX Router | Compare Raydium vs Meteora, pick best price | HIGH |
| WebSocket Updates | Real-time status streaming | HIGH |
| Order Queue | BullMQ with 10 concurrent, 100/min rate | HIGH |
| Retry Logic | Exponential backoff, max 3 attempts | HIGH |
| PostgreSQL Storage | Persist order history | HIGH |
| Redis Cache | Store active orders | HIGH |

### Deliverables Checklist

- [ ] GitHub repo with clean commits
- [ ] Working API with order execution and routing
- [ ] WebSocket status updates
- [ ] Deployed to free hosting (public URL)
- [ ] 1-2 min YouTube demo video
- [ ] Postman/Insomnia collection
- [ ] ≥10 unit/integration tests

---

## 2. System Components

### 2.1 Component Overview

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                            ORDER EXECUTION ENGINE                            │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐  ┌─────────────────────┐│
│  │   Fastify   │  │  WebSocket  │  │   BullMQ    │  │    DEX Router       ││
│  │   Server    │  │   Manager   │  │   Queue     │  │ (Raydium + Meteora) ││
│  └─────────────┘  └─────────────┘  └─────────────┘  └─────────────────────┘│
│         │               │               │                    │              │
│         └───────────────┼───────────────┼────────────────────┘              │
│                         │               │                                   │
│                         ▼               ▼                                   │
│  ┌───────────────────────────────────────────────────────────────────────┐ │
│  │                        ORDER PROCESSOR                                 │ │
│  │   • Validates orders                                                   │ │
│  │   • Coordinates DEX routing                                           │ │
│  │   • Manages execution lifecycle                                       │ │
│  │   • Broadcasts status via WebSocket                                   │ │
│  └───────────────────────────────────────────────────────────────────────┘ │
│                         │               │                                   │
│                         ▼               ▼                                   │
│  ┌─────────────────────────┐  ┌─────────────────────────────────────────┐ │
│  │      PostgreSQL         │  │              Redis                       │ │
│  │  • orders table         │  │  • Active orders cache                   │ │
│  │  • execution_logs       │  │  • Queue state                           │ │
│  │  • routing_decisions    │  │  • WebSocket session mapping             │ │
│  └─────────────────────────┘  └─────────────────────────────────────────┘ │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

### 2.2 Component Responsibilities

| Component | Responsibility |
|-----------|---------------|
| **Fastify Server** | HTTP endpoints, request validation, WebSocket upgrades |
| **WebSocket Manager** | Maintain client connections, broadcast status updates |
| **BullMQ Queue** | Order queuing, rate limiting, concurrency control |
| **Order Processor** | Core execution logic, orchestrates the entire flow |
| **DEX Router** | Price fetching, comparison, optimal route selection |
| **PostgreSQL** | Persistent storage for orders and audit logs |
| **Redis** | Fast cache for active orders, queue backend |

---

## 3. Detailed Flow Diagrams

### 3.1 Complete Order Execution Flow

```
┌──────────┐         ┌──────────┐         ┌──────────┐         ┌──────────┐
│  Client  │         │  Server  │         │  Queue   │         │ Processor│
└────┬─────┘         └────┬─────┘         └────┬─────┘         └────┬─────┘
     │                    │                    │                    │
     │ POST /api/orders/execute               │                    │
     │ {tokenIn, tokenOut, amount}            │                    │
     │───────────────────▶│                    │                    │
     │                    │                    │                    │
     │                    │ Validate Order     │                    │
     │                    │ Generate orderId   │                    │
     │                    │ Save to PostgreSQL │                    │
     │                    │ (status: pending)  │                    │
     │                    │                    │                    │
     │                    │ Add to Queue       │                    │
     │                    │───────────────────▶│                    │
     │                    │                    │                    │
     │ 200 OK             │                    │                    │
     │ {orderId, wsUrl}   │                    │                    │
     │◀───────────────────│                    │                    │
     │                    │                    │                    │
     │ WebSocket Connect  │                    │                    │
     │ ws://server/ws/orders/{orderId}        │                    │
     │═══════════════════▶│                    │                    │
     │                    │                    │                    │
     │                    │                    │ Process Job        │
     │                    │                    │───────────────────▶│
     │                    │                    │                    │
     │ WS: {status: "pending"}                │                    │
     │◀══════════════════════════════════════════════════════════════
     │                    │                    │                    │
     │                    │                    │                    │ Fetch Quotes
     │                    │                    │                    │ ┌─────────┐
     │                    │                    │                    │►│ Raydium │
     │                    │                    │                    │ └────┬────┘
     │                    │                    │                    │      │
     │                    │                    │                    │ ┌────▼────┐
     │                    │                    │                    │►│ Meteora │
     │                    │                    │                    │ └─────────┘
     │                    │                    │                    │
     │ WS: {status: "routing", prices}        │                    │
     │◀══════════════════════════════════════════════════════════════
     │                    │                    │                    │
     │                    │                    │                    │ Compare & Select
     │                    │                    │                    │ Best DEX
     │                    │                    │                    │
     │ WS: {status: "building", selectedDex}  │                    │
     │◀══════════════════════════════════════════════════════════════
     │                    │                    │                    │
     │                    │                    │                    │ Build Transaction
     │                    │                    │                    │
     │ WS: {status: "submitted"}              │                    │
     │◀══════════════════════════════════════════════════════════════
     │                    │                    │                    │
     │                    │                    │                    │ Execute & Confirm
     │                    │                    │                    │
     │ WS: {status: "confirmed", txHash}      │                    │
     │◀══════════════════════════════════════════════════════════════
     │                    │                    │                    │
     │ WS: Connection Close                   │                    │
     │◀═══════════════════│                    │                    │
     │                    │                    │                    │
```

### 3.2 Retry Flow (On Failure)

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                           RETRY FLOW (Exponential Backoff)                   │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│   Attempt 1 (Failed)                                                        │
│        │                                                                    │
│        ▼                                                                    │
│   ┌─────────────────┐                                                       │
│   │ Wait 0ms        │  (Immediate retry)                                    │
│   └────────┬────────┘                                                       │
│            ▼                                                                │
│   Attempt 2 (Failed)                                                        │
│        │                                                                    │
│        ▼                                                                    │
│   ┌─────────────────┐                                                       │
│   │ Wait 2000ms     │  (2^1 * 1000ms)                                       │
│   └────────┬────────┘                                                       │
│            ▼                                                                │
│   Attempt 3 (Failed)                                                        │
│        │                                                                    │
│        ▼                                                                    │
│   ┌─────────────────┐                                                       │
│   │ Wait 4000ms     │  (2^2 * 1000ms)                                       │
│   └────────┬────────┘                                                       │
│            ▼                                                                │
│   Final Attempt (Still Failed)                                              │
│        │                                                                    │
│        ▼                                                                    │
│   ┌─────────────────────────────────────────────────────────────────────┐  │
│   │ Mark as FAILED                                                       │  │
│   │ • Save failure reason to PostgreSQL                                  │  │
│   │ • Emit "failed" status via WebSocket                                 │  │
│   │ • Log for post-mortem analysis                                       │  │
│   └─────────────────────────────────────────────────────────────────────┘  │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## 4. Implementation Phases

### Phase 1: Project Setup (Day 1)
```
Tasks:
├── Initialize Node.js + TypeScript project
├── Setup Fastify server with plugins
├── Configure PostgreSQL with Prisma ORM
├── Setup Redis connection
├── Configure BullMQ queue
├── Setup logging (pino/winston)
└── Create basic folder structure
```

### Phase 2: Core API (Day 1-2)
```
Tasks:
├── Create order validation schema (Zod/Joi)
├── Implement POST /api/orders/execute endpoint
├── Implement GET /api/orders/:orderId endpoint
├── Implement GET /api/orders (list with pagination)
├── Setup WebSocket endpoint
└── Create order ID generation utility
```

### Phase 3: DEX Router (Day 2-3)
```
Tasks:
├── Create MockDexRouter class
├── Implement getRaydiumQuote() with delay simulation
├── Implement getMeteorQuote() with delay simulation
├── Implement price comparison logic
├── Implement executeSwap() with mock transaction
├── Add logging for routing decisions
└── Handle slippage calculation
```

### Phase 4: Queue & Processor (Day 3-4)
```
Tasks:
├── Configure BullMQ with rate limiting
├── Set concurrency to 10
├── Implement order processor worker
├── Add exponential backoff retry logic
├── Integrate WebSocket status broadcasts
├── Handle job completion/failure events
└── Implement graceful shutdown
```

### Phase 5: Database Integration (Day 4)
```
Tasks:
├── Create Prisma schema (orders, execution_logs)
├── Run migrations
├── Implement order persistence service
├── Add Redis caching for active orders
├── Implement order history queries
└── Add indexing for performance
```

### Phase 6: Testing (Day 5)
```
Tasks:
├── Unit tests for DEX router (≥3 tests)
├── Unit tests for queue behavior (≥3 tests)
├── Integration tests for API endpoints (≥2 tests)
├── WebSocket lifecycle tests (≥2 tests)
├── End-to-end order flow test
└── Create Postman collection
```

### Phase 7: Deployment & Demo (Day 6)
```
Tasks:
├── Deploy to Railway/Render/Fly.io
├── Configure production environment
├── Record YouTube demo video
├── Update README with public URL
├── Final code cleanup and documentation
└── Create clean git commit history
```

---

## 5. File Structure & Responsibilities

```
src/
├── app.ts                          # Fastify app initialization
│   • Register plugins (cors, websocket, etc.)
│   • Register routes
│   • Error handling middleware
│
├── server.ts                       # Server entry point
│   • Start server
│   • Graceful shutdown handlers
│
├── config/
│   └── index.ts                    # Configuration management
│       • Load environment variables
│       • Export typed config object
│
├── api/
│   ├── routes/
│   │   ├── index.ts                # Route registration
│   │   ├── orders.ts               # Order endpoints
│   │   │   • POST /api/orders/execute
│   │   │   • GET /api/orders/:orderId
│   │   │   • GET /api/orders
│   │   └── health.ts               # Health check endpoint
│   │
│   ├── schemas/
│   │   └── orderSchema.ts          # Request/response validation
│   │       • executeOrderSchema
│   │       • orderResponseSchema
│   │
│   └── websocket/
│       └── orderUpdates.ts         # WebSocket handler
│           • Connection management
│           • Message broadcasting
│           • Client tracking
│
├── services/
│   ├── orderService.ts             # Order business logic
│   │   • createOrder()
│   │   • getOrderById()
│   │   • updateOrderStatus()
│   │   • getOrderHistory()
│   │
│   ├── dexRouter.ts                # DEX routing logic
│   │   • MockDexRouter class
│   │   • getRaydiumQuote()
│   │   • getMeteorQuote()
│   │   • compareAndSelectBestDex()
│   │   • executeSwap()
│   │
│   ├── raydiumService.ts           # Raydium-specific logic (mock)
│   │   • getQuote()
│   │   • executeSwap()
│   │
│   └── meteoraService.ts           # Meteora-specific logic (mock)
│       • getQuote()
│       • executeSwap()
│
├── queue/
│   ├── orderQueue.ts               # BullMQ queue setup
│   │   • Queue configuration
│   │   • Rate limiting settings
│   │   • Retry configuration
│   │
│   ├── orderProcessor.ts           # Queue worker
│   │   • Process order jobs
│   │   • Coordinate execution flow
│   │   • Handle status transitions
│   │   • Emit WebSocket updates
│   │
│   └── events.ts                   # Queue event handlers
│       • onCompleted
│       • onFailed
│       • onProgress
│
├── db/
│   ├── prisma/
│   │   ├── schema.prisma           # Database schema
│   │   └── migrations/             # Migration files
│   │
│   ├── client.ts                   # Prisma client singleton
│   │
│   └── redis.ts                    # Redis client
│       • Connection setup
│       • Active order cache methods
│
├── utils/
│   ├── logger.ts                   # Logging utility
│   │   • Structured logging
│   │   • Log levels
│   │
│   ├── helpers.ts                  # Common helpers
│   │   • generateOrderId()
│   │   • generateMockTxHash()
│   │   • sleep()
│   │   • calculateSlippage()
│   │
│   └── errors.ts                   # Custom error classes
│       • ValidationError
│       • ExecutionError
│       • DexRouterError
│
├── types/
│   └── index.ts                    # TypeScript definitions
│       • Order interface
│       • OrderStatus enum
│       • DexQuote interface
│       • ExecutionResult interface
│
└── __tests__/
    ├── unit/
    │   ├── dexRouter.test.ts       # DEX router unit tests
    │   ├── orderService.test.ts    # Order service tests
    │   └── helpers.test.ts         # Helper function tests
    │
    └── integration/
        ├── orderFlow.test.ts       # End-to-end order tests
        ├── websocket.test.ts       # WebSocket tests
        └── queue.test.ts           # Queue behavior tests
```

---

## 6. Database Schema

### PostgreSQL Schema (Prisma)

```prisma
// prisma/schema.prisma

generator client {
  provider = "prisma-client-js"
}

datasource db {
  provider = "postgresql"
  url      = env("DATABASE_URL")
}

enum OrderStatus {
  pending
  routing
  building
  submitted
  confirmed
  failed
}

enum DexType {
  raydium
  meteora
}

model Order {
  id              String        @id @default(uuid())
  orderId         String        @unique  // External order ID (ord_xxx)
  tokenIn         String
  tokenOut        String
  amount          Decimal       @db.Decimal(20, 8)
  slippage        Decimal       @db.Decimal(5, 4)
  status          OrderStatus   @default(pending)
  selectedDex     DexType?
  executedPrice   Decimal?      @db.Decimal(20, 8)
  txHash          String?
  errorMessage    String?
  retryCount      Int           @default(0)
  createdAt       DateTime      @default(now())
  updatedAt       DateTime      @updatedAt
  completedAt     DateTime?

  executionLogs   ExecutionLog[]
  routingDecision RoutingDecision?

  @@index([status])
  @@index([createdAt])
}

model ExecutionLog {
  id          String      @id @default(uuid())
  orderId     String
  order       Order       @relation(fields: [orderId], references: [id])
  status      OrderStatus
  message     String?
  metadata    Json?
  createdAt   DateTime    @default(now())

  @@index([orderId])
}

model RoutingDecision {
  id              String    @id @default(uuid())
  orderId         String    @unique
  order           Order     @relation(fields: [orderId], references: [id])
  raydiumPrice    Decimal   @db.Decimal(20, 8)
  raydiumFee      Decimal   @db.Decimal(10, 6)
  meteoraPrice    Decimal   @db.Decimal(20, 8)
  meteoraFee      Decimal   @db.Decimal(10, 6)
  selectedDex     DexType
  reason          String    // "Better price", "Lower fee", etc.
  createdAt       DateTime  @default(now())
}
```

### Redis Data Structures

```typescript
// Active Orders Cache
// Key: active_order:{orderId}
// Value: JSON string of order details
// TTL: 1 hour

// WebSocket Sessions
// Key: ws_session:{orderId}
// Value: WebSocket connection ID
// TTL: 30 minutes

// Rate Limiting
// Key: rate_limit:orders
// Value: Counter
// TTL: 60 seconds (resets every minute)
```

---

## 7. API Specifications

### POST /api/orders/execute

**Request:**
```typescript
interface ExecuteOrderRequest {
  tokenIn: string;     // Token to sell (e.g., "SOL")
  tokenOut: string;    // Token to buy (e.g., "USDC")
  amount: number;      // Amount of tokenIn to swap
  slippage?: number;   // Max slippage tolerance (default: 0.01 = 1%)
}
```

**Response (200 OK):**
```typescript
interface ExecuteOrderResponse {
  success: true;
  orderId: string;           // e.g., "ord_abc123xyz"
  message: string;
  wsUrl: string;             // WebSocket URL for updates
  estimatedCompletion: number; // Estimated ms to complete
}
```

**Error Response (400/500):**
```typescript
interface ErrorResponse {
  success: false;
  error: {
    code: string;
    message: string;
    details?: any;
  }
}
```

### GET /api/orders/:orderId

**Response (200 OK):**
```typescript
interface OrderDetailResponse {
  orderId: string;
  tokenIn: string;
  tokenOut: string;
  amount: string;
  slippage: string;
  status: OrderStatus;
  selectedDex?: 'raydium' | 'meteora';
  executedPrice?: string;
  txHash?: string;
  errorMessage?: string;
  retryCount: number;
  createdAt: string;
  completedAt?: string;
}
```

### GET /api/orders

**Query Parameters:**
```typescript
interface ListOrdersQuery {
  limit?: number;   // Default: 50, Max: 100
  offset?: number;  // Default: 0
  status?: OrderStatus;
}
```

**Response:**
```typescript
interface ListOrdersResponse {
  orders: OrderDetailResponse[];
  pagination: {
    total: number;
    limit: number;
    offset: number;
    hasMore: boolean;
  }
}
```

---

## 8. WebSocket Protocol

### Connection

```
URL: ws://server/ws/orders/{orderId}
```

### Message Format (Server → Client)

```typescript
interface WebSocketMessage {
  orderId: string;
  status: OrderStatus;
  timestamp: string;      // ISO 8601
  data?: {
    // For "routing" status
    raydiumPrice?: number;
    meteoraPrice?: number;
    
    // For "building" status
    selectedDex?: string;
    expectedPrice?: number;
    
    // For "confirmed" status
    txHash?: string;
    executedPrice?: number;
    dex?: string;
  };
  error?: string;        // For "failed" status
  attempt?: number;      // Current retry attempt
}
```

### Status Update Examples

```json
// 1. Pending
{"orderId": "ord_abc123", "status": "pending", "timestamp": "2025-12-15T10:00:00.000Z"}

// 2. Routing (with price comparison data)
{
  "orderId": "ord_abc123",
  "status": "routing",
  "timestamp": "2025-12-15T10:00:00.200Z",
  "data": {
    "raydiumPrice": 23.45,
    "meteoraPrice": 23.52
  }
}

// 3. Building
{
  "orderId": "ord_abc123",
  "status": "building",
  "timestamp": "2025-12-15T10:00:00.450Z",
  "data": {
    "selectedDex": "raydium",
    "expectedPrice": 23.45
  }
}

// 4. Submitted
{"orderId": "ord_abc123", "status": "submitted", "timestamp": "2025-12-15T10:00:00.600Z"}

// 5. Confirmed (Success)
{
  "orderId": "ord_abc123",
  "status": "confirmed",
  "timestamp": "2025-12-15T10:00:03.200Z",
  "data": {
    "txHash": "5xK3dPfG7hJ2kM9nQrS4tVwX6yZ8aB0cDeFgHiJkLmNoPqRsTuVwXyZ",
    "executedPrice": 23.44,
    "dex": "raydium"
  }
}

// 6. Failed
{
  "orderId": "ord_abc123",
  "status": "failed",
  "timestamp": "2025-12-15T10:00:05.000Z",
  "error": "Slippage exceeded maximum tolerance",
  "attempt": 3
}
```

---

## 9. Queue System Design

### BullMQ Configuration

```typescript
// Queue configuration
const orderQueueConfig = {
  connection: redisConnection,
  defaultJobOptions: {
    attempts: 3,                    // Max retry attempts
    backoff: {
      type: 'exponential',
      delay: 1000                   // Base delay: 1 second
    },
    removeOnComplete: {
      count: 1000                   // Keep last 1000 completed
    },
    removeOnFail: {
      count: 5000                   // Keep last 5000 failed for analysis
    }
  }
};

// Worker configuration
const workerConfig = {
  connection: redisConnection,
  concurrency: 10,                  // Process 10 orders simultaneously
  limiter: {
    max: 100,                       // Max 100 jobs
    duration: 60000                 // Per 60 seconds (1 minute)
  }
};
```

### Queue Flow Diagram

```
┌──────────────────────────────────────────────────────────────────────────────┐
│                              BULLMQ QUEUE SYSTEM                              │
├──────────────────────────────────────────────────────────────────────────────┤
│                                                                              │
│   ┌─────────────┐                                                            │
│   │ API Request │                                                            │
│   └──────┬──────┘                                                            │
│          │                                                                   │
│          ▼                                                                   │
│   ┌─────────────────────────────────────────────────────────────────────┐   │
│   │                         ORDER QUEUE                                  │   │
│   │   ┌───────┐ ┌───────┐ ┌───────┐ ┌───────┐ ┌───────┐               │   │
│   │   │ Job 1 │ │ Job 2 │ │ Job 3 │ │ Job 4 │ │ Job 5 │  ...          │   │
│   │   └───────┘ └───────┘ └───────┘ └───────┘ └───────┘               │   │
│   │                                                                      │   │
│   │   Rate Limit: 100 orders/minute                                     │   │
│   └─────────────────────────────────────────────────────────────────────┘   │
│                                   │                                          │
│                                   ▼                                          │
│   ┌─────────────────────────────────────────────────────────────────────┐   │
│   │                      WORKER POOL (Concurrency: 10)                   │   │
│   │                                                                      │   │
│   │   ┌────────┐ ┌────────┐ ┌────────┐ ┌────────┐ ┌────────┐          │   │
│   │   │Worker 1│ │Worker 2│ │Worker 3│ │Worker 4│ │Worker 5│  ...     │   │
│   │   └────────┘ └────────┘ └────────┘ └────────┘ └────────┘          │   │
│   │                                                                      │   │
│   └─────────────────────────────────────────────────────────────────────┘   │
│                                   │                                          │
│                    ┌──────────────┼──────────────┐                          │
│                    ▼              ▼              ▼                          │
│              ┌──────────┐  ┌──────────┐  ┌──────────┐                      │
│              │ Completed│  │  Failed  │  │ Delayed  │                      │
│              │  Queue   │  │  Queue   │  │  Queue   │                      │
│              └──────────┘  └──────────┘  └──────────┘                      │
│                                │              │                             │
│                                │              │ (Retry after backoff)       │
│                                │              └──────────────┐              │
│                                │                             │              │
│                                ▼                             │              │
│                    ┌──────────────────────┐                 │              │
│                    │ PostgreSQL Storage   │◀────────────────┘              │
│                    │ (Order History)      │                                │
│                    └──────────────────────┘                                │
│                                                                              │
└──────────────────────────────────────────────────────────────────────────────┘
```

---

## 10. DEX Router Logic

### Price Comparison Algorithm

```typescript
interface DexQuote {
  dex: 'raydium' | 'meteora';
  price: number;           // Output tokens per input token
  fee: number;             // Trading fee percentage
  effectivePrice: number;  // price * (1 - fee)
  latency: number;         // Response time in ms
}

function selectBestDex(raydiumQuote: DexQuote, meteoraQuote: DexQuote): DexQuote {
  // Calculate effective price (accounting for fees)
  const raydiumEffective = raydiumQuote.price * (1 - raydiumQuote.fee);
  const meteoraEffective = meteoraQuote.price * (1 - meteoraQuote.fee);
  
  // Log routing decision
  logger.info('DEX Comparison', {
    raydium: { price: raydiumQuote.price, fee: raydiumQuote.fee, effective: raydiumEffective },
    meteora: { price: meteoraQuote.price, fee: meteoraQuote.fee, effective: meteoraEffective },
    winner: raydiumEffective >= meteoraEffective ? 'raydium' : 'meteora'
  });
  
  // Select DEX with better effective price
  return raydiumEffective >= meteoraEffective ? raydiumQuote : meteoraQuote;
}
```

### Mock Implementation

```typescript
class MockDexRouter {
  private basePrice: number = 23.50; // Base SOL/USDC price

  async getRaydiumQuote(tokenIn: string, tokenOut: string, amount: number): Promise<DexQuote> {
    const startTime = Date.now();
    
    // Simulate network delay (150-250ms)
    await this.sleep(150 + Math.random() * 100);
    
    // Generate price with ±2% variance
    const price = this.basePrice * (0.98 + Math.random() * 0.04);
    
    return {
      dex: 'raydium',
      price,
      fee: 0.003,  // 0.3% fee
      effectivePrice: price * (1 - 0.003),
      latency: Date.now() - startTime
    };
  }

  async getMeteorQuote(tokenIn: string, tokenOut: string, amount: number): Promise<DexQuote> {
    const startTime = Date.now();
    
    // Simulate network delay (150-250ms)
    await this.sleep(150 + Math.random() * 100);
    
    // Generate price with ±2.5% variance
    const price = this.basePrice * (0.975 + Math.random() * 0.05);
    
    return {
      dex: 'meteora',
      price,
      fee: 0.002,  // 0.2% fee
      effectivePrice: price * (1 - 0.002),
      latency: Date.now() - startTime
    };
  }

  async executeSwap(selectedDex: 'raydium' | 'meteora', order: Order): Promise<ExecutionResult> {
    // Simulate execution delay (2-3 seconds)
    await this.sleep(2000 + Math.random() * 1000);
    
    // 95% success rate
    if (Math.random() < 0.05) {
      throw new Error('Transaction failed: Network congestion');
    }
    
    return {
      txHash: this.generateMockTxHash(),
      executedPrice: order.expectedPrice * (0.999 + Math.random() * 0.002),
      timestamp: new Date().toISOString()
    };
  }

  private generateMockTxHash(): string {
    const chars = 'ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz123456789';
    return Array.from({ length: 64 }, () => 
      chars[Math.floor(Math.random() * chars.length)]
    ).join('');
  }

  private sleep(ms: number): Promise<void> {
    return new Promise(resolve => setTimeout(resolve, ms));
  }
}
```

---

## 11. Error Handling & Retry Strategy

### Error Categories

```typescript
enum ErrorCategory {
  VALIDATION = 'VALIDATION',      // Invalid input, reject immediately
  NETWORK = 'NETWORK',            // Network issues, retry
  SLIPPAGE = 'SLIPPAGE',          // Slippage exceeded, retry
  LIQUIDITY = 'LIQUIDITY',        // Insufficient liquidity, fail
  UNKNOWN = 'UNKNOWN'             // Unknown error, retry once
}

const ERROR_RETRY_MAP: Record<ErrorCategory, boolean> = {
  VALIDATION: false,  // Don't retry validation errors
  NETWORK: true,      // Retry network errors
  SLIPPAGE: true,     // Retry slippage errors (price may change)
  LIQUIDITY: false,   // Don't retry liquidity errors
  UNKNOWN: true       // Retry unknown errors
};
```

### Retry Implementation

```typescript
// BullMQ job processor with retry handling
async function processOrder(job: Job<OrderJob>): Promise<OrderResult> {
  const { orderId, order } = job.data;
  
  try {
    // Execute order flow
    await executeOrder(orderId, order);
    return { success: true };
    
  } catch (error) {
    const category = categorizeError(error);
    
    // Log for post-mortem analysis
    await saveExecutionLog(orderId, {
      attempt: job.attemptsMade,
      error: error.message,
      category,
      timestamp: new Date()
    });
    
    // Determine if we should retry
    if (!ERROR_RETRY_MAP[category]) {
      // Don't retry, mark as permanently failed
      await updateOrderStatus(orderId, 'failed', error.message);
      throw new UnrecoverableError(error.message);
    }
    
    // Check if max retries reached
    if (job.attemptsMade >= 3) {
      await updateOrderStatus(orderId, 'failed', error.message);
      throw new UnrecoverableError(`Max retries exceeded: ${error.message}`);
    }
    
    // Throw error to trigger BullMQ retry with backoff
    throw error;
  }
}
```

---

## 12. Testing Strategy

### Test Categories (≥10 tests required)

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                           TEST COVERAGE PLAN                                 │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  UNIT TESTS (6 tests)                                                       │
│  ├── DEX Router (3 tests)                                                   │
│  │   ├── [1] getRaydiumQuote returns valid quote with correct structure     │
│  │   ├── [2] getMeteorQuote returns valid quote with correct structure      │
│  │   └── [3] selectBestDex chooses DEX with better effective price          │
│  │                                                                          │
│  ├── Queue Behavior (2 tests)                                               │
│  │   ├── [4] Order added to queue with correct job data                     │
│  │   └── [5] Failed jobs trigger retry with exponential backoff             │
│  │                                                                          │
│  └── Helpers (1 test)                                                       │
│      └── [6] generateOrderId creates unique IDs with correct format         │
│                                                                             │
│  INTEGRATION TESTS (4 tests)                                                │
│  ├── API Endpoints (2 tests)                                                │
│  │   ├── [7] POST /api/orders/execute creates order and returns orderId     │
│  │   └── [8] GET /api/orders/:orderId returns correct order details         │
│  │                                                                          │
│  └── WebSocket Lifecycle (2 tests)                                          │
│      ├── [9] WebSocket connection receives all status updates in order      │
│      └── [10] WebSocket sends failed status with error on failure           │
│                                                                             │
│  OPTIONAL: End-to-End Test                                                  │
│  └── [Bonus] Complete order flow from submission to confirmation            │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

### Test Commands

```bash
# Run all tests
npm test

# Run with coverage (aim for >80%)
npm run test:coverage

# Run only unit tests
npm run test:unit

# Run only integration tests
npm run test:integration
```

---

## 13. Deployment Checklist

### Pre-Deployment

- [ ] All tests passing
- [ ] Environment variables documented
- [ ] Database migrations ready
- [ ] Redis connection configured
- [ ] Logging configured for production
- [ ] Error tracking setup (optional: Sentry)

### Deployment Options (Free Tier)

| Platform | Database | Redis | Notes |
|----------|----------|-------|-------|
| Railway | PostgreSQL included | Redis included | Easiest setup |
| Render | PostgreSQL included | Need external | Good free tier |
| Fly.io | Need external | Need Upstash | Most control |
| Vercel | Need Neon/Supabase | Need Upstash | Serverless |

### Recommended: Railway Deployment

```bash
# Install Railway CLI
npm install -g @railway/cli

# Login
railway login

# Initialize project
railway init

# Add PostgreSQL
railway add --database postgresql

# Add Redis
railway add --database redis

# Deploy
railway up
```

### Post-Deployment

- [ ] Verify API endpoints working
- [ ] Test WebSocket connection
- [ ] Submit test orders
- [ ] Check logs for errors
- [ ] Update README with public URL
- [ ] Record demo video

---

## 📝 Notes for Implementation

1. **Start with Mock Implementation**: Focus on architecture first, real DEX integration is bonus.

2. **WebSocket Management**: Use a Map to track orderId → WebSocket connections for broadcasting.

3. **Graceful Shutdown**: Handle SIGTERM to finish processing orders before shutdown.

4. **Logging**: Log all routing decisions for transparency (required in spec).

5. **Video Demo Must Show**:
   - Submit 3-5 orders simultaneously
   - WebSocket showing all status transitions
   - DEX routing decisions in logs
   - Queue processing multiple orders

---

## 🔗 Quick Links

- [Raydium SDK Demo](https://github.com/raydium-io/raydium-sdk-V2-demo)
- [Meteora Docs](https://docs.meteora.ag/)
- [Solana Faucet](https://faucet.solana.com)
- [BullMQ Docs](https://docs.bullmq.io/)
- [Fastify Docs](https://fastify.dev/docs/latest/)

