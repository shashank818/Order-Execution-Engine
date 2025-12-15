# Learning Guide: Order Execution Engine

A comprehensive guide to understand all the technologies, concepts, and components used in this project.

---

## 📚 Table of Contents

1. [HTTP vs WebSocket - The Basics](#1-http-vs-websocket---the-basics)
2. [WebSocket Deep Dive](#2-websocket-deep-dive)
3. [HTTP to WebSocket Upgrade](#3-http-to-websocket-upgrade)
4. [Fastify Server Framework](#4-fastify-server-framework)
5. [REST API Handler](#5-rest-api-handler)
6. [BullMQ - Job Queue System](#6-bullmq---job-queue-system)
7. [Redis - In-Memory Database](#7-redis---in-memory-database)
8. [Order Processor - The Worker](#8-order-processor---the-worker)
9. [DEX (Decentralized Exchange)](#9-dex-decentralized-exchange)
10. [Raydium - AMM DEX](#10-raydium---amm-dex)
11. [Meteora - Dynamic AMM](#11-meteora---dynamic-amm)
12. [DEX Router - Price Comparison](#12-dex-router---price-comparison)
13. [PostgreSQL - Relational Database](#13-postgresql---relational-database)
14. [Prisma ORM](#14-prisma-orm)
15. [How Everything Works Together](#15-how-everything-works-together)

---

## 1. HTTP vs WebSocket - The Basics

### What is HTTP?

HTTP (HyperText Transfer Protocol) is like sending a letter:
- **Request-Response Model**: You send a request, server sends back a response, connection closes
- **Stateless**: Each request is independent, server doesn't remember previous requests
- **One-way initiated**: Only client can start communication

```
┌────────┐                      ┌────────┐
│ Client │ ──── Request ──────▶ │ Server │
│        │ ◀─── Response ────── │        │
└────────┘                      └────────┘
         Connection Closed ❌
```

**Example: Checking order status with HTTP**
```javascript
// Client has to keep asking "Is my order done yet?"
setInterval(async () => {
  const response = await fetch('/api/orders/123');
  const order = await response.json();
  console.log(order.status); // "pending"... "pending"... "confirmed"!
}, 1000); // Polling every 1 second - INEFFICIENT! 😫
```

**Problems with HTTP for real-time updates:**
- 🔴 Client must keep asking (polling)
- 🔴 Wastes bandwidth and server resources
- 🔴 Updates are delayed (up to polling interval)
- 🔴 Server can't push updates to client

### What is WebSocket?

WebSocket is like a phone call:
- **Full-duplex**: Both sides can talk simultaneously
- **Persistent connection**: Connection stays open
- **Real-time**: Server can push updates instantly

```
┌────────┐                      ┌────────┐
│ Client │ ◀═══════════════════▶│ Server │
│        │   Persistent         │        │
│        │   Connection         │        │
│        │   (Both can send     │        │
│        │    anytime)          │        │
└────────┘                      └────────┘
         Connection Stays Open ✅
```

**Example: Getting order updates with WebSocket**
```javascript
// Server pushes updates to client - EFFICIENT! 🎉
const ws = new WebSocket('ws://server/orders/123');

ws.onmessage = (event) => {
  const update = JSON.parse(event.data);
  console.log(update.status); // Server pushes: "pending" → "routing" → "confirmed"
};
```

**Benefits of WebSocket:**
- ✅ Server pushes updates instantly
- ✅ No wasted requests
- ✅ True real-time communication
- ✅ Lower latency

---

## 2. WebSocket Deep Dive

### How WebSocket Connection Works

```
┌──────────────────────────────────────────────────────────────────────────────┐
│                        WEBSOCKET LIFECYCLE                                    │
├──────────────────────────────────────────────────────────────────────────────┤
│                                                                              │
│  1. OPENING HANDSHAKE (HTTP Upgrade)                                         │
│     ┌────────┐                              ┌────────┐                       │
│     │ Client │ ─── HTTP Upgrade Request ──▶ │ Server │                       │
│     │        │ ◀── HTTP 101 Switching ───── │        │                       │
│     └────────┘                              └────────┘                       │
│                                                                              │
│  2. DATA TRANSFER (WebSocket Frames)                                         │
│     ┌────────┐                              ┌────────┐                       │
│     │ Client │ ◀══════ Message ════════════▶│ Server │                       │
│     │        │ ◀══════ Message ════════════▶│        │                       │
│     │        │ ◀══════ Message ════════════▶│        │                       │
│     └────────┘     (bidirectional)          └────────┘                       │
│                                                                              │
│  3. CLOSING HANDSHAKE                                                        │
│     ┌────────┐                              ┌────────┐                       │
│     │ Client │ ─── Close Frame ───────────▶ │ Server │                       │
│     │        │ ◀── Close Frame ──────────── │        │                       │
│     └────────┘                              └────────┘                       │
│                                                                              │
└──────────────────────────────────────────────────────────────────────────────┘
```

### WebSocket Events

```javascript
const ws = new WebSocket('ws://localhost:3000/ws/orders/123');

// 1. Connection opened
ws.onopen = () => {
  console.log('Connected! 🟢');
};

// 2. Message received from server
ws.onmessage = (event) => {
  const data = JSON.parse(event.data);
  console.log('Received:', data);
  // { orderId: "123", status: "routing", ... }
};

// 3. Error occurred
ws.onerror = (error) => {
  console.log('Error! 🔴', error);
};

// 4. Connection closed
ws.onclose = () => {
  console.log('Disconnected! ⚪');
};

// Send message TO server (if needed)
ws.send(JSON.stringify({ action: 'subscribe', orderId: '123' }));
```

### In Our Project: WebSocket for Order Updates

```
User submits order
       │
       ▼
┌─────────────────┐
│ POST /api/order │  ← Regular HTTP request
│ Returns orderId │
└────────┬────────┘
         │
         ▼
┌─────────────────────────────────────────┐
│ WebSocket: ws://server/ws/orders/{id}   │  ← WebSocket connection
│                                         │
│  Server pushes updates:                 │
│  ┌─────────────────────────────────┐   │
│  │ {"status": "pending"}           │   │
│  │ {"status": "routing", prices:{}}│   │
│  │ {"status": "building"}          │   │
│  │ {"status": "submitted"}         │   │
│  │ {"status": "confirmed", txHash} │   │
│  └─────────────────────────────────┘   │
└─────────────────────────────────────────┘
```

---

## 3. HTTP to WebSocket Upgrade

### What is "Upgrade"?

The WebSocket connection starts as a regular HTTP request, then "upgrades" to WebSocket protocol. Think of it like:
- You call a customer service number (HTTP)
- They transfer you to a specialist line (WebSocket)
- Now you have a direct, persistent connection

### The Upgrade Process

```
┌────────────────────────────────────────────────────────────────────────────┐
│                        HTTP TO WEBSOCKET UPGRADE                            │
├────────────────────────────────────────────────────────────────────────────┤
│                                                                            │
│  STEP 1: Client sends HTTP request with upgrade headers                    │
│  ──────────────────────────────────────────────────────                   │
│                                                                            │
│  GET /ws/orders/123 HTTP/1.1                                              │
│  Host: server.com                                                          │
│  Upgrade: websocket            ← "I want to upgrade to WebSocket"         │
│  Connection: Upgrade           ← "Please upgrade the connection"          │
│  Sec-WebSocket-Key: x3JJHMb... ← Security key                             │
│  Sec-WebSocket-Version: 13     ← WebSocket version                        │
│                                                                            │
│                                                                            │
│  STEP 2: Server accepts and switches protocol                              │
│  ──────────────────────────────────────────────                           │
│                                                                            │
│  HTTP/1.1 101 Switching Protocols   ← "OK, switching!"                    │
│  Upgrade: websocket                                                        │
│  Connection: Upgrade                                                       │
│  Sec-WebSocket-Accept: HSmrc0s...   ← Proof server understood             │
│                                                                            │
│                                                                            │
│  STEP 3: Connection is now WebSocket                                       │
│  ──────────────────────────────────────                                   │
│                                                                            │
│  Client ◀═══════════════════════════▶ Server                              │
│          (WebSocket frames now)                                            │
│                                                                            │
└────────────────────────────────────────────────────────────────────────────┘
```

### In Fastify Code

```typescript
// Fastify handles the upgrade automatically with @fastify/websocket plugin
import fastify from 'fastify';
import websocket from '@fastify/websocket';

const app = fastify();
app.register(websocket);

// This route handles both HTTP and WebSocket!
app.get('/ws/orders/:orderId', { websocket: true }, (connection, req) => {
  // 'connection' is the WebSocket connection (already upgraded!)
  
  const orderId = req.params.orderId;
  
  // Send message to client
  connection.socket.send(JSON.stringify({
    orderId,
    status: 'connected',
    message: 'Subscribed to order updates'
  }));
  
  // Handle messages from client
  connection.socket.on('message', (message) => {
    console.log('Client said:', message.toString());
  });
  
  // Handle connection close
  connection.socket.on('close', () => {
    console.log('Client disconnected');
  });
});
```

---

## 4. Fastify Server Framework

### What is Fastify?

Fastify is a **web framework for Node.js** - like Express.js but faster and more modern. It helps you:
- Create HTTP endpoints (REST APIs)
- Handle WebSocket connections
- Validate requests
- Organize your code with plugins

### Why Fastify over Express?

| Feature | Express | Fastify |
|---------|---------|---------|
| Speed | ~15,000 req/sec | ~77,000 req/sec |
| Schema validation | Manual | Built-in |
| TypeScript | Add-on | First-class support |
| WebSocket | External package | Easy plugin |
| Logging | Manual | Built-in (pino) |

### Fastify Architecture

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                           FASTIFY APPLICATION                                │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  ┌───────────────────────────────────────────────────────────────────────┐ │
│  │                           PLUGINS                                      │ │
│  │  ┌──────────┐ ┌──────────┐ ┌──────────┐ ┌──────────┐ ┌──────────┐   │ │
│  │  │  CORS    │ │WebSocket │ │  Auth    │ │ Swagger  │ │ Database │   │ │
│  │  └──────────┘ └──────────┘ └──────────┘ └──────────┘ └──────────┘   │ │
│  └───────────────────────────────────────────────────────────────────────┘ │
│                                                                             │
│  ┌───────────────────────────────────────────────────────────────────────┐ │
│  │                           HOOKS (Middleware)                           │ │
│  │  onRequest → preParsing → preValidation → preHandler → Response       │ │
│  └───────────────────────────────────────────────────────────────────────┘ │
│                                                                             │
│  ┌───────────────────────────────────────────────────────────────────────┐ │
│  │                           ROUTES                                       │ │
│  │  ┌─────────────────────────────────────────────────────────────────┐ │ │
│  │  │ GET  /api/health           → healthHandler                      │ │ │
│  │  │ POST /api/orders/execute   → executeOrderHandler                │ │ │
│  │  │ GET  /api/orders/:id       → getOrderHandler                    │ │ │
│  │  │ GET  /ws/orders/:id        → WebSocket handler                  │ │ │
│  │  └─────────────────────────────────────────────────────────────────┘ │ │
│  └───────────────────────────────────────────────────────────────────────┘ │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

### Basic Fastify Setup

```typescript
import Fastify from 'fastify';
import cors from '@fastify/cors';
import websocket from '@fastify/websocket';

// Create Fastify instance with logging
const app = Fastify({
  logger: true  // Enables built-in logging
});

// Register plugins
app.register(cors);           // Allow cross-origin requests
app.register(websocket);      // Enable WebSocket support

// Define a route
app.get('/api/health', async (request, reply) => {
  return { status: 'ok', timestamp: new Date().toISOString() };
});

// Start the server
app.listen({ port: 3000, host: '0.0.0.0' }, (err, address) => {
  if (err) {
    app.log.error(err);
    process.exit(1);
  }
  console.log(`Server listening at ${address}`);
});
```

---

## 5. REST API Handler

### What is a REST API?

REST (Representational State Transfer) is a way to design web APIs:
- Uses HTTP methods (GET, POST, PUT, DELETE)
- Uses URLs to identify resources
- Stateless - each request contains all information needed

### HTTP Methods Explained

| Method | Purpose | Example |
|--------|---------|---------|
| **GET** | Read/retrieve data | Get order details |
| **POST** | Create new resource | Submit new order |
| **PUT** | Update entire resource | Replace order |
| **PATCH** | Update part of resource | Update order status |
| **DELETE** | Remove resource | Cancel order |

### REST API Handler in Our Project

```typescript
// routes/orders.ts

import { FastifyInstance } from 'fastify';
import { orderService } from '../services/orderService';
import { orderQueue } from '../queue/orderQueue';

// Schema for request validation
const executeOrderSchema = {
  body: {
    type: 'object',
    required: ['tokenIn', 'tokenOut', 'amount'],
    properties: {
      tokenIn: { type: 'string' },
      tokenOut: { type: 'string' },
      amount: { type: 'number', minimum: 0 },
      slippage: { type: 'number', minimum: 0, maximum: 1, default: 0.01 }
    }
  }
};

export async function orderRoutes(app: FastifyInstance) {
  
  // ═══════════════════════════════════════════════════════════════════════
  // POST /api/orders/execute - Submit a new order
  // ═══════════════════════════════════════════════════════════════════════
  app.post('/api/orders/execute', {
    schema: executeOrderSchema  // Fastify validates request automatically!
  }, async (request, reply) => {
    
    // 1. Extract data from request body
    const { tokenIn, tokenOut, amount, slippage } = request.body;
    
    // 2. Generate unique order ID
    const orderId = generateOrderId();  // "ord_abc123xyz"
    
    // 3. Save order to database (status: pending)
    await orderService.createOrder({
      orderId,
      tokenIn,
      tokenOut,
      amount,
      slippage,
      status: 'pending'
    });
    
    // 4. Add order to processing queue
    await orderQueue.add('process-order', {
      orderId,
      tokenIn,
      tokenOut,
      amount,
      slippage
    });
    
    // 5. Return response with orderId and WebSocket URL
    return reply.status(200).send({
      success: true,
      orderId,
      message: 'Order queued for execution',
      wsUrl: `ws://${request.hostname}/ws/orders/${orderId}`
    });
  });
  
  // ═══════════════════════════════════════════════════════════════════════
  // GET /api/orders/:orderId - Get order details
  // ═══════════════════════════════════════════════════════════════════════
  app.get('/api/orders/:orderId', async (request, reply) => {
    
    const { orderId } = request.params;
    
    // Fetch order from database
    const order = await orderService.getOrderById(orderId);
    
    if (!order) {
      return reply.status(404).send({
        success: false,
        error: 'Order not found'
      });
    }
    
    return reply.send({
      success: true,
      order
    });
  });
  
  // ═══════════════════════════════════════════════════════════════════════
  // GET /api/orders - List all orders (with pagination)
  // ═══════════════════════════════════════════════════════════════════════
  app.get('/api/orders', async (request, reply) => {
    
    const { limit = 50, offset = 0, status } = request.query;
    
    const orders = await orderService.getOrders({ limit, offset, status });
    
    return reply.send({
      success: true,
      orders,
      pagination: {
        limit,
        offset,
        total: orders.length
      }
    });
  });
}
```

### Request Flow Through Handler

```
┌──────────────────────────────────────────────────────────────────────────────┐
│                    REQUEST FLOW THROUGH REST API HANDLER                      │
├──────────────────────────────────────────────────────────────────────────────┤
│                                                                              │
│  Client Request                                                              │
│       │                                                                      │
│       │  POST /api/orders/execute                                           │
│       │  Body: { tokenIn: "SOL", tokenOut: "USDC", amount: 1.5 }           │
│       │                                                                      │
│       ▼                                                                      │
│  ┌─────────────────────────────────────────────────────────────────────┐    │
│  │ FASTIFY RECEIVES REQUEST                                             │    │
│  │ • Parses URL: /api/orders/execute                                    │    │
│  │ • Parses HTTP method: POST                                           │    │
│  │ • Parses body: JSON → Object                                         │    │
│  └────────────────────────────────┬────────────────────────────────────┘    │
│                                   │                                          │
│                                   ▼                                          │
│  ┌─────────────────────────────────────────────────────────────────────┐    │
│  │ SCHEMA VALIDATION                                                    │    │
│  │ • Is tokenIn a string? ✓                                            │    │
│  │ • Is tokenOut a string? ✓                                           │    │
│  │ • Is amount a positive number? ✓                                    │    │
│  │ • All required fields present? ✓                                    │    │
│  └────────────────────────────────┬────────────────────────────────────┘    │
│                                   │                                          │
│                                   ▼                                          │
│  ┌─────────────────────────────────────────────────────────────────────┐    │
│  │ ROUTE HANDLER EXECUTES                                               │    │
│  │ • Generate orderId                                                   │    │
│  │ • Save to database                                                   │    │
│  │ • Add to queue                                                       │    │
│  │ • Prepare response                                                   │    │
│  └────────────────────────────────┬────────────────────────────────────┘    │
│                                   │                                          │
│                                   ▼                                          │
│  ┌─────────────────────────────────────────────────────────────────────┐    │
│  │ SEND RESPONSE                                                        │    │
│  │ Status: 200 OK                                                       │    │
│  │ Body: { success: true, orderId: "ord_abc123", wsUrl: "ws://..." }   │    │
│  └─────────────────────────────────────────────────────────────────────┘    │
│                                                                              │
└──────────────────────────────────────────────────────────────────────────────┘
```

---

## 6. BullMQ - Job Queue System

### What is a Job Queue?

A job queue is like a waiting line at a restaurant:
- Customers (jobs) arrive and wait in line (queue)
- Waiters (workers) serve customers one at a time
- Even if many customers arrive at once, they're handled in order
- If a waiter makes a mistake, customer goes back in line (retry)

### Why Do We Need a Queue?

**Without a queue (BAD):**
```
100 orders arrive at same time
         │
         ▼
┌─────────────────────┐
│ Server tries to     │
│ process ALL 100     │  → Server crashes! 💥
│ simultaneously      │  → Memory overflow
│                     │  → Requests timeout
└─────────────────────┘
```

**With a queue (GOOD):**
```
100 orders arrive at same time
         │
         ▼
┌─────────────────────┐
│ Orders go into      │
│ QUEUE               │
│ [1][2][3]...[100]   │
└─────────────────────┘
         │
         ▼
┌─────────────────────┐
│ Workers process     │
│ 10 at a time        │  → Controlled processing ✅
│ (concurrency: 10)   │  → Server stays healthy
│                     │  → No crashes
└─────────────────────┘
```

### BullMQ Concepts

```
┌──────────────────────────────────────────────────────────────────────────────┐
│                            BULLMQ ARCHITECTURE                                │
├──────────────────────────────────────────────────────────────────────────────┤
│                                                                              │
│  ┌─────────────┐                                                             │
│  │  PRODUCER   │  ← Your API that adds jobs to the queue                    │
│  └──────┬──────┘                                                             │
│         │                                                                    │
│         │ queue.add('job-name', { data })                                   │
│         │                                                                    │
│         ▼                                                                    │
│  ┌──────────────────────────────────────────────────────────────────────┐   │
│  │                            QUEUE                                      │   │
│  │  Stored in Redis (fast, persistent)                                   │   │
│  │                                                                       │   │
│  │  ┌─────────────────────────────────────────────────────────────────┐ │   │
│  │  │ Waiting Jobs                                                     │ │   │
│  │  │ [Job 1] [Job 2] [Job 3] [Job 4] [Job 5] ...                     │ │   │
│  │  └─────────────────────────────────────────────────────────────────┘ │   │
│  │                                                                       │   │
│  │  ┌─────────────────────────────────────────────────────────────────┐ │   │
│  │  │ Active Jobs (being processed)                                    │ │   │
│  │  │ [Job A] [Job B] [Job C] ... (max 10 concurrent)                 │ │   │
│  │  └─────────────────────────────────────────────────────────────────┘ │   │
│  │                                                                       │   │
│  │  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐               │   │
│  │  │  Completed   │  │   Failed     │  │   Delayed    │               │   │
│  │  │  Jobs ✅     │  │   Jobs ❌    │  │   Jobs ⏰    │               │   │
│  │  └──────────────┘  └──────────────┘  └──────────────┘               │   │
│  └──────────────────────────────────────────────────────────────────────┘   │
│                                   │                                          │
│                                   ▼                                          │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐                          │
│  │  WORKER 1   │  │  WORKER 2   │  │  WORKER N   │  ← Process jobs         │
│  └─────────────┘  └─────────────┘  └─────────────┘                          │
│                                                                              │
└──────────────────────────────────────────────────────────────────────────────┘
```

### BullMQ in Our Project

```typescript
// queue/orderQueue.ts

import { Queue, Worker, Job } from 'bullmq';
import Redis from 'ioredis';

// Redis connection (BullMQ stores jobs in Redis)
const connection = new Redis({
  host: 'localhost',
  port: 6379,
  maxRetriesPerRequest: null  // Required for BullMQ
});

// ═══════════════════════════════════════════════════════════════════════════
// CREATE THE QUEUE
// ═══════════════════════════════════════════════════════════════════════════
export const orderQueue = new Queue('orders', {
  connection,
  defaultJobOptions: {
    // Retry configuration
    attempts: 3,                    // Try 3 times before failing
    backoff: {
      type: 'exponential',          // Wait longer between each retry
      delay: 1000                   // Start with 1 second delay
    },
    // Cleanup old jobs
    removeOnComplete: {
      count: 1000                   // Keep last 1000 completed jobs
    },
    removeOnFail: {
      count: 5000                   // Keep last 5000 failed jobs for analysis
    }
  }
});

// ═══════════════════════════════════════════════════════════════════════════
// ADDING A JOB TO THE QUEUE (Producer)
// ═══════════════════════════════════════════════════════════════════════════
export async function addOrderToQueue(orderData: OrderJob) {
  const job = await orderQueue.add(
    'process-order',      // Job name
    orderData,            // Job data (your order details)
    {
      // Optional: override default options for this job
      priority: 1,        // Lower number = higher priority
      jobId: orderData.orderId  // Use orderId as job ID (prevents duplicates)
    }
  );
  
  console.log(`Job ${job.id} added to queue`);
  return job;
}

// ═══════════════════════════════════════════════════════════════════════════
// JOB STATES
// ═══════════════════════════════════════════════════════════════════════════
/*
  waiting   → Job is in queue, waiting to be processed
  active    → Job is currently being processed by a worker
  completed → Job finished successfully
  failed    → Job failed (after all retries)
  delayed   → Job is waiting for retry (backoff delay)
*/
```

### Exponential Backoff Explained

```
┌──────────────────────────────────────────────────────────────────────────────┐
│                        EXPONENTIAL BACKOFF                                    │
├──────────────────────────────────────────────────────────────────────────────┤
│                                                                              │
│  WHY? If something fails, retrying immediately often fails again.            │
│  Waiting longer gives the system time to recover.                            │
│                                                                              │
│  Formula: delay = baseDelay × 2^attemptNumber                               │
│                                                                              │
│  ┌──────────────────────────────────────────────────────────────────────┐   │
│  │                                                                       │   │
│  │  Attempt 1: Fails                                                     │   │
│  │      ↓                                                                │   │
│  │  Wait: 1000ms × 2^0 = 1 second                                       │   │
│  │      ↓                                                                │   │
│  │  Attempt 2: Fails                                                     │   │
│  │      ↓                                                                │   │
│  │  Wait: 1000ms × 2^1 = 2 seconds                                      │   │
│  │      ↓                                                                │   │
│  │  Attempt 3: Fails                                                     │   │
│  │      ↓                                                                │   │
│  │  GIVE UP → Mark job as FAILED                                        │   │
│  │                                                                       │   │
│  └──────────────────────────────────────────────────────────────────────┘   │
│                                                                              │
│  Timeline:                                                                   │
│  ────────────────────────────────────────────────────────────────────────   │
│  │ Try 1 │  1s  │ Try 2 │   2s   │ Try 3 │ → Failed                       │
│  ────────────────────────────────────────────────────────────────────────   │
│  0s      0.1s   1.1s    1.2s     3.2s    3.3s                              │
│                                                                              │
└──────────────────────────────────────────────────────────────────────────────┘
```

---

## 7. Redis - In-Memory Database

### What is Redis?

Redis is an **in-memory data store** - it keeps data in RAM (not disk), making it extremely fast.

**Think of it like:**
- Regular database = Filing cabinet (organized, but slow to access)
- Redis = Sticky notes on your desk (instant access!)

### Why Redis in Our Project?

| Use Case | Why Redis? |
|----------|-----------|
| **BullMQ Queue Backend** | Jobs need fast read/write, Redis handles millions/sec |
| **Active Orders Cache** | Quick lookup of currently processing orders |
| **WebSocket Sessions** | Map orderId → WebSocket connection |
| **Rate Limiting** | Count requests per minute efficiently |

### Redis Data Types

```
┌──────────────────────────────────────────────────────────────────────────────┐
│                           REDIS DATA TYPES                                    │
├──────────────────────────────────────────────────────────────────────────────┤
│                                                                              │
│  STRING - Simple key-value                                                   │
│  ─────────────────────────────────────────                                  │
│  SET order:123 '{"status": "pending"}'                                      │
│  GET order:123  → '{"status": "pending"}'                                   │
│                                                                              │
│  HASH - Object with fields                                                   │
│  ─────────────────────────────────────────                                  │
│  HSET order:123 status "pending" amount "1.5"                               │
│  HGET order:123 status  → "pending"                                         │
│  HGETALL order:123  → { status: "pending", amount: "1.5" }                  │
│                                                                              │
│  LIST - Ordered collection (queue!)                                          │
│  ─────────────────────────────────────────                                  │
│  LPUSH queue:orders "order:123"  (add to left)                              │
│  RPOP queue:orders  (remove from right)                                     │
│                                                                              │
│  SET - Unique values                                                         │
│  ─────────────────────────────────────────                                  │
│  SADD active:orders "123" "456" "789"                                       │
│  SMEMBERS active:orders  → ["123", "456", "789"]                            │
│                                                                              │
│  TTL - Time To Live (auto-delete)                                           │
│  ─────────────────────────────────────────                                  │
│  SET session:abc "data" EX 3600  (expires in 1 hour)                        │
│                                                                              │
└──────────────────────────────────────────────────────────────────────────────┘
```

### Redis in Our Code

```typescript
// db/redis.ts

import Redis from 'ioredis';

export const redis = new Redis({
  host: process.env.REDIS_HOST || 'localhost',
  port: parseInt(process.env.REDIS_PORT || '6379')
});

// ═══════════════════════════════════════════════════════════════════════════
// ACTIVE ORDERS CACHE
// ═══════════════════════════════════════════════════════════════════════════

// Store active order (expires in 1 hour)
export async function cacheActiveOrder(orderId: string, orderData: object) {
  await redis.set(
    `active_order:${orderId}`,
    JSON.stringify(orderData),
    'EX',
    3600  // 1 hour TTL
  );
}

// Get active order
export async function getActiveOrder(orderId: string) {
  const data = await redis.get(`active_order:${orderId}`);
  return data ? JSON.parse(data) : null;
}

// Remove from cache (when completed)
export async function removeActiveOrder(orderId: string) {
  await redis.del(`active_order:${orderId}`);
}

// ═══════════════════════════════════════════════════════════════════════════
// WEBSOCKET SESSION MAPPING
// ═══════════════════════════════════════════════════════════════════════════

// Map orderId to WebSocket connection ID
export async function registerWebSocketSession(orderId: string, socketId: string) {
  await redis.set(`ws_session:${orderId}`, socketId, 'EX', 1800);  // 30 min TTL
}

// Get WebSocket ID for an order
export async function getWebSocketSession(orderId: string) {
  return await redis.get(`ws_session:${orderId}`);
}
```

---

## 8. Order Processor - The Worker

### What is the Order Processor?

The Order Processor is the **brain** of our system. It:
1. Picks up jobs from the queue
2. Executes the entire order flow
3. Updates status via WebSocket
4. Handles errors and retries

### How the Worker Processes Orders

```
┌──────────────────────────────────────────────────────────────────────────────┐
│                        ORDER PROCESSOR (WORKER)                               │
├──────────────────────────────────────────────────────────────────────────────┤
│                                                                              │
│  ┌────────────────────────────────────────────────────────────────────────┐ │
│  │                        WORKER LIFECYCLE                                 │ │
│  │                                                                         │ │
│  │   1. Worker starts and waits for jobs                                  │ │
│  │                     │                                                   │ │
│  │                     ▼                                                   │ │
│  │   2. Job arrives from queue                                            │ │
│  │                     │                                                   │ │
│  │                     ▼                                                   │ │
│  │   3. Worker picks up job (marks as "active")                           │ │
│  │                     │                                                   │ │
│  │                     ▼                                                   │ │
│  │   4. Execute order processing logic                                    │ │
│  │      ┌─────────────────────────────────────────────────────────────┐  │ │
│  │      │ a) Update status: "pending"                                  │  │ │
│  │      │ b) Fetch quotes from Raydium & Meteora                       │  │ │
│  │      │ c) Update status: "routing"                                  │  │ │
│  │      │ d) Compare prices, select best DEX                           │  │ │
│  │      │ e) Update status: "building"                                 │  │ │
│  │      │ f) Build and execute transaction                             │  │ │
│  │      │ g) Update status: "submitted"                                │  │ │
│  │      │ h) Wait for confirmation                                     │  │ │
│  │      │ i) Update status: "confirmed" (with txHash)                  │  │ │
│  │      └─────────────────────────────────────────────────────────────┘  │ │
│  │                     │                                                   │ │
│  │                     ▼                                                   │ │
│  │   5. Mark job as completed OR throw error (triggers retry)             │ │
│  │                                                                         │ │
│  └────────────────────────────────────────────────────────────────────────┘ │
│                                                                              │
└──────────────────────────────────────────────────────────────────────────────┘
```

### Worker Implementation

```typescript
// queue/orderProcessor.ts

import { Worker, Job } from 'bullmq';
import { dexRouter } from '../services/dexRouter';
import { orderService } from '../services/orderService';
import { broadcastToOrder } from '../websocket/orderUpdates';

// ═══════════════════════════════════════════════════════════════════════════
// CREATE THE WORKER
// ═══════════════════════════════════════════════════════════════════════════
export const orderWorker = new Worker(
  'orders',  // Queue name (must match queue definition)
  
  // This function runs for EACH job
  async (job: Job) => {
    const { orderId, tokenIn, tokenOut, amount, slippage } = job.data;
    
    console.log(`[Worker] Processing order ${orderId}`);
    
    try {
      // ─────────────────────────────────────────────────────────────────────
      // STEP 1: PENDING
      // ─────────────────────────────────────────────────────────────────────
      await updateAndBroadcast(orderId, 'pending', {
        message: 'Order received and queued'
      });
      
      // ─────────────────────────────────────────────────────────────────────
      // STEP 2: ROUTING - Get quotes from both DEXs
      // ─────────────────────────────────────────────────────────────────────
      const [raydiumQuote, meteoraQuote] = await Promise.all([
        dexRouter.getRaydiumQuote(tokenIn, tokenOut, amount),
        dexRouter.getMeteorQuote(tokenIn, tokenOut, amount)
      ]);
      
      await updateAndBroadcast(orderId, 'routing', {
        raydiumPrice: raydiumQuote.price,
        meteoraPrice: meteoraQuote.price
      });
      
      // ─────────────────────────────────────────────────────────────────────
      // STEP 3: BUILDING - Select best DEX
      // ─────────────────────────────────────────────────────────────────────
      const bestQuote = dexRouter.selectBestDex(raydiumQuote, meteoraQuote);
      
      // Log routing decision (required by spec)
      console.log(`[Router] Selected ${bestQuote.dex} for order ${orderId}`);
      console.log(`[Router] Raydium: ${raydiumQuote.price}, Meteora: ${meteoraQuote.price}`);
      
      await updateAndBroadcast(orderId, 'building', {
        selectedDex: bestQuote.dex,
        expectedPrice: bestQuote.price
      });
      
      // ─────────────────────────────────────────────────────────────────────
      // STEP 4: SUBMITTED - Execute the swap
      // ─────────────────────────────────────────────────────────────────────
      await updateAndBroadcast(orderId, 'submitted', {
        message: 'Transaction sent to network'
      });
      
      const result = await dexRouter.executeSwap(bestQuote.dex, {
        tokenIn,
        tokenOut,
        amount,
        slippage,
        expectedPrice: bestQuote.price
      });
      
      // ─────────────────────────────────────────────────────────────────────
      // STEP 5: CONFIRMED - Success!
      // ─────────────────────────────────────────────────────────────────────
      await updateAndBroadcast(orderId, 'confirmed', {
        txHash: result.txHash,
        executedPrice: result.executedPrice,
        dex: bestQuote.dex
      });
      
      // Save final result to database
      await orderService.updateOrder(orderId, {
        status: 'confirmed',
        selectedDex: bestQuote.dex,
        executedPrice: result.executedPrice,
        txHash: result.txHash,
        completedAt: new Date()
      });
      
      return { success: true, txHash: result.txHash };
      
    } catch (error) {
      // ─────────────────────────────────────────────────────────────────────
      // ERROR HANDLING
      // ─────────────────────────────────────────────────────────────────────
      console.error(`[Worker] Order ${orderId} failed:`, error.message);
      
      // If max retries reached, mark as failed
      if (job.attemptsMade >= 2) {  // 0, 1, 2 = 3 attempts
        await updateAndBroadcast(orderId, 'failed', {
          error: error.message,
          attempt: job.attemptsMade + 1
        });
        
        await orderService.updateOrder(orderId, {
          status: 'failed',
          errorMessage: error.message,
          retryCount: job.attemptsMade + 1
        });
      }
      
      // Re-throw to trigger BullMQ retry
      throw error;
    }
  },
  
  {
    connection: redisConnection,
    concurrency: 10,  // Process 10 orders simultaneously
    limiter: {
      max: 100,       // Max 100 orders
      duration: 60000 // Per minute
    }
  }
);

// ═══════════════════════════════════════════════════════════════════════════
// HELPER: Update database and broadcast to WebSocket
// ═══════════════════════════════════════════════════════════════════════════
async function updateAndBroadcast(orderId: string, status: string, data: object) {
  // Update database
  await orderService.updateOrder(orderId, { status });
  
  // Save execution log
  await orderService.saveExecutionLog(orderId, status, data);
  
  // Broadcast to WebSocket clients
  broadcastToOrder(orderId, {
    orderId,
    status,
    data,
    timestamp: new Date().toISOString()
  });
}

// ═══════════════════════════════════════════════════════════════════════════
// WORKER EVENT HANDLERS
// ═══════════════════════════════════════════════════════════════════════════
orderWorker.on('completed', (job) => {
  console.log(`[Worker] Job ${job.id} completed successfully`);
});

orderWorker.on('failed', (job, error) => {
  console.log(`[Worker] Job ${job?.id} failed: ${error.message}`);
});

orderWorker.on('error', (error) => {
  console.error('[Worker] Worker error:', error);
});
```

---

## 9. DEX (Decentralized Exchange)

### What is a DEX?

A **Decentralized Exchange (DEX)** is a cryptocurrency trading platform that:
- Runs on blockchain (no central company controls it)
- Users trade directly with each other
- Uses smart contracts to execute trades
- No account/KYC required

**Centralized Exchange (CEX) vs DEX:**

| Aspect | CEX (Binance, Coinbase) | DEX (Raydium, Meteora) |
|--------|-------------------------|------------------------|
| Control | Company holds your funds | You hold your funds |
| Account | Required, KYC | No account needed |
| Custody | Exchange has your keys | You have your keys |
| Speed | Very fast | Depends on blockchain |
| Fees | Trading fees | Gas fees + trading fees |

### How DEX Trading Works (AMM)

Most DEXs use **Automated Market Makers (AMM)** - a pool of tokens that automatically calculates prices based on supply/demand.

```
┌──────────────────────────────────────────────────────────────────────────────┐
│                    AMM (Automated Market Maker)                               │
├──────────────────────────────────────────────────────────────────────────────┤
│                                                                              │
│  LIQUIDITY POOL: SOL/USDC                                                    │
│  ┌──────────────────────────────────────────────────────────────────────┐   │
│  │                                                                       │   │
│  │    ┌───────────────────────┐     ┌───────────────────────┐          │   │
│  │    │       1000 SOL        │     │      24,000 USDC      │          │   │
│  │    │                       │     │                       │          │   │
│  │    └───────────────────────┘     └───────────────────────┘          │   │
│  │                                                                       │   │
│  │    Price = USDC / SOL = 24,000 / 1000 = $24 per SOL                  │   │
│  │                                                                       │   │
│  └──────────────────────────────────────────────────────────────────────┘   │
│                                                                              │
│  USER WANTS TO BUY SOL WITH 240 USDC:                                        │
│                                                                              │
│  ┌──────────────────────────────────────────────────────────────────────┐   │
│  │                                                                       │   │
│  │  Before:  1000 SOL, 24000 USDC  (constant k = 24,000,000)            │   │
│  │                                                                       │   │
│  │  User adds: +240 USDC                                                 │   │
│  │  New USDC: 24,000 + 240 = 24,240 USDC                                │   │
│  │                                                                       │   │
│  │  Calculate new SOL: k / new_USDC = 24,000,000 / 24,240 = 990.1 SOL   │   │
│  │                                                                       │   │
│  │  User receives: 1000 - 990.1 = 9.9 SOL                               │   │
│  │                                                                       │   │
│  │  Effective price: 240 / 9.9 = $24.24 per SOL (slight slippage!)      │   │
│  │                                                                       │   │
│  │  After:  990.1 SOL, 24240 USDC                                       │   │
│  │                                                                       │   │
│  └──────────────────────────────────────────────────────────────────────┘   │
│                                                                              │
└──────────────────────────────────────────────────────────────────────────────┘
```

### What is Slippage?

**Slippage** is the difference between expected price and actual price.

```
Expected: Buy 10 SOL at $24.00 = $240.00
Actual:   Buy 9.9 SOL at $24.24 = $240.00  (only got 9.9 SOL!)

Slippage = (10 - 9.9) / 10 = 1%
```

**Why slippage happens:**
- Large orders move the price (supply/demand)
- Price changed between quote and execution
- Other trades happened first

**Slippage protection:**
```javascript
// User sets max slippage tolerance (e.g., 1%)
const slippage = 0.01;  // 1%

// If price moves more than 1%, transaction fails
// This protects users from bad trades
```

---

## 10. Raydium - AMM DEX

### What is Raydium?

**Raydium** is one of the largest DEXs on Solana blockchain:
- Uses AMM (Automated Market Maker) model
- Has deep liquidity for major tokens
- Fast trades (~400ms on Solana)
- Low fees (~0.25%)

### How Raydium Works

```
┌──────────────────────────────────────────────────────────────────────────────┐
│                           RAYDIUM ARCHITECTURE                                │
├──────────────────────────────────────────────────────────────────────────────┤
│                                                                              │
│  ┌────────────────────────────────────────────────────────────────────────┐ │
│  │                        LIQUIDITY POOLS                                  │ │
│  │                                                                         │ │
│  │  ┌─────────────────┐  ┌─────────────────┐  ┌─────────────────┐        │ │
│  │  │   SOL / USDC    │  │   RAY / USDC    │  │   SOL / USDT    │  ...   │ │
│  │  │   Pool          │  │   Pool          │  │   Pool          │        │ │
│  │  └─────────────────┘  └─────────────────┘  └─────────────────┘        │ │
│  │                                                                         │ │
│  └────────────────────────────────────────────────────────────────────────┘ │
│                                    │                                         │
│                                    ▼                                         │
│  ┌────────────────────────────────────────────────────────────────────────┐ │
│  │                        RAYDIUM SDK                                      │ │
│  │                                                                         │ │
│  │  // 1. Get quote (how much will I receive?)                            │ │
│  │  const quote = await raydium.cpmm.computeSwapAmount({                  │ │
│  │    pool,                                                                │ │
│  │    inputAmount,                                                         │ │
│  │    inputMint: SOL,                                                      │ │
│  │    outputMint: USDC                                                     │ │
│  │  });                                                                    │ │
│  │                                                                         │ │
│  │  // 2. Execute swap                                                     │ │
│  │  const { txId } = await raydium.cpmm.swap({                            │ │
│  │    pool,                                                                │ │
│  │    inputAmount,                                                         │ │
│  │    slippage: 0.01  // 1% max slippage                                  │ │
│  │  });                                                                    │ │
│  │                                                                         │ │
│  └────────────────────────────────────────────────────────────────────────┘ │
│                                                                              │
└──────────────────────────────────────────────────────────────────────────────┘
```

### Raydium in Our Project (Mock)

```typescript
// services/raydiumService.ts

class RaydiumService {
  private basePrice = 23.50;  // SOL/USDC base price
  
  async getQuote(tokenIn: string, tokenOut: string, amount: number) {
    // In real implementation, this would call Raydium SDK
    // For mock, we simulate network delay and price variance
    
    await this.sleep(150 + Math.random() * 100);  // 150-250ms delay
    
    // Price with ±2% variance (simulates market movement)
    const price = this.basePrice * (0.98 + Math.random() * 0.04);
    
    return {
      dex: 'raydium',
      inputToken: tokenIn,
      outputToken: tokenOut,
      inputAmount: amount,
      outputAmount: amount * price,
      price: price,
      fee: 0.0025,  // 0.25% trading fee
      priceImpact: 0.001  // 0.1% price impact
    };
  }
  
  async executeSwap(params: SwapParams) {
    // Simulate execution time (2-3 seconds)
    await this.sleep(2000 + Math.random() * 1000);
    
    // 95% success rate (5% failure to test error handling)
    if (Math.random() < 0.05) {
      throw new Error('Raydium: Transaction failed - network congestion');
    }
    
    return {
      success: true,
      txHash: this.generateTxHash(),
      executedPrice: params.expectedPrice * (0.999 + Math.random() * 0.002)
    };
  }
}
```

---

## 11. Meteora - Dynamic AMM

### What is Meteora?

**Meteora** is another major DEX on Solana with some unique features:
- **Dynamic AMM**: Adjusts fees based on market volatility
- **DLMM (Dynamic Liquidity Market Maker)**: More capital efficient
- Often has better prices for certain token pairs

### Meteora vs Raydium

| Feature | Raydium | Meteora |
|---------|---------|---------|
| AMM Type | Constant Product | Dynamic |
| Fees | Fixed 0.25% | Dynamic 0.1-1% |
| Best For | Major pairs | Volatile tokens |
| Liquidity | Higher overall | More concentrated |

### Why Compare Both?

Different DEXs have different prices at any moment:

```
User wants to swap 10 SOL → USDC

Raydium:  10 SOL = 234.50 USDC (price: $23.45)
Meteora:  10 SOL = 235.20 USDC (price: $23.52)
                        ↑
                  Meteora is better!
```

Our **DEX Router** automatically picks the better one!

### Meteora in Our Project (Mock)

```typescript
// services/meteoraService.ts

class MeteoraService {
  private basePrice = 23.50;
  
  async getQuote(tokenIn: string, tokenOut: string, amount: number) {
    await this.sleep(150 + Math.random() * 100);
    
    // Meteora has slightly different price variance
    const price = this.basePrice * (0.975 + Math.random() * 0.05);
    
    return {
      dex: 'meteora',
      inputToken: tokenIn,
      outputToken: tokenOut,
      inputAmount: amount,
      outputAmount: amount * price,
      price: price,
      fee: 0.002,  // 0.2% fee (often lower than Raydium)
      priceImpact: 0.0008
    };
  }
  
  async executeSwap(params: SwapParams) {
    await this.sleep(2000 + Math.random() * 1000);
    
    if (Math.random() < 0.05) {
      throw new Error('Meteora: Slippage exceeded');
    }
    
    return {
      success: true,
      txHash: this.generateTxHash(),
      executedPrice: params.expectedPrice * (0.999 + Math.random() * 0.002)
    };
  }
}
```

---

## 12. DEX Router - Price Comparison

### What is DEX Routing?

**DEX Routing** is the process of finding the best price across multiple DEXs:
1. Ask each DEX for a price quote
2. Compare all quotes
3. Execute on the DEX with best price
4. User gets maximum value!

### DEX Router Flow

```
┌──────────────────────────────────────────────────────────────────────────────┐
│                           DEX ROUTER FLOW                                     │
├──────────────────────────────────────────────────────────────────────────────┤
│                                                                              │
│  User Request: Swap 10 SOL → USDC                                           │
│                    │                                                         │
│                    ▼                                                         │
│  ┌─────────────────────────────────────────────────────────────────────┐    │
│  │                      DEX ROUTER                                      │    │
│  └─────────────────────────────────────────────────────────────────────┘    │
│           │                                        │                         │
│           │ getQuote()                             │ getQuote()              │
│           ▼                                        ▼                         │
│  ┌─────────────────┐                    ┌─────────────────┐                 │
│  │    RAYDIUM      │                    │    METEORA      │                 │
│  │                 │                    │                 │                 │
│  │ 10 SOL = 234.50 │                    │ 10 SOL = 235.20 │                 │
│  │ USDC            │                    │ USDC            │                 │
│  │ Fee: 0.25%      │                    │ Fee: 0.20%      │                 │
│  └────────┬────────┘                    └────────┬────────┘                 │
│           │                                      │                          │
│           └──────────────┬───────────────────────┘                          │
│                          ▼                                                   │
│  ┌─────────────────────────────────────────────────────────────────────┐    │
│  │                    COMPARE QUOTES                                    │    │
│  │                                                                      │    │
│  │  Raydium:  234.50 USDC - 0.25% fee = 233.91 USDC effective          │    │
│  │  Meteora:  235.20 USDC - 0.20% fee = 234.73 USDC effective          │    │
│  │                                                                      │    │
│  │  WINNER: METEORA (+0.82 USDC more!)                                 │    │
│  └────────────────────────────────┬────────────────────────────────────┘    │
│                                   │                                          │
│                                   ▼                                          │
│  ┌─────────────────────────────────────────────────────────────────────┐    │
│  │                    EXECUTE ON METEORA                                │    │
│  │                                                                      │    │
│  │  → Build transaction                                                 │    │
│  │  → Sign with user's wallet                                          │    │
│  │  → Submit to Solana network                                         │    │
│  │  → Wait for confirmation                                            │    │
│  │  → Return txHash                                                    │    │
│  └─────────────────────────────────────────────────────────────────────┘    │
│                                                                              │
└──────────────────────────────────────────────────────────────────────────────┘
```

### DEX Router Implementation

```typescript
// services/dexRouter.ts

import { RaydiumService } from './raydiumService';
import { MeteoraService } from './meteoraService';

interface DexQuote {
  dex: 'raydium' | 'meteora';
  price: number;
  fee: number;
  effectivePrice: number;  // price after fees
}

class DexRouter {
  private raydium = new RaydiumService();
  private meteora = new MeteoraService();
  
  // ═══════════════════════════════════════════════════════════════════════
  // GET QUOTES FROM BOTH DEXs (in parallel for speed!)
  // ═══════════════════════════════════════════════════════════════════════
  async getQuotes(tokenIn: string, tokenOut: string, amount: number) {
    console.log(`[Router] Fetching quotes for ${amount} ${tokenIn} → ${tokenOut}`);
    
    // Fetch both quotes simultaneously (faster!)
    const [raydiumQuote, meteoraQuote] = await Promise.all([
      this.raydium.getQuote(tokenIn, tokenOut, amount),
      this.meteora.getQuote(tokenIn, tokenOut, amount)
    ]);
    
    console.log(`[Router] Raydium: ${raydiumQuote.price}, Meteora: ${meteoraQuote.price}`);
    
    return { raydiumQuote, meteoraQuote };
  }
  
  // ═══════════════════════════════════════════════════════════════════════
  // SELECT THE BEST DEX (highest effective price = best for user)
  // ═══════════════════════════════════════════════════════════════════════
  selectBestDex(raydiumQuote: DexQuote, meteoraQuote: DexQuote): DexQuote {
    // Calculate effective price (what user actually gets after fees)
    const raydiumEffective = raydiumQuote.price * (1 - raydiumQuote.fee);
    const meteoraEffective = meteoraQuote.price * (1 - meteoraQuote.fee);
    
    // Log the decision (required by project spec!)
    console.log('═══════════════════════════════════════════════════');
    console.log('              DEX ROUTING DECISION                  ');
    console.log('═══════════════════════════════════════════════════');
    console.log(`Raydium:  Price ${raydiumQuote.price.toFixed(4)}, Fee ${(raydiumQuote.fee * 100).toFixed(2)}%, Effective ${raydiumEffective.toFixed(4)}`);
    console.log(`Meteora:  Price ${meteoraQuote.price.toFixed(4)}, Fee ${(meteoraQuote.fee * 100).toFixed(2)}%, Effective ${meteoraEffective.toFixed(4)}`);
    console.log('───────────────────────────────────────────────────');
    
    // Pick the better one
    if (raydiumEffective >= meteoraEffective) {
      console.log(`SELECTED: RAYDIUM (+${((raydiumEffective - meteoraEffective) * 100).toFixed(4)}% better)`);
      return { ...raydiumQuote, effectivePrice: raydiumEffective };
    } else {
      console.log(`SELECTED: METEORA (+${((meteoraEffective - raydiumEffective) * 100).toFixed(4)}% better)`);
      return { ...meteoraQuote, effectivePrice: meteoraEffective };
    }
  }
  
  // ═══════════════════════════════════════════════════════════════════════
  // EXECUTE THE SWAP ON SELECTED DEX
  // ═══════════════════════════════════════════════════════════════════════
  async executeSwap(dex: 'raydium' | 'meteora', params: SwapParams) {
    console.log(`[Router] Executing swap on ${dex.toUpperCase()}`);
    
    if (dex === 'raydium') {
      return await this.raydium.executeSwap(params);
    } else {
      return await this.meteora.executeSwap(params);
    }
  }
}

export const dexRouter = new DexRouter();
```

---

## 13. PostgreSQL - Relational Database

### What is PostgreSQL?

**PostgreSQL** is a powerful relational database:
- Stores data permanently (survives restarts)
- Uses tables with rows and columns
- Supports complex queries (SQL)
- ACID compliant (reliable transactions)

### Why PostgreSQL in Our Project?

| Data | Why PostgreSQL? |
|------|----------------|
| Order History | Permanent storage, queryable |
| Execution Logs | Audit trail for analysis |
| Routing Decisions | Historical data for optimization |

### Database Schema Visualization

```
┌──────────────────────────────────────────────────────────────────────────────┐
│                        DATABASE SCHEMA                                        │
├──────────────────────────────────────────────────────────────────────────────┤
│                                                                              │
│  ┌────────────────────────────────────────────────────────────────────────┐ │
│  │                          ORDERS TABLE                                   │ │
│  ├────────────────────────────────────────────────────────────────────────┤ │
│  │ id          │ orderId      │ tokenIn │ tokenOut │ amount  │ status    │ │
│  │─────────────│──────────────│─────────│──────────│─────────│───────────│ │
│  │ uuid        │ ord_abc123   │ SOL     │ USDC     │ 10.5    │ confirmed │ │
│  │ uuid        │ ord_def456   │ SOL     │ USDT     │ 5.0     │ pending   │ │
│  │ uuid        │ ord_ghi789   │ USDC    │ SOL      │ 100.0   │ failed    │ │
│  └────────────────────────────────────────────────────────────────────────┘ │
│                              │                                               │
│                              │ 1:N relationship                              │
│                              ▼                                               │
│  ┌────────────────────────────────────────────────────────────────────────┐ │
│  │                      EXECUTION_LOGS TABLE                               │ │
│  ├────────────────────────────────────────────────────────────────────────┤ │
│  │ id     │ orderId      │ status    │ message                │ timestamp │ │
│  │────────│──────────────│───────────│────────────────────────│───────────│ │
│  │ uuid   │ ord_abc123   │ pending   │ Order received         │ 10:00:00  │ │
│  │ uuid   │ ord_abc123   │ routing   │ Comparing prices       │ 10:00:01  │ │
│  │ uuid   │ ord_abc123   │ building  │ Selected Raydium       │ 10:00:02  │ │
│  │ uuid   │ ord_abc123   │ confirmed │ tx: 5xK3d...           │ 10:00:05  │ │
│  └────────────────────────────────────────────────────────────────────────┘ │
│                                                                              │
│  ┌────────────────────────────────────────────────────────────────────────┐ │
│  │                    ROUTING_DECISIONS TABLE                              │ │
│  ├────────────────────────────────────────────────────────────────────────┤ │
│  │ orderId    │ raydiumPrice │ meteoraPrice │ selectedDex │ reason        │ │
│  │────────────│──────────────│──────────────│─────────────│───────────────│ │
│  │ ord_abc123 │ 23.45        │ 23.52        │ meteora     │ Better price  │ │
│  └────────────────────────────────────────────────────────────────────────┘ │
│                                                                              │
└──────────────────────────────────────────────────────────────────────────────┘
```

---

## 14. Prisma ORM

### What is an ORM?

**ORM (Object-Relational Mapping)** translates between:
- Your code (objects) ↔ Database (tables)

Without ORM (raw SQL):
```javascript
const result = await db.query(
  'SELECT * FROM orders WHERE status = $1 AND amount > $2',
  ['pending', 10]
);
```

With Prisma ORM:
```javascript
const orders = await prisma.order.findMany({
  where: {
    status: 'pending',
    amount: { gt: 10 }
  }
});
```

### Why Prisma?

| Feature | Benefit |
|---------|---------|
| Type Safety | TypeScript knows your data shape |
| Auto-completion | IDE suggests fields |
| Migrations | Easy schema changes |
| Query Builder | No raw SQL needed |

### Prisma in Our Project

```typescript
// prisma/schema.prisma

generator client {
  provider = "prisma-client-js"
}

datasource db {
  provider = "postgresql"
  url      = env("DATABASE_URL")
}

// Define your data model
model Order {
  id            String      @id @default(uuid())
  orderId       String      @unique
  tokenIn       String
  tokenOut      String
  amount        Decimal
  slippage      Decimal
  status        OrderStatus @default(pending)
  selectedDex   DexType?
  executedPrice Decimal?
  txHash        String?
  errorMessage  String?
  retryCount    Int         @default(0)
  createdAt     DateTime    @default(now())
  updatedAt     DateTime    @updatedAt
  completedAt   DateTime?
  
  // Relations
  executionLogs ExecutionLog[]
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
```

### Using Prisma Client

```typescript
// services/orderService.ts

import { PrismaClient } from '@prisma/client';

const prisma = new PrismaClient();

export const orderService = {
  // Create new order
  async createOrder(data: CreateOrderInput) {
    return await prisma.order.create({
      data: {
        orderId: data.orderId,
        tokenIn: data.tokenIn,
        tokenOut: data.tokenOut,
        amount: data.amount,
        slippage: data.slippage,
        status: 'pending'
      }
    });
  },
  
  // Get order by ID
  async getOrderById(orderId: string) {
    return await prisma.order.findUnique({
      where: { orderId },
      include: {
        executionLogs: true  // Include related logs
      }
    });
  },
  
  // Update order status
  async updateOrder(orderId: string, data: UpdateOrderInput) {
    return await prisma.order.update({
      where: { orderId },
      data: {
        ...data,
        updatedAt: new Date()
      }
    });
  },
  
  // List orders with pagination
  async getOrders({ limit, offset, status }: ListOrdersInput) {
    return await prisma.order.findMany({
      where: status ? { status } : undefined,
      take: limit,
      skip: offset,
      orderBy: { createdAt: 'desc' }
    });
  },
  
  // Save execution log
  async saveExecutionLog(orderId: string, status: string, metadata: object) {
    return await prisma.executionLog.create({
      data: {
        orderId,
        status,
        metadata
      }
    });
  }
};
```

---

## 15. How Everything Works Together

### Complete System Flow

```
┌──────────────────────────────────────────────────────────────────────────────┐
│                        COMPLETE ORDER FLOW                                    │
├──────────────────────────────────────────────────────────────────────────────┤
│                                                                              │
│  ①  USER SUBMITS ORDER                                                       │
│  ════════════════════════════════════════════════════════════════════════   │
│                                                                              │
│      Client App                                                              │
│          │                                                                   │
│          │ POST /api/orders/execute                                         │
│          │ { tokenIn: "SOL", tokenOut: "USDC", amount: 10 }                 │
│          │                                                                   │
│          ▼                                                                   │
│  ┌─────────────────────────────────────────────────────────────────────┐    │
│  │                      FASTIFY SERVER                                  │    │
│  │  1. Validate request (schema check)                                  │    │
│  │  2. Generate orderId: "ord_abc123"                                   │    │
│  │  3. Save to PostgreSQL (status: pending)                            │    │
│  │  4. Add job to BullMQ queue                                         │    │
│  │  5. Return { orderId, wsUrl }                                       │    │
│  └─────────────────────────────────────────────────────────────────────┘    │
│          │                                                                   │
│          │ Response: { orderId: "ord_abc123", wsUrl: "ws://..." }           │
│          ▼                                                                   │
│      Client App                                                              │
│          │                                                                   │
│          │ Connect WebSocket                                                │
│          │                                                                   │
│                                                                              │
│  ②  ORDER PROCESSING                                                         │
│  ════════════════════════════════════════════════════════════════════════   │
│                                                                              │
│  ┌─────────────────────────────────────────────────────────────────────┐    │
│  │                      BULLMQ QUEUE                                    │    │
│  │                                                                      │    │
│  │   [ord_abc123] [ord_def456] [ord_ghi789] ...                        │    │
│  │                                                                      │    │
│  └────────────────────────────────┬────────────────────────────────────┘    │
│                                   │                                          │
│                                   │ Worker picks up job                      │
│                                   ▼                                          │
│  ┌─────────────────────────────────────────────────────────────────────┐    │
│  │                      ORDER PROCESSOR                                 │    │
│  │                                                                      │    │
│  │  STEP 1: Emit "pending" via WebSocket                               │    │
│  │          │                                                           │    │
│  │          ▼                                                           │    │
│  │  STEP 2: DEX ROUTER                                                  │    │
│  │          │                                                           │    │
│  │          ├──▶ getRaydiumQuote() ──▶ { price: 23.45, fee: 0.25% }    │    │
│  │          │                                                           │    │
│  │          ├──▶ getMeteorQuote() ──▶ { price: 23.52, fee: 0.20% }     │    │
│  │          │                                                           │    │
│  │          ▼                                                           │    │
│  │  STEP 3: Emit "routing" + prices via WebSocket                       │    │
│  │          │                                                           │    │
│  │          ▼                                                           │    │
│  │  STEP 4: Compare quotes, select METEORA (better price)               │    │
│  │          │                                                           │    │
│  │          ▼                                                           │    │
│  │  STEP 5: Emit "building" via WebSocket                               │    │
│  │          │                                                           │    │
│  │          ▼                                                           │    │
│  │  STEP 6: executeSwap(meteora, params)                                │    │
│  │          │                                                           │    │
│  │          ▼                                                           │    │
│  │  STEP 7: Emit "submitted" via WebSocket                              │    │
│  │          │                                                           │    │
│  │          │ ... wait 2-3 seconds ...                                  │    │
│  │          ▼                                                           │    │
│  │  STEP 8: Emit "confirmed" + txHash via WebSocket                     │    │
│  │          │                                                           │    │
│  │          ▼                                                           │    │
│  │  STEP 9: Update PostgreSQL (status: confirmed, txHash, etc.)         │    │
│  │                                                                      │    │
│  └─────────────────────────────────────────────────────────────────────┘    │
│                                                                              │
│                                                                              │
│  ③  DATA STORAGE                                                             │
│  ════════════════════════════════════════════════════════════════════════   │
│                                                                              │
│  ┌────────────────────────┐        ┌────────────────────────────────────┐   │
│  │      POSTGRESQL        │        │            REDIS                    │   │
│  │                        │        │                                     │   │
│  │ • Order record         │        │ • BullMQ job queue                 │   │
│  │ • Execution logs       │        │ • Active orders cache              │   │
│  │ • Routing decisions    │        │ • WebSocket sessions               │   │
│  │ • Historical data      │        │ • Rate limiting counters           │   │
│  │                        │        │                                     │   │
│  │ (Permanent storage)    │        │ (Fast, temporary storage)          │   │
│  └────────────────────────┘        └────────────────────────────────────┘   │
│                                                                              │
│                                                                              │
│  ④  CLIENT RECEIVES UPDATES                                                  │
│  ════════════════════════════════════════════════════════════════════════   │
│                                                                              │
│      Client WebSocket receives:                                              │
│                                                                              │
│      { status: "pending", timestamp: "..." }                                │
│      { status: "routing", data: { raydiumPrice: 23.45, ... } }             │
│      { status: "building", data: { selectedDex: "meteora" } }              │
│      { status: "submitted" }                                                 │
│      { status: "confirmed", data: { txHash: "5xK3d...", price: 23.51 } }   │
│                                                                              │
│      Total time: ~3-4 seconds                                               │
│                                                                              │
└──────────────────────────────────────────────────────────────────────────────┘
```

### Concurrency: Multiple Orders at Once

```
┌──────────────────────────────────────────────────────────────────────────────┐
│                    CONCURRENT ORDER PROCESSING                                │
├──────────────────────────────────────────────────────────────────────────────┤
│                                                                              │
│  Time    Queue                          Workers (10 concurrent)              │
│  ────    ─────                          ───────────────────────              │
│                                                                              │
│  0s      [1][2][3][4][5][6][7][8]...   W1: Order 1 (processing)             │
│                                         W2: Order 2 (processing)             │
│                                         W3: Order 3 (processing)             │
│                                         ...                                   │
│                                         W10: Order 10 (processing)           │
│                                                                              │
│  1s      [11][12][13]...               W1: Order 1 (routing)                 │
│                                         W2: Order 2 (routing)                 │
│                                         ...                                   │
│                                                                              │
│  3s      [11][12][13]...               W1: Order 1 ✅ DONE!                  │
│                                         W1: Order 11 (starting)              │
│                                         W2: Order 2 (submitted)              │
│                                         ...                                   │
│                                                                              │
│  Result: 10 orders processed in ~3 seconds (not 30 seconds!)                │
│                                                                              │
└──────────────────────────────────────────────────────────────────────────────┘
```

---

## 📝 Summary Cheat Sheet

| Concept | What It Does | Why We Need It |
|---------|--------------|----------------|
| **WebSocket** | Real-time bidirectional communication | Push order status updates to client |
| **HTTP Upgrade** | Converts HTTP to WebSocket | Establish persistent connection |
| **Fastify** | Web server framework | Handle HTTP requests and WebSocket |
| **REST API** | HTTP endpoints | Submit orders, get order status |
| **BullMQ** | Job queue system | Manage concurrent order processing |
| **Redis** | In-memory database | Fast queue storage, caching |
| **Worker** | Processes queue jobs | Execute orders one at a time |
| **DEX** | Decentralized exchange | Trade tokens on blockchain |
| **Raydium** | AMM DEX on Solana | One source for token prices |
| **Meteora** | Dynamic AMM on Solana | Another source for prices |
| **DEX Router** | Compare DEX prices | Get best price for user |
| **PostgreSQL** | Relational database | Store order history permanently |
| **Prisma** | Database ORM | Easy database operations |

---

## 🚀 What's Next?

Now that you understand all the concepts, you're ready to implement the project! Start with:

1. **Setup** - Initialize project with TypeScript, install dependencies
2. **Fastify Server** - Create basic HTTP endpoints
3. **WebSocket** - Add real-time status updates
4. **Mock DEX Router** - Implement price comparison
5. **BullMQ Queue** - Add order queuing
6. **Database** - Connect PostgreSQL with Prisma
7. **Testing** - Write unit and integration tests
8. **Deploy** - Push to Railway/Render

Good luck! 🎉

