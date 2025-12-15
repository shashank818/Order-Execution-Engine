# Order Execution Engine

A high-performance order execution engine for processing market orders with DEX routing across Raydium and Meteora, featuring real-time WebSocket status updates.

## 🎯 Design Decision: Market Order Implementation

**Why Market Order?**
I chose to implement **Market Orders** because they represent the most fundamental and commonly used order type in trading. Market orders execute immediately at the current best available price, making them ideal for demonstrating:
- Real-time DEX price comparison
- Instant execution flow
- Clear status progression through the order lifecycle

**Extending to Other Order Types:**
- **Limit Orders**: Add a price monitoring service that watches token prices via WebSocket/polling. When target price is reached, trigger the existing market order execution flow.
- **Sniper Orders**: Implement a token launch listener (monitoring Raydium/Meteora pool creation events). Upon detecting new pool creation, immediately execute the market order flow.

## 🏗️ Architecture Overview

```
┌─────────────────────────────────────────────────────────────────────┐
│                         CLIENT                                       │
│   POST /api/orders/execute → orderId → WebSocket upgrade → updates  │
└─────────────────────────────────────────────────────────────────────┘
                                │
                                ▼
┌─────────────────────────────────────────────────────────────────────┐
│                      FASTIFY SERVER                                  │
│  ┌──────────────┐    ┌──────────────┐    ┌──────────────────────┐  │
│  │ REST API     │    │ WebSocket    │    │ Order Validator      │  │
│  │ Handler      │───▶│ Manager      │───▶│                      │  │
│  └──────────────┘    └──────────────┘    └──────────────────────┘  │
└─────────────────────────────────────────────────────────────────────┘
                                │
                                ▼
┌─────────────────────────────────────────────────────────────────────┐
│                      BULLMQ ORDER QUEUE                             │
│         (Redis-backed, 10 concurrent, 100 orders/min)               │
└─────────────────────────────────────────────────────────────────────┘
                                │
                                ▼
┌─────────────────────────────────────────────────────────────────────┐
│                      ORDER PROCESSOR                                 │
│  ┌──────────────────────────────────────────────────────────────┐  │
│  │                    DEX ROUTER                                 │  │
│  │  ┌─────────────┐              ┌─────────────┐                │  │
│  │  │  Raydium    │   compare    │  Meteora    │                │  │
│  │  │  Quote      │◄────────────▶│  Quote      │                │  │
│  │  └─────────────┘              └─────────────┘                │  │
│  │           │                          │                        │  │
│  │           └──────────┬───────────────┘                        │  │
│  │                      ▼                                        │  │
│  │              Best Price Selection                             │  │
│  │                      │                                        │  │
│  │                      ▼                                        │  │
│  │              Execute on Selected DEX                          │  │
│  └──────────────────────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────────────┘
                                │
                                ▼
┌─────────────────────────────────────────────────────────────────────┐
│                      DATA PERSISTENCE                                │
│  ┌──────────────────┐         ┌──────────────────────────────────┐ │
│  │   PostgreSQL     │         │           Redis                   │ │
│  │   (Order History)│         │   (Active Orders + Queue State)   │ │
│  └──────────────────┘         └──────────────────────────────────┘ │
└─────────────────────────────────────────────────────────────────────┘
```

## 📋 Order Status Flow

```
pending → routing → building → submitted → confirmed
                                    ↓
                                 failed (with error + retry logic)
```

| Status | Description |
|--------|-------------|
| `pending` | Order received and queued for processing |
| `routing` | Comparing prices between Raydium and Meteora |
| `building` | Creating the swap transaction |
| `submitted` | Transaction sent to the network |
| `confirmed` | Transaction successful (includes txHash) |
| `failed` | Execution failed (includes error reason) |

## 🛠️ Tech Stack

- **Runtime**: Node.js + TypeScript
- **Framework**: Fastify (with built-in WebSocket support)
- **Queue**: BullMQ + Redis
- **Database**: PostgreSQL (order history) + Redis (active orders cache)
- **Testing**: Jest + Supertest

## 🚀 Getting Started

### Prerequisites

- Node.js >= 18.x
- Redis >= 7.x
- PostgreSQL >= 14.x

### Installation

```bash
# Clone the repository
git clone https://github.com/yourusername/Order-Execution-Engine.git
cd Order-Execution-Engine

# Install dependencies
npm install

# Copy environment variables
cp .env.example .env

# Configure your environment variables
# Edit .env with your database credentials

# Run database migrations
npm run db:migrate

# Start Redis (if not running)
redis-server

# Start the development server
npm run dev
```

### Environment Variables

```env
# Server
PORT=3000
NODE_ENV=development

# PostgreSQL
DATABASE_URL=postgresql://user:password@localhost:5432/order_execution

# Redis
REDIS_HOST=localhost
REDIS_PORT=6379

# Queue Configuration
MAX_CONCURRENT_ORDERS=10
ORDERS_PER_MINUTE=100
MAX_RETRY_ATTEMPTS=3
```

## 📡 API Reference

### Execute Order

```http
POST /api/orders/execute
Content-Type: application/json

{
  "tokenIn": "SOL",
  "tokenOut": "USDC",
  "amount": 1.5,
  "slippage": 0.01
}
```

**Response:**
```json
{
  "success": true,
  "orderId": "ord_abc123xyz",
  "message": "Order queued for execution",
  "wsUrl": "ws://localhost:3000/ws/orders/ord_abc123xyz"
}
```

### WebSocket Status Updates

Connect to: `ws://localhost:3000/ws/orders/{orderId}`

**Status Messages:**
```json
// Pending
{"orderId": "ord_abc123xyz", "status": "pending", "timestamp": "2025-12-15T10:00:00Z"}

// Routing
{"orderId": "ord_abc123xyz", "status": "routing", "data": {"raydiumPrice": 23.45, "meteoraPrice": 23.52}, "timestamp": "..."}

// Building
{"orderId": "ord_abc123xyz", "status": "building", "data": {"selectedDex": "raydium", "expectedPrice": 23.45}, "timestamp": "..."}

// Submitted
{"orderId": "ord_abc123xyz", "status": "submitted", "timestamp": "..."}

// Confirmed
{"orderId": "ord_abc123xyz", "status": "confirmed", "data": {"txHash": "5xK3...", "executedPrice": 23.44, "dex": "raydium"}, "timestamp": "..."}

// Failed
{"orderId": "ord_abc123xyz", "status": "failed", "error": "Slippage exceeded", "attempt": 2, "timestamp": "..."}
```

### Get Order Status

```http
GET /api/orders/{orderId}
```

### Get Order History

```http
GET /api/orders?limit=50&offset=0
```

## 🧪 Testing

```bash
# Run all tests
npm test

# Run with coverage
npm run test:coverage

# Run specific test suites
npm run test:unit
npm run test:integration
```

## 📁 Project Structure

```
src/
├── api/
│   ├── routes/
│   │   └── orders.ts          # REST API endpoints
│   └── websocket/
│       └── orderUpdates.ts    # WebSocket handler
├── services/
│   ├── orderService.ts        # Order business logic
│   ├── dexRouter.ts           # DEX routing & price comparison
│   ├── raydiumService.ts      # Raydium integration
│   └── meteoraService.ts      # Meteora integration
├── queue/
│   ├── orderQueue.ts          # BullMQ queue setup
│   └── orderProcessor.ts      # Queue worker/processor
├── db/
│   ├── prisma/
│   │   └── schema.prisma      # Database schema
│   └── redis.ts               # Redis client
├── utils/
│   ├── logger.ts              # Logging utility
│   └── helpers.ts             # Common helpers
├── types/
│   └── index.ts               # TypeScript types
└── app.ts                     # Fastify app setup
```

## 🔄 Retry Logic

The system implements exponential backoff for failed orders:

- **Attempt 1**: Immediate retry
- **Attempt 2**: Retry after 2 seconds
- **Attempt 3**: Retry after 4 seconds
- **After 3 failures**: Mark as `failed`, persist error for analysis

## 🌐 Deployment

The application is deployed at: **[Public URL Here]**

### Deploy to Railway/Render

```bash
# Build for production
npm run build

# Start production server
npm start
```

## 📹 Demo Video

[YouTube Video Link] - 1-2 minute demonstration showing:
- Order submission flow
- WebSocket status updates (pending → routing → confirmed)
- DEX routing decisions
- Queue processing multiple orders simultaneously

## 📦 Postman Collection

Import the collection from: `postman/Order-Execution-Engine.postman_collection.json`

## 📄 License

MIT License
