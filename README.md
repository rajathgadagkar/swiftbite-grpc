# SwiftBite gRPC — Distributed Food Ordering & Real-Time Tracking Platform

[![SwiftBite gRPC CI](https://github.com/rajathgadagkar/swiftbite-grpc/actions/workflows/ci.yml/badge.svg)](https://github.com/rajathgadagkar/swiftbite-grpc/actions/workflows/ci.yml)
![gRPC](https://img.shields.io/badge/RPC-gRPC%20%2B%20Protobuf-blue.svg)
![Python](https://img.shields.io/badge/Python-3.11%2B-green.svg)
![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)

**SwiftBite gRPC** is a distributed multi-client food ordering and live order-tracking system built with **gRPC** and **Protocol Buffers**. A central gRPC server coordinates multiple concurrent **Customer Clients** and **Restaurant Kitchen Clients**, enforcing a strict order finite-state machine, streaming real-time status transitions over HTTP/2 server-streaming, and returning structured gRPC error status codes for every invalid operation.

---

## Order State Machine & Architecture

```mermaid
stateDiagram-v2
    [*] --> PLACED : PlaceOrder()
    PLACED --> ACCEPTED : Restaurant Accept
    PLACED --> CANCELLED : Customer CancelOrder()
    ACCEPTED --> PREPARING : Restaurant Prepare
    PREPARING --> READY : Restaurant Ready
    READY --> [*]
    CANCELLED --> [*]
```

```mermaid
sequenceDiagram
    participant Cust as Customer Client
    participant Srv as SwiftBite gRPC Server<br/>(Per-Order RLock + FSM)
    participant Rest as Restaurant Client

    Cust->>Srv: ListRestaurants()
    Srv-->>Cust: Restaurant menus & prices
    Cust->>Srv: PlaceOrder("Pizza House", [Margherita x1, Garlic Bread x2])
    Srv-->>Cust: OrderResponse(O101, total=550, PLACED)
    Cust->>Srv: SubscribeToOrderUpdates(O101)
    Rest->>Srv: UpdateOrderStatus(O101, ACCEPTED)
    Srv-->>Cust: stream OrderUpdate(O101: ACCEPTED)
    Rest->>Srv: UpdateOrderStatus(O101, PREPARING)
    Srv-->>Cust: stream OrderUpdate(O101: PREPARING)
    Rest->>Srv: UpdateOrderStatus(O101, READY)
    Srv-->>Cust: stream OrderUpdate(O101: READY) [stream closes cleanly]
```

---

## gRPC Service API (`proto/food_ordering.proto`)

| RPC Method | Type | Description |
|---|---|---|
| `ListRestaurants` | Unary | Lists all restaurants and menu items with prices. |
| `PlaceOrder` | Unary | Validates restaurant/items/quantities, assigns unique ID (`O101`, ...), sets state `PLACED`. |
| `GetOrderStatus` | Unary | Returns current state, total price, and item list for an order. |
| `UpdateOrderStatus` | Unary | Validates owning restaurant & FSM transition (`PLACED→ACCEPTED→PREPARING→READY`) and notifies subscribers. |
| `CancelOrder` | Unary | Cancels a `PLACED` order (`PLACED→CANCELLED`); rejects cancellation once accepted. |
| `ListRestaurantOrders` | Unary | Returns pending or all orders assigned to a specific restaurant. |
| `SubscribeToOrderUpdates` | Server-Streaming | Pushes real-time `OrderUpdate` messages until terminal state (`READY` or `CANCELLED`). |

### Structured gRPC Status Codes
| Error Condition | gRPC Status Code |
|---|---|
| Order placed at non-existent restaurant | `NOT_FOUND` |
| Unavailable food item or non-positive quantity | `INVALID_ARGUMENT` |
| Querying / updating / cancelling non-existent order | `NOT_FOUND` |
| Customer cancels an already `ACCEPTED` / `PREPARING` / `READY` order | `FAILED_PRECONDITION` |
| Restaurant attempts to update another restaurant's order | `PERMISSION_DENIED` |
| Invalid FSM transition (e.g., `READY → PREPARING`, `PLACED → READY`) | `FAILED_PRECONDITION` |

---

## Quick Start

### Setup & Stub Generation
```bash
pip install -r requirements.txt
bash scripts/generate_proto.sh
```

### Run Server, Customer CLI, and Restaurant CLI
```bash
# Terminal 1 — Central Food Ordering Server
python3 server.py localhost:50051

# Terminal 2 — Customer Client
python3 customer.py localhost:50051 alice

# Terminal 3 — Restaurant Client ("Pizza House" or "Burger Point" or "Spice Route")
python3 restaurant.py localhost:50051 "Pizza House"
```

### Example Multi-Client Workflow
```text
# Customer Terminal
> restaurants
> order "Pizza House" "Margherita Pizza" 1 "Garlic Bread" 2
[Client] Order placed successfully.
[Client] Order ID: O101
[Client] Total: 550
[Client] Status: PLACED
> track O101
[Client] Tracking order O101...

# Restaurant Terminal ("Pizza House")
> pending
[Restaurant] Order O101 : PLACED (Margherita Pizzax1, Garlic Breadx2 | Total: 550)
> accept O101
> prepare O101
> ready O101

# Customer Terminal receives automatically:
[Update] Order O101 : ACCEPTED
[Update] Order O101 : PREPARING
[Update] Order O101 : READY
```

### Automated Demo & Test Suite
```bash
python3 scripts/demo_multi_client.py
pytest -v tests/
```

---

## Performance Benchmarks

![SwiftBite gRPC Performance](docs/plots/swiftbite_performance.png)

- **Peak Throughput**: **6,670 RPC/sec** (**1,668 full 4-step order lifecycles/sec**) with `0.21–0.29 ms` p50 latency.
- **Race-Safe Concurrency**: Verified atomic uniqueness across 20 concurrent customers and deterministic mutual exclusion under simultaneous `CancelOrder` vs `Accept` races on the exact same order.

See [REPORT.md](REPORT.md) for full latency percentile tables, concurrency proofs, and cluster deployment guidelines.

## License

MIT License — see [LICENSE](LICENSE).
