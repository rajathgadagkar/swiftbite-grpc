# SwiftBite gRPC — Architecture, Verification & Performance Report

## 1. Concurrency & State-Machine Design

SwiftBite enforces strict transactional consistency across concurrent customers and restaurants using a two-level locking scheme:

1. **Order Registry Lock (`_orders_lock`)**: Protects atomic order ID generation (`O101`, `O102`, ...) and map lookup/insertion. Held for microseconds during order placement and lookup.
2. **Per-Order Lock (`order.lock`)**: Protects all state reads, FSM validation (`VALID_RESTAURANT_TRANSITIONS`), cancellation checks, and subscriber queue notifications for an individual order.
   - Because `CancelOrder` and `UpdateOrderStatus(ACCEPTED)` both acquire `order.lock` before checking `order.status == PLACED`, a simultaneous customer cancellation and restaurant acceptance race is guaranteed to execute strictly one transition and reject the other with `FAILED_PRECONDITION`.
3. **Terminal Stream Auto-Termination**: When an order enters `READY` or `CANCELLED`, `_broadcast_locked` pushes the final `OrderUpdate` followed by a `None` sentinel, closing all subscriber streams cleanly without dangling server threads.

---

## 2. Verification Summary

All 5 comprehensive test groups in `tests/test_swiftbite.py` and the 6-step `scripts/demo_multi_client.py` pass:
- Menu retrieval & order total calculation (`Margherita Pizza x1 + Garlic Bread x2 = 550`).
- Full lifecycle streaming (`PLACED → ACCEPTED → PREPARING → READY`) with ordered push delivery.
- Valid cancellation (`PLACED → CANCELLED`) with live subscriber notification.
- All 6 required exception scenarios verified against exact gRPC status codes (`NOT_FOUND`, `INVALID_ARGUMENT`, `FAILED_PRECONDITION`, `PERMISSION_DENIED`).
- 20-client concurrent order placement (20/20 unique IDs) + barrier-synchronized `CancelOrder` vs `Accept` race test (exact single winner invariant).

---

## 3. Empirical Performance Benchmarks

Measured across 1 to 16 concurrent customer/restaurant client pairs, each executing 80 full 4-RPC order lifecycles (`PlaceOrder → ACCEPTED → PREPARING → READY`):

| Concurrent Pairs | Total Orders | Total RPCs | RPC Throughput (RPC/s) | Full Orders/s | `PlaceOrder` p50 / p95 (ms) | `UpdateStatus` p50 / p95 (ms) |
|:----------------:|:------------:|:----------:|:----------------------:|:-------------:|:---------------------------:|:-----------------------------:|
| 1 | 80 | 320 | 4,416.9 | 1,104.2 | 0.21 / 0.31 | 0.20 / 0.30 |
| 2 | 160 | 640 | **6,669.9** | **1,667.5** | 0.29 / 0.43 | 0.28 / 0.41 |
| 4 | 320 | 1,280 | 6,316.7 | 1,579.2 | 0.58 / 1.09 | 0.58 / 1.09 |
| 8 | 640 | 2,560 | 5,665.0 | 1,416.2 | 1.13 / 2.08 | 1.37 / 2.36 |
| 16 | 1,280 | 5,120 | 6,224.4 | 1,556.1 | 1.15 / 2.11 | 2.90 / 4.22 |

![SwiftBite gRPC Performance](docs/plots/swiftbite_performance.png)

---

## 4. Observations

- **High Concurrency Without Lock Thrashing**: Per-order locking allows independent orders across Pizza House, Burger Point, and Spice Route to transition concurrently, sustaining **>6,200 RPC/sec** (`>1,550` complete order lifecycles/sec) at 16 concurrent client pairs with sub-5ms p95 latency.
- **Multi-Node Ready**: Binding the server on `0.0.0.0:50051` lets customers and restaurant terminals operate across distinct compute nodes over standard TCP/HTTP2.
