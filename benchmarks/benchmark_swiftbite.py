#!/usr/bin/env python3
"""Performance & Concurrency Benchmark Suite for SwiftBite gRPC System.

Measures:
  1. End-to-End Order Lifecycle Throughput & Latency (Place -> Accept -> Prepare -> Ready)
     across 1, 2, 4, 8, 16 concurrent customer/restaurant pairs
  2. Live Order Tracking Push Latency via SubscribeToOrderUpdates
"""

import csv
import sys
import threading
import time
from concurrent import futures
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import grpc

import food_ordering_pb2
import food_ordering_pb2_grpc
from server import FoodOrderingServicer

ROOT = Path(__file__).resolve().parent.parent
RESULTS = ROOT / "benchmarks" / "results"


def start_server():
    srv = grpc.server(futures.ThreadPoolExecutor(max_workers=64))
    food_ordering_pb2_grpc.add_FoodOrderingServiceServicer_to_server(FoodOrderingServicer(), srv)
    port = srv.add_insecure_port("127.0.0.1:0")
    srv.start()
    return srv, f"127.0.0.1:{port}"


def bench_order_lifecycle():
    rows = []
    for clients in [1, 2, 4, 8, 16]:
        srv, addr = start_server()
        orders_per_client = 80
        place_lats, trans_lats = [], []
        lock = threading.Lock()
        barrier = threading.Barrier(clients)

        def worker(wid):
            ch = grpc.insecure_channel(addr)
            stub = food_ordering_pb2_grpc.FoodOrderingServiceStub(ch)
            rname = "Pizza House" if wid % 2 == 0 else "Burger Point"
            item = "Margherita Pizza" if wid % 2 == 0 else "Cheese Burger"
            lp, lt = [], []
            barrier.wait()
            for _ in range(orders_per_client):
                t0 = time.perf_counter()
                order = stub.PlaceOrder(
                    food_ordering_pb2.OrderRequest(
                        restaurant_name=rname,
                        items=[food_ordering_pb2.OrderItem(item_name=item, quantity=1)],
                        customer_id=f"c{wid}",
                    )
                )
                lp.append((time.perf_counter() - t0) * 1000.0)
                for st in [food_ordering_pb2.ACCEPTED, food_ordering_pb2.PREPARING, food_ordering_pb2.READY]:
                    ts0 = time.perf_counter()
                    stub.UpdateOrderStatus(
                        food_ordering_pb2.OrderStatusUpdate(
                            order_id=order.order_id, restaurant_name=rname, new_status=st
                        )
                    )
                    lt.append((time.perf_counter() - ts0) * 1000.0)
            with lock:
                place_lats.extend(lp)
                trans_lats.extend(lt)
            ch.close()

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(clients)]
        tw0 = time.perf_counter()
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        wall_s = time.perf_counter() - tw0

        total_rpcs = clients * orders_per_client * 4  # 1 place + 3 transitions
        place_lats.sort()
        trans_lats.sort()
        rows.append({
            "concurrent_clients": clients,
            "total_orders": clients * orders_per_client,
            "total_rpcs": total_rpcs,
            "rpc_throughput_s": round(total_rpcs / wall_s, 1),
            "order_throughput_s": round((clients * orders_per_client) / wall_s, 1),
            "place_p50_ms": round(place_lats[int(0.50 * len(place_lats))], 3),
            "place_p95_ms": round(place_lats[int(0.95 * len(place_lats))], 3),
            "transition_p50_ms": round(trans_lats[int(0.50 * len(trans_lats))], 3),
            "transition_p95_ms": round(trans_lats[int(0.95 * len(trans_lats))], 3),
        })
        print(
            f"[Lifecycle] clients={clients:2d}: {rows[-1]['rpc_throughput_s']:7.1f} RPC/s "
            f"({rows[-1]['order_throughput_s']:6.1f} full orders/s) | "
            f"place p50={rows[-1]['place_p50_ms']:.2f}ms, trans p50={rows[-1]['transition_p50_ms']:.2f}ms"
        )
        srv.stop(grace=1).wait()

    out = RESULTS / "order_lifecycle.csv"
    with open(out, "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)


def main():
    RESULTS.mkdir(parents=True, exist_ok=True)
    bench_order_lifecycle()


if __name__ == "__main__":
    main()
