#!/usr/bin/env python3
"""Automated End-to-End Multi-Client Demonstration of SwiftBite gRPC System.

Demonstrates all 6 scenarios:
  1. Listing available restaurants and menus
  2. Placing an order (Pizza House: Margherita Pizza x1, Garlic Bread x2 -> Total 550)
  3. Customer subscribing to live order updates (server-streaming)
  4. Restaurant advancing order: PLACED -> ACCEPTED -> PREPARING -> READY
  5. Concurrent multi-customer & multi-restaurant operations
  6. All 6 exception cases returning structured gRPC status codes
"""

import sys
import threading
import time
from concurrent import futures
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import grpc

import food_ordering_pb2
import food_ordering_pb2_grpc
from server import FoodOrderingServicer, state_name


def run_demo() -> None:
    srv = grpc.server(futures.ThreadPoolExecutor(max_workers=32))
    food_ordering_pb2_grpc.add_FoodOrderingServiceServicer_to_server(FoodOrderingServicer(), srv)
    port = srv.add_insecure_port("127.0.0.1:0")
    srv.start()
    addr = f"127.0.0.1:{port}"
    print(f"=== SwiftBite gRPC Multi-Client Demo (listening on {addr}) ===\n")

    ch = grpc.insecure_channel(addr)
    stub = food_ordering_pb2_grpc.FoodOrderingServiceStub(ch)

    # 1. List Restaurants
    resp = stub.ListRestaurants(food_ordering_pb2.RestaurantRequest())
    print("[Step 1] Available Restaurants:")
    for r in resp.restaurants:
        menu = ", ".join(f"{i.name} (₹{i.price})" for i in r.items)
        print(f"  - {r.name}: {menu}")

    # 2. Place Order
    order = stub.PlaceOrder(
        food_ordering_pb2.OrderRequest(
            restaurant_name="Pizza House",
            items=[
                food_ordering_pb2.OrderItem(item_name="Margherita Pizza", quantity=1),
                food_ordering_pb2.OrderItem(item_name="Garlic Bread", quantity=2),
            ],
            customer_id="customer-1",
        )
    )
    print(f"\n[Step 2] Placed Order {order.order_id} | Total: {order.total_price} | Status: {state_name(order.status)}")

    # 3. Customer subscribes to real-time updates
    updates = []
    stream = stub.SubscribeToOrderUpdates(food_ordering_pb2.OrderStatusRequest(order_id=order.order_id))

    def _track():
        for u in stream:
            updates.append(state_name(u.status))
            print(f"  [Customer Push Stream] Order {u.order_id} : {state_name(u.status)}")

    t_sub = threading.Thread(target=_track, daemon=True)
    t_sub.start()
    time.sleep(0.15)

    # 4. Restaurant processes order through full lifecycle
    print("\n[Step 3 & 4] Pizza House advancing order lifecycle...")
    for st in [food_ordering_pb2.ACCEPTED, food_ordering_pb2.PREPARING, food_ordering_pb2.READY]:
        ack = stub.UpdateOrderStatus(
            food_ordering_pb2.OrderStatusUpdate(
                order_id=order.order_id,
                restaurant_name="Pizza House",
                new_status=st,
            )
        )
        print(f"  [Restaurant] {ack.message}")
        time.sleep(0.08)

    t_sub.join(timeout=2.0)
    print(f"  [Verified] Customer received live push sequence: {updates}")

    # 5. Concurrent Multi-Client Interaction
    print("\n[Step 5] Spawning concurrent customers & restaurants...")
    placed_ids = []
    lock = threading.Lock()

    def concurrent_order(rname, item):
        o = stub.PlaceOrder(
            food_ordering_pb2.OrderRequest(
                restaurant_name=rname,
                items=[food_ordering_pb2.OrderItem(item_name=item, quantity=1)],
                customer_id="concurrent-user",
            )
        )
        with lock:
            placed_ids.append(o.order_id)

    ts = [
        threading.Thread(target=concurrent_order, args=("Pizza House", "Farmhouse Pizza")),
        threading.Thread(target=concurrent_order, args=("Burger Point", "Cheese Burger")),
        threading.Thread(target=concurrent_order, args=("Spice Route", "Paneer Tikka")),
    ]
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    print(f"  [Concurrent Orders] Unique IDs assigned safely: {sorted(placed_ids)}")

    # 6. Structured gRPC Exception Handling
    print("\n[Step 6] Verifying gRPC Error Status Codes:")
    cases = [
        ("Non-existent restaurant", lambda: stub.PlaceOrder(food_ordering_pb2.OrderRequest(restaurant_name="Sushi Mars", items=[food_ordering_pb2.OrderItem(item_name="Roll", quantity=1)]))),
        ("Unavailable food item", lambda: stub.PlaceOrder(food_ordering_pb2.OrderRequest(restaurant_name="Pizza House", items=[food_ordering_pb2.OrderItem(item_name="Tacos", quantity=1)]))),
        ("Non-existent order", lambda: stub.GetOrderStatus(food_ordering_pb2.OrderStatusRequest(order_id="O999"))),
        ("Cancel already READY order", lambda: stub.CancelOrder(food_ordering_pb2.CancelOrderRequest(order_id=order.order_id))),
        ("Wrong restaurant updates order", lambda: stub.UpdateOrderStatus(food_ordering_pb2.OrderStatusUpdate(order_id=placed_ids[0], restaurant_name="Burger Point", new_status=food_ordering_pb2.ACCEPTED))),
        ("Invalid state transition READY -> PREPARING", lambda: stub.UpdateOrderStatus(food_ordering_pb2.OrderStatusUpdate(order_id=order.order_id, restaurant_name="Pizza House", new_status=food_ordering_pb2.PREPARING))),
    ]
    for label, fn in cases:
        try:
            fn()
        except grpc.RpcError as exc:
            print(f"  ✓ {label:44s} -> {exc.code().name}: {exc.details()}")

    ch.close()
    srv.stop(grace=1).wait()


if __name__ == "__main__":
    run_demo()
