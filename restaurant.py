#!/usr/bin/env python3
"""SwiftBite Restaurant Kitchen CLI Client.

Usage:
    python3 restaurant.py <server_address> "<Restaurant Name>"
Example:
    python3 restaurant.py localhost:50051 "Pizza House"

Menu & Direct Commands:
  1. View Pending Orders  (or: pending)
  2. Accept Order         (or: accept <order_id>)
  3. Start Preparing      (or: prepare <order_id>)
  4. Mark Ready           (or: ready <order_id>)
  5. Exit                 (or: exit)
"""

import shlex
import sys

import grpc

import food_ordering_pb2
import food_ordering_pb2_grpc


def state_str(state: int) -> str:
    return food_ordering_pb2.OrderState.Name(state)


class RestaurantClient:
    def __init__(self, address: str, restaurant_name: str) -> None:
        self.address = address
        self.restaurant_name = restaurant_name
        self.channel = grpc.insecure_channel(address)
        self.stub = food_ordering_pb2_grpc.FoodOrderingServiceStub(self.channel)

    def view_pending(self) -> None:
        try:
            resp = self.stub.ListRestaurantOrders(
                food_ordering_pb2.RestaurantOrdersRequest(
                    restaurant_name=self.restaurant_name,
                    pending_only=True,
                )
            )
            if not resp.orders:
                print(f"[Restaurant] No pending orders for {self.restaurant_name}.")
                return
            for o in resp.orders:
                summary = ", ".join(f"{it.item_name}x{it.quantity}" for it in o.items)
                print(f"[Restaurant] Order {o.order_id} : {state_str(o.status)} ({summary} | Total: {o.total_price})")
        except grpc.RpcError as exc:
            print(f"[Error] {exc.code().name}: {exc.details()}")

    def transition(self, order_id: str, target_state: int) -> None:
        try:
            resp = self.stub.UpdateOrderStatus(
                food_ordering_pb2.OrderStatusUpdate(
                    order_id=order_id,
                    restaurant_name=self.restaurant_name,
                    new_status=target_state,
                )
            )
            print(f"[Restaurant] {resp.message}")
        except grpc.RpcError as exc:
            print(f"[Error] {exc.code().name}: {exc.details()}")

    def close(self) -> None:
        self.channel.close()


MENU = """
=== SwiftBite Restaurant Console ===
1. View Pending Orders  (or: pending)
2. Accept Order         (or: accept <order_id>)
3. Start Preparing      (or: prepare <order_id>)
4. Mark Ready           (or: ready <order_id>)
5. Exit                 (or: exit)
"""


def main() -> None:
    address = sys.argv[1] if len(sys.argv) > 1 else "localhost:50051"
    rname = sys.argv[2] if len(sys.argv) > 2 else "Pizza House"
    client = RestaurantClient(address, rname)
    print(f"[Restaurant] Connected to {address} as '{rname}'")
    print(MENU)

    try:
        while True:
            try:
                raw = input("> ").strip()
            except (EOFError, KeyboardInterrupt):
                break
            if not raw:
                continue

            if raw in ("1", "pending"):
                client.view_pending()
            elif raw == "2":
                oid = input("Order ID to accept: ").strip()
                client.transition(oid, food_ordering_pb2.ACCEPTED)
            elif raw == "3":
                oid = input("Order ID to prepare: ").strip()
                client.transition(oid, food_ordering_pb2.PREPARING)
            elif raw == "4":
                oid = input("Order ID to mark ready: ").strip()
                client.transition(oid, food_ordering_pb2.READY)
            elif raw in ("5", "exit", "quit"):
                break
            elif raw == "help":
                print(MENU)
            else:
                parts = shlex.split(raw)
                cmd = parts[0].lower()
                if cmd == "accept" and len(parts) == 2:
                    client.transition(parts[1], food_ordering_pb2.ACCEPTED)
                elif cmd == "prepare" and len(parts) == 2:
                    client.transition(parts[1], food_ordering_pb2.PREPARING)
                elif cmd == "ready" and len(parts) == 2:
                    client.transition(parts[1], food_ordering_pb2.READY)
                else:
                    print("[Error] Unknown command. Type 'help' for usage.")
    finally:
        client.close()
        print("[Restaurant] Disconnected.")


if __name__ == "__main__":
    main()
