#!/usr/bin/env python3
"""SwiftBite Customer CLI Client.

Usage:
    python3 customer.py [server_address] [customer_id]
Example:
    python3 customer.py localhost:50051 rajath

Menu & Direct Commands:
  1. List Restaurants    (or: restaurants)
  2. Place Order         (or: order "<Restaurant>" "<Item1>" <qty1> ["<Item2>" <qty2> ...])
  3. Check Order Status  (or: status <order_id>)
  4. Track Order         (or: track <order_id>)
  5. Cancel Order        (or: cancel <order_id>)
  6. Exit                (or: exit)
"""

import shlex
import sys
import threading
import uuid
from typing import Dict, List, Tuple

import grpc

import food_ordering_pb2
import food_ordering_pb2_grpc


def state_str(state: int) -> str:
    return food_ordering_pb2.OrderState.Name(state)


class CustomerClient:
    def __init__(self, address: str, customer_id: str) -> None:
        self.address = address
        self.customer_id = customer_id
        self.channel = grpc.insecure_channel(address)
        self.stub = food_ordering_pb2_grpc.FoodOrderingServiceStub(self.channel)
        self._streams: Dict[str, grpc.RpcContext] = {}
        self._lock = threading.Lock()

    def _log(self, msg: str) -> None:
        with self._lock:
            print(msg, flush=True)

    def list_restaurants(self) -> None:
        try:
            resp = self.stub.ListRestaurants(food_ordering_pb2.RestaurantRequest())
            lines = ["[Server]"]
            for idx, r in enumerate(resp.restaurants, 1):
                lines.append(f"{idx}. {r.name}")
                for item in r.items:
                    lines.append(f"   - {item.name} : {item.price}")
            self._log("\n".join(lines))
        except grpc.RpcError as exc:
            self._log(f"[Error] {exc.code().name}: {exc.details()}")

    def place_order(self, restaurant: str, items: List[Tuple[str, int]]) -> None:
        try:
            pb_items = [food_ordering_pb2.OrderItem(item_name=n, quantity=q) for n, q in items]
            resp = self.stub.PlaceOrder(
                food_ordering_pb2.OrderRequest(
                    restaurant_name=restaurant,
                    items=pb_items,
                    customer_id=self.customer_id,
                )
            )
            self._log(
                f"[Client] {resp.message}\n"
                f"[Client] Order ID: {resp.order_id}\n"
                f"[Client] Total: {resp.total_price}\n"
                f"[Client] Status: {state_str(resp.status)}"
            )
        except grpc.RpcError as exc:
            self._log(f"[Error] {exc.code().name}: {exc.details()}")

    def check_status(self, order_id: str) -> None:
        try:
            resp = self.stub.GetOrderStatus(food_ordering_pb2.OrderStatusRequest(order_id=order_id))
            self._log(
                f"[Client] Order {resp.order_id} ({resp.restaurant_name}) | "
                f"Total: {resp.total_price} | Status: {state_str(resp.status)}"
            )
        except grpc.RpcError as exc:
            self._log(f"[Error] {exc.code().name}: {exc.details()}")

    def track_order(self, order_id: str) -> None:
        if order_id in self._streams:
            self._log(f"[Client] Already tracking order {order_id}.")
            return
        try:
            self.stub.GetOrderStatus(food_ordering_pb2.OrderStatusRequest(order_id=order_id))
        except grpc.RpcError as exc:
            self._log(f"[Error] {exc.code().name}: {exc.details()}")
            return

        stream = self.stub.SubscribeToOrderUpdates(food_ordering_pb2.OrderStatusRequest(order_id=order_id))
        self._streams[order_id] = stream
        self._log(f"[Client] Tracking order {order_id}...")

        def _reader() -> None:
            try:
                for upd in stream:
                    self._log(f"\n[Update] Order {upd.order_id} : {state_str(upd.status)}")
            except grpc.RpcError as exc:
                if exc.code() != grpc.StatusCode.CANCELLED:
                    self._log(f"\n[Stream Closed] {exc.code().name}: {exc.details()}")
            finally:
                self._streams.pop(order_id, None)

        threading.Thread(target=_reader, daemon=True).start()

    def cancel_order(self, order_id: str) -> None:
        try:
            resp = self.stub.CancelOrder(
                food_ordering_pb2.CancelOrderRequest(order_id=order_id, customer_id=self.customer_id)
            )
            self._log(f"[Client] {resp.message}")
        except grpc.RpcError as exc:
            self._log(f"[Error] {exc.code().name}: {exc.details()}")

    def close(self) -> None:
        for st in list(self._streams.values()):
            st.cancel()
        self._streams.clear()
        self.channel.close()


MENU = """
=== SwiftBite Customer Portal ===
1. List Restaurants    (or: restaurants)
2. Place Order         (or: order "<Restaurant>" "<Item>" <qty> ...)
3. Check Order Status  (or: status <order_id>)
4. Track Order         (or: track <order_id>)
5. Cancel Order        (or: cancel <order_id>)
6. Exit                (or: exit)
"""


def main() -> None:
    address = sys.argv[1] if len(sys.argv) > 1 else "localhost:50051"
    cid = sys.argv[2] if len(sys.argv) > 2 else f"cust-{uuid.uuid4().hex[:6]}"
    client = CustomerClient(address, cid)
    print(f"[Client] Connected to {address} as {cid}")
    print(MENU)

    try:
        while True:
            try:
                raw = input("> ").strip()
            except (EOFError, KeyboardInterrupt):
                break
            if not raw:
                continue

            if raw in ("1", "restaurants"):
                client.list_restaurants()
            elif raw == "2":
                rname = input("Restaurant name: ").strip()
                items: List[Tuple[str, int]] = []
                while True:
                    iname = input("Item name (blank to finish): ").strip()
                    if not iname:
                        break
                    qty = int(input("Quantity: ").strip())
                    items.append((iname, qty))
                client.place_order(rname, items)
            elif raw == "3":
                oid = input("Order ID: ").strip()
                client.check_status(oid)
            elif raw == "4":
                oid = input("Order ID to track: ").strip()
                client.track_order(oid)
            elif raw == "5":
                oid = input("Order ID to cancel: ").strip()
                client.cancel_order(oid)
            elif raw in ("6", "exit", "quit"):
                break
            elif raw == "help":
                print(MENU)
            else:
                try:
                    parts = shlex.split(raw)
                except ValueError as exc:
                    print(f"[Error] {exc}")
                    continue
                cmd = parts[0].lower()
                if cmd == "order" and len(parts) >= 4 and len(parts) % 2 == 0:
                    rname = parts[1]
                    pairs = [(parts[i], int(parts[i + 1])) for i in range(2, len(parts), 2)]
                    client.place_order(rname, pairs)
                elif cmd == "status" and len(parts) == 2:
                    client.check_status(parts[1])
                elif cmd == "track" and len(parts) == 2:
                    client.track_order(parts[1])
                elif cmd == "cancel" and len(parts) == 2:
                    client.cancel_order(parts[1])
                else:
                    print("[Error] Invalid command. Type 'help' for usage.")
    finally:
        client.close()
        print("[Client] Disconnected.")


if __name__ == "__main__":
    main()
