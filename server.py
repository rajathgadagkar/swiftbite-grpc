#!/usr/bin/env python3
"""SwiftBite gRPC Food Ordering & Real-Time Tracking Server.

Usage:
    python3 server.py [address]
Example:
    python3 server.py localhost:50051
    python3 server.py 0.0.0.0:50051

Valid Order Lifecycle Transitions:
    PLACED -> ACCEPTED -> PREPARING -> READY
    PLACED -> CANCELLED

gRPC Error Status Semantics:
  - Non-existent restaurant             -> NOT_FOUND
  - Unavailable food item / bad qty     -> INVALID_ARGUMENT
  - Non-existent order                  -> NOT_FOUND
  - Cancelling accepted/prepared order  -> FAILED_PRECONDITION
  - Cross-restaurant order update       -> PERMISSION_DENIED
  - Invalid order state transition      -> FAILED_PRECONDITION
"""

from concurrent import futures
import dataclasses
import queue
import signal
import sys
import threading
import time
from typing import Dict, List, Set

import grpc

import food_ordering_pb2
import food_ordering_pb2_grpc


DEFAULT_MENUS: Dict[str, Dict[str, int]] = {
    "Pizza House": {
        "Margherita Pizza": 250,
        "Farmhouse Pizza": 350,
        "Garlic Bread": 150,
    },
    "Burger Point": {
        "Veg Burger": 180,
        "Cheese Burger": 220,
        "French Fries": 120,
    },
    "Spice Route": {
        "Paneer Tikka": 280,
        "Dal Makhani": 240,
        "Butter Naan": 60,
    },
}

VALID_RESTAURANT_TRANSITIONS: Dict[int, Set[int]] = {
    food_ordering_pb2.PLACED: {food_ordering_pb2.ACCEPTED},
    food_ordering_pb2.ACCEPTED: {food_ordering_pb2.PREPARING},
    food_ordering_pb2.PREPARING: {food_ordering_pb2.READY},
    food_ordering_pb2.READY: set(),
    food_ordering_pb2.CANCELLED: set(),
}

TERMINAL_STATES: Set[int] = {
    food_ordering_pb2.READY,
    food_ordering_pb2.CANCELLED,
}


def state_name(state: int) -> str:
    return food_ordering_pb2.OrderState.Name(state)


@dataclasses.dataclass
class OrderRecord:
    order_id: str
    restaurant_name: str
    customer_id: str
    items: List[food_ordering_pb2.OrderItem]
    total_price: int
    status: int = food_ordering_pb2.PLACED
    lock: threading.RLock = dataclasses.field(default_factory=threading.RLock)
    subscribers: List[queue.Queue] = dataclasses.field(default_factory=list)


class FoodOrderingServicer(food_ordering_pb2_grpc.FoodOrderingServiceServicer):
    def __init__(self, menus: Dict[str, Dict[str, int]] = None) -> None:
        self._menus: Dict[str, Dict[str, int]] = menus or DEFAULT_MENUS
        self._orders_lock = threading.RLock()
        self._orders: Dict[str, OrderRecord] = {}
        self._next_order_num = 101

    def _get_order(self, order_id: str, context: grpc.ServicerContext) -> OrderRecord:
        with self._orders_lock:
            order = self._orders.get(order_id)
        if order is None:
            context.abort(grpc.StatusCode.NOT_FOUND, f"Order '{order_id}' does not exist.")
        return order

    def _broadcast_locked(self, order: OrderRecord, message: str) -> None:
        update = food_ordering_pb2.OrderUpdate(
            order_id=order.order_id,
            restaurant_name=order.restaurant_name,
            status=order.status,
            timestamp_ms=int(time.time() * 1000),
            message=message,
        )
        is_terminal = order.status in TERMINAL_STATES
        for sub_q in list(order.subscribers):
            try:
                sub_q.put_nowait(update)
                if is_terminal:
                    sub_q.put_nowait(None)
            except queue.Full:
                pass

    def ListRestaurants(
        self,
        request: food_ordering_pb2.RestaurantRequest,
        context: grpc.ServicerContext,
    ) -> food_ordering_pb2.RestaurantResponse:
        restaurants = []
        for rname, menu in self._menus.items():
            items = [
                food_ordering_pb2.MenuItem(name=item_name, price=price)
                for item_name, price in menu.items()
            ]
            restaurants.append(food_ordering_pb2.RestaurantInfo(name=rname, items=items))
        return food_ordering_pb2.RestaurantResponse(restaurants=restaurants)

    def PlaceOrder(
        self,
        request: food_ordering_pb2.OrderRequest,
        context: grpc.ServicerContext,
    ) -> food_ordering_pb2.OrderResponse:
        rname = request.restaurant_name.strip()
        menu = self._menus.get(rname)
        if menu is None:
            context.abort(
                grpc.StatusCode.NOT_FOUND,
                f"Restaurant '{rname}' does not exist.",
            )
        if not request.items:
            context.abort(
                grpc.StatusCode.INVALID_ARGUMENT,
                "Order must include at least one food item.",
            )

        total_price = 0
        validated_items: List[food_ordering_pb2.OrderItem] = []
        for req_item in request.items:
            if req_item.item_name not in menu:
                context.abort(
                    grpc.StatusCode.INVALID_ARGUMENT,
                    f"Item '{req_item.item_name}' is not available at '{rname}'.",
                )
            if req_item.quantity <= 0:
                context.abort(
                    grpc.StatusCode.INVALID_ARGUMENT,
                    f"Quantity for '{req_item.item_name}' must be positive (got {req_item.quantity}).",
                )
            total_price += menu[req_item.item_name] * req_item.quantity
            validated_items.append(
                food_ordering_pb2.OrderItem(
                    item_name=req_item.item_name,
                    quantity=req_item.quantity,
                )
            )

        with self._orders_lock:
            order_id = f"O{self._next_order_num}"
            self._next_order_num += 1
            record = OrderRecord(
                order_id=order_id,
                restaurant_name=rname,
                customer_id=request.customer_id or "guest",
                items=validated_items,
                total_price=total_price,
                status=food_ordering_pb2.PLACED,
            )
            self._orders[order_id] = record

        return food_ordering_pb2.OrderResponse(
            order_id=order_id,
            restaurant_name=rname,
            total_price=total_price,
            status=food_ordering_pb2.PLACED,
            message="Order placed successfully.",
        )

    def GetOrderStatus(
        self,
        request: food_ordering_pb2.OrderStatusRequest,
        context: grpc.ServicerContext,
    ) -> food_ordering_pb2.OrderStatusResponse:
        order = self._get_order(request.order_id, context)
        with order.lock:
            return food_ordering_pb2.OrderStatusResponse(
                order_id=order.order_id,
                restaurant_name=order.restaurant_name,
                status=order.status,
                total_price=order.total_price,
                items=order.items,
            )

    def UpdateOrderStatus(
        self,
        request: food_ordering_pb2.OrderStatusUpdate,
        context: grpc.ServicerContext,
    ) -> food_ordering_pb2.Acknowledge:
        order = self._get_order(request.order_id, context)
        with order.lock:
            if request.restaurant_name != order.restaurant_name:
                context.abort(
                    grpc.StatusCode.PERMISSION_DENIED,
                    f"Restaurant '{request.restaurant_name}' cannot update order '{order.order_id}' "
                    f"belonging to '{order.restaurant_name}'.",
                )

            allowed = VALID_RESTAURANT_TRANSITIONS.get(order.status, set())
            if request.new_status not in allowed:
                context.abort(
                    grpc.StatusCode.FAILED_PRECONDITION,
                    f"Invalid order state transition: {state_name(order.status)} -> {state_name(request.new_status)}.",
                )

            order.status = request.new_status
            msg = f"Order {order.order_id} : {state_name(order.status)}"
            self._broadcast_locked(order, msg)

            return food_ordering_pb2.Acknowledge(
                success=True,
                order_id=order.order_id,
                current_status=order.status,
                message=msg,
            )

    def CancelOrder(
        self,
        request: food_ordering_pb2.CancelOrderRequest,
        context: grpc.ServicerContext,
    ) -> food_ordering_pb2.Acknowledge:
        order = self._get_order(request.order_id, context)
        with order.lock:
            if order.status != food_ordering_pb2.PLACED:
                context.abort(
                    grpc.StatusCode.FAILED_PRECONDITION,
                    f"Cannot cancel order '{order.order_id}' in state {state_name(order.status)}. "
                    f"Only PLACED orders may be cancelled.",
                )
            order.status = food_ordering_pb2.CANCELLED
            msg = f"Order {order.order_id} : CANCELLED"
            self._broadcast_locked(order, msg)
            return food_ordering_pb2.Acknowledge(
                success=True,
                order_id=order.order_id,
                current_status=order.status,
                message=msg,
            )

    def ListRestaurantOrders(
        self,
        request: food_ordering_pb2.RestaurantOrdersRequest,
        context: grpc.ServicerContext,
    ) -> food_ordering_pb2.RestaurantOrdersResponse:
        rname = request.restaurant_name.strip()
        if rname not in self._menus:
            context.abort(grpc.StatusCode.NOT_FOUND, f"Restaurant '{rname}' does not exist.")

        with self._orders_lock:
            candidates = [o for o in self._orders.values() if o.restaurant_name == rname]

        result = []
        for order in candidates:
            with order.lock:
                if request.pending_only and order.status in TERMINAL_STATES:
                    continue
                result.append(
                    food_ordering_pb2.OrderStatusResponse(
                        order_id=order.order_id,
                        restaurant_name=order.restaurant_name,
                        status=order.status,
                        total_price=order.total_price,
                        items=order.items,
                    )
                )
        return food_ordering_pb2.RestaurantOrdersResponse(orders=result)

    def SubscribeToOrderUpdates(
        self,
        request: food_ordering_pb2.OrderStatusRequest,
        context: grpc.ServicerContext,
    ):
        order = self._get_order(request.order_id, context)
        sub_q: queue.Queue = queue.Queue(maxsize=128)

        with order.lock:
            # If already in a terminal state, emit immediately and close stream cleanly
            if order.status in TERMINAL_STATES:
                yield food_ordering_pb2.OrderUpdate(
                    order_id=order.order_id,
                    restaurant_name=order.restaurant_name,
                    status=order.status,
                    timestamp_ms=int(time.time() * 1000),
                    message=f"Order {order.order_id} already {state_name(order.status)}.",
                )
                return
            order.subscribers.append(sub_q)

        def _on_cancel() -> None:
            try:
                sub_q.put_nowait(None)
            except queue.Full:
                pass

        context.add_callback(_on_cancel)

        try:
            while context.is_active():
                try:
                    update = sub_q.get(timeout=0.25)
                except queue.Empty:
                    continue
                if update is None:
                    break
                yield update
        finally:
            with order.lock:
                if sub_q in order.subscribers:
                    order.subscribers.remove(sub_q)


def create_server(address: str = "localhost:50051", max_workers: int = 32) -> grpc.Server:
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=max_workers))
    food_ordering_pb2_grpc.add_FoodOrderingServiceServicer_to_server(FoodOrderingServicer(), server)
    port = server.add_insecure_port(address)
    if port == 0:
        raise RuntimeError(f"Failed to bind SwiftBite server on {address}")
    return server


def main() -> None:
    address = sys.argv[1] if len(sys.argv) > 1 else "0.0.0.0:50051"
    server = create_server(address)
    server.start()
    print(f"[Server] SwiftBite Food Ordering gRPC Server listening on {address}", flush=True)

    stop_event = threading.Event()
    signal.signal(signal.SIGINT, lambda *_: stop_event.set())
    signal.signal(signal.SIGTERM, lambda *_: stop_event.set())

    try:
        while not stop_event.is_set():
            stop_event.wait(0.5)
    finally:
        server.stop(grace=2).wait()


if __name__ == "__main__":
    main()
