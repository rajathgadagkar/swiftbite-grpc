"""Comprehensive pytest suite for SwiftBite gRPC Food Ordering System."""

from concurrent import futures
import threading
import time

import grpc
import pytest

import food_ordering_pb2
import food_ordering_pb2_grpc
from server import FoodOrderingServicer


@pytest.fixture
def grpc_addr():
    srv = grpc.server(futures.ThreadPoolExecutor(max_workers=32))
    food_ordering_pb2_grpc.add_FoodOrderingServiceServicer_to_server(FoodOrderingServicer(), srv)
    port = srv.add_insecure_port("127.0.0.1:0")
    srv.start()
    yield f"127.0.0.1:{port}"
    srv.stop(grace=1).wait()


def make_stub(addr: str):
    ch = grpc.insecure_channel(addr)
    return ch, food_ordering_pb2_grpc.FoodOrderingServiceStub(ch)


def test_list_restaurants_and_place_order(grpc_addr):
    ch, stub = make_stub(grpc_addr)
    try:
        rests = stub.ListRestaurants(food_ordering_pb2.RestaurantRequest())
        names = {r.name for r in rests.restaurants}
        assert "Pizza House" in names and "Burger Point" in names

        order = stub.PlaceOrder(
            food_ordering_pb2.OrderRequest(
                restaurant_name="Pizza House",
                items=[
                    food_ordering_pb2.OrderItem(item_name="Margherita Pizza", quantity=1),
                    food_ordering_pb2.OrderItem(item_name="Garlic Bread", quantity=2),
                ],
                customer_id="c1",
            )
        )
        assert order.order_id == "O101"
        assert order.total_price == 550
        assert order.status == food_ordering_pb2.PLACED

        status = stub.GetOrderStatus(food_ordering_pb2.OrderStatusRequest(order_id="O101"))
        assert status.status == food_ordering_pb2.PLACED and status.total_price == 550
    finally:
        ch.close()


def test_order_lifecycle_and_realtime_tracking(grpc_addr):
    ch, stub = make_stub(grpc_addr)
    try:
        order = stub.PlaceOrder(
            food_ordering_pb2.OrderRequest(
                restaurant_name="Burger Point",
                items=[food_ordering_pb2.OrderItem(item_name="Cheese Burger", quantity=2)],
                customer_id="c2",
            )
        )
        received = []
        stream = stub.SubscribeToOrderUpdates(food_ordering_pb2.OrderStatusRequest(order_id=order.order_id))

        def _consume():
            for u in stream:
                received.append(u.status)

        t = threading.Thread(target=_consume, daemon=True)
        t.start()
        time.sleep(0.1)

        pending = stub.ListRestaurantOrders(
            food_ordering_pb2.RestaurantOrdersRequest(restaurant_name="Burger Point", pending_only=True)
        )
        assert [o.order_id for o in pending.orders] == [order.order_id]

        for st in [food_ordering_pb2.ACCEPTED, food_ordering_pb2.PREPARING, food_ordering_pb2.READY]:
            ack = stub.UpdateOrderStatus(
                food_ordering_pb2.OrderStatusUpdate(
                    order_id=order.order_id,
                    restaurant_name="Burger Point",
                    new_status=st,
                )
            )
            assert ack.success and ack.current_status == st

        t.join(timeout=2.0)
        assert received == [
            food_ordering_pb2.ACCEPTED,
            food_ordering_pb2.PREPARING,
            food_ordering_pb2.READY,
        ]
    finally:
        ch.close()


def test_cancel_placed_order_and_streaming_notification(grpc_addr):
    ch, stub = make_stub(grpc_addr)
    try:
        order = stub.PlaceOrder(
            food_ordering_pb2.OrderRequest(
                restaurant_name="Pizza House",
                items=[food_ordering_pb2.OrderItem(item_name="Garlic Bread", quantity=1)],
            )
        )
        received = []
        stream = stub.SubscribeToOrderUpdates(food_ordering_pb2.OrderStatusRequest(order_id=order.order_id))
        t = threading.Thread(target=lambda: [received.append(u.status) for u in stream], daemon=True)
        t.start()
        time.sleep(0.1)

        ack = stub.CancelOrder(food_ordering_pb2.CancelOrderRequest(order_id=order.order_id))
        assert ack.success and ack.current_status == food_ordering_pb2.CANCELLED
        t.join(timeout=2.0)
        assert received == [food_ordering_pb2.CANCELLED]
    finally:
        ch.close()


def test_all_six_exception_cases(grpc_addr):
    ch, stub = make_stub(grpc_addr)
    try:
        # 1. Non-existent restaurant -> NOT_FOUND
        with pytest.raises(grpc.RpcError) as e1:
            stub.PlaceOrder(
                food_ordering_pb2.OrderRequest(
                    restaurant_name="Ghost Kitchen",
                    items=[food_ordering_pb2.OrderItem(item_name="Pizza", quantity=1)],
                )
            )
        assert e1.value.code() == grpc.StatusCode.NOT_FOUND

        # 2. Unavailable food item -> INVALID_ARGUMENT
        with pytest.raises(grpc.RpcError) as e2:
            stub.PlaceOrder(
                food_ordering_pb2.OrderRequest(
                    restaurant_name="Pizza House",
                    items=[food_ordering_pb2.OrderItem(item_name="Sushi", quantity=1)],
                )
            )
        assert e2.value.code() == grpc.StatusCode.INVALID_ARGUMENT

        # 3. Non-existent order -> NOT_FOUND
        with pytest.raises(grpc.RpcError) as e3:
            stub.GetOrderStatus(food_ordering_pb2.OrderStatusRequest(order_id="O9999"))
        assert e3.value.code() == grpc.StatusCode.NOT_FOUND

        # Place valid order & accept it
        order = stub.PlaceOrder(
            food_ordering_pb2.OrderRequest(
                restaurant_name="Pizza House",
                items=[food_ordering_pb2.OrderItem(item_name="Margherita Pizza", quantity=1)],
            )
        )
        # Skip straight PLACED -> READY (invalid transition -> FAILED_PRECONDITION)
        with pytest.raises(grpc.RpcError) as e6a:
            stub.UpdateOrderStatus(
                food_ordering_pb2.OrderStatusUpdate(
                    order_id=order.order_id,
                    restaurant_name="Pizza House",
                    new_status=food_ordering_pb2.READY,
                )
            )
        assert e6a.value.code() == grpc.StatusCode.FAILED_PRECONDITION

        # 5. Wrong restaurant updates order -> PERMISSION_DENIED
        with pytest.raises(grpc.RpcError) as e5:
            stub.UpdateOrderStatus(
                food_ordering_pb2.OrderStatusUpdate(
                    order_id=order.order_id,
                    restaurant_name="Burger Point",
                    new_status=food_ordering_pb2.ACCEPTED,
                )
            )
        assert e5.value.code() == grpc.StatusCode.PERMISSION_DENIED

        # Advance to ACCEPTED, PREPARING, READY
        stub.UpdateOrderStatus(
            food_ordering_pb2.OrderStatusUpdate(
                order_id=order.order_id, restaurant_name="Pizza House", new_status=food_ordering_pb2.ACCEPTED
            )
        )

        # 4. Customer tries to cancel ACCEPTED order -> FAILED_PRECONDITION
        with pytest.raises(grpc.RpcError) as e4:
            stub.CancelOrder(food_ordering_pb2.CancelOrderRequest(order_id=order.order_id))
        assert e4.value.code() == grpc.StatusCode.FAILED_PRECONDITION

        stub.UpdateOrderStatus(
            food_ordering_pb2.OrderStatusUpdate(
                order_id=order.order_id, restaurant_name="Pizza House", new_status=food_ordering_pb2.PREPARING
            )
        )
        stub.UpdateOrderStatus(
            food_ordering_pb2.OrderStatusUpdate(
                order_id=order.order_id, restaurant_name="Pizza House", new_status=food_ordering_pb2.READY
            )
        )

        # 6. Invalid backward transition READY -> PREPARING -> FAILED_PRECONDITION
        with pytest.raises(grpc.RpcError) as e6b:
            stub.UpdateOrderStatus(
                food_ordering_pb2.OrderStatusUpdate(
                    order_id=order.order_id,
                    restaurant_name="Pizza House",
                    new_status=food_ordering_pb2.PREPARING,
                )
            )
        assert e6b.value.code() == grpc.StatusCode.FAILED_PRECONDITION
    finally:
        ch.close()


def test_concurrent_order_placement_and_race_safety(grpc_addr):
    """Verify 20 concurrent customers placing orders get strictly unique IDs and race-safe cancel vs accept."""
    ch, stub = make_stub(grpc_addr)
    try:
        ids = []
        lock = threading.Lock()
        barrier = threading.Barrier(20)

        def place(idx: int):
            cch, cstub = make_stub(grpc_addr)
            try:
                barrier.wait()
                resp = cstub.PlaceOrder(
                    food_ordering_pb2.OrderRequest(
                        restaurant_name="Pizza House" if idx % 2 == 0 else "Burger Point",
                        items=[
                            food_ordering_pb2.OrderItem(
                                item_name="Margherita Pizza" if idx % 2 == 0 else "Veg Burger",
                                quantity=1,
                            )
                        ],
                        customer_id=f"u{idx}",
                    )
                )
                with lock:
                    ids.append(resp.order_id)
            finally:
                cch.close()

        threads = [threading.Thread(target=place, args=(i,)) for i in range(20)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        assert len(ids) == 20
        assert len(set(ids)) == 20

        # Race test: simultaneous CancelOrder and Accept on the same order -> EXACTLY ONE succeeds!
        target_id = ids[0]
        rname = stub.GetOrderStatus(food_ordering_pb2.OrderStatusRequest(order_id=target_id)).restaurant_name
        outcomes = []
        rb = threading.Barrier(2)

        def do_cancel():
            rb.wait()
            try:
                stub.CancelOrder(food_ordering_pb2.CancelOrderRequest(order_id=target_id))
                with lock:
                    outcomes.append("CANCELLED")
            except grpc.RpcError:
                pass

        def do_accept():
            rb.wait()
            try:
                stub.UpdateOrderStatus(
                    food_ordering_pb2.OrderStatusUpdate(
                        order_id=target_id, restaurant_name=rname, new_status=food_ordering_pb2.ACCEPTED
                    )
                )
                with lock:
                    outcomes.append("ACCEPTED")
            except grpc.RpcError:
                pass

        t1, t2 = threading.Thread(target=do_cancel), threading.Thread(target=do_accept)
        t1.start()
        t2.start()
        t1.join()
        t2.join()
        assert len(outcomes) == 1
    finally:
        ch.close()
