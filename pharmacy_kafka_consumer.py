
import os
import sys
import json
import logging
import argparse
import threading
from datetime import datetime, time
from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import NoBrokersAvailable
import time
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType


# __________________________________________________________________________
#   CONFIG  Producer
# __________________________________________________________________________

KAFKA_SERVERS = ["broker:9092"]
GROUPS = {
    "pharmacy.sales":             "grp.sales.processor",
    "pharmacy.orders":            "grp.orders.processor",
    "pharmacy.inventory.updates": "grp.inventory.processor",
    "pharmacy.expiry.alerts":     "grp.expiry.processor",
    "pharmacy.exchange":          "grp.exchange.processor",
    "warehouse.inventory.updates":"grp.warehouse.processor",
}


# __________________________________________________________________________
#   LOGGER  format Producer
# __________________________________________________________________________

def get_logger(name: str) -> logging.Logger:
    log = logging.getLogger(name)
    if not log.handlers:
        h = logging.StreamHandler()
        h.setFormatter(logging.Formatter(
            "%(asctime)s | %(levelname)-7s | %(name)-30s | %(message)s",
            datefmt="%H:%M:%S",
        ))
        log.addHandler(h)
        log.setLevel(logging.INFO)
    return log


# __________________________________________________________________________
# ❸  BASE CONSUMER
# __________________________________________________________________________
class BaseConsumer:

    def __init__(self, name: str, topic: str):

        self.name = name
        self.topic = topic
        self.group_id = GROUPS[topic]

        self.log = get_logger(name)

        self.received = 0
        self.errors = 0
        self.sent = 0

        self._consumer = self._connect_consumer()
        self._producer = self._connect_producer()

    # _______________________________________________________________
    # Kafka Consumer Connection
    # _______________________________________________________________

    def _connect_consumer(self):
        for attempt in range(1, 4):
            try:
                
                consumer = KafkaConsumer(
                    self.topic,
                    bootstrap_servers=KAFKA_SERVERS,
                    group_id=self.group_id,
                    value_deserializer=lambda x: json.loads(x.decode("utf-8")),
                    auto_offset_reset='latest'
                    
                )
                self.log.info(f"Connected Consumer | topic={self.topic}")
                return consumer
            except Exception as e:
                
                self.log.warning(f"Consumer connection retry {attempt}/3 | Error: {e}")
                time.sleep(2)
        return None
    # _______________________________________________________________
    # Kafka Producer Connection
    # _______________________________________________________________

    def _connect_producer(self):
        for attempt in range(1, 4):
            try:
                
                producer = KafkaProducer(
                    bootstrap_servers=KAFKA_SERVERS,
                    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                    
                )
                self.log.info("Connected Internal Producer")
                return producer
            except Exception as e: 
                
                self.log.warning(f"Producer connection retry {attempt}/3 | Error: {e}")
                time.sleep(2)
        return None

    # _______________________________________________________________
    # Publish Event
    # _______________________________________________________________

    def publish(self,
                topic: str,
                key: str,
                event_type: str,
                payload: dict):

        if not self._producer:
            self.log.error("Producer not connected")
            return

        msg = {

            "event_type": event_type,

            "producer": self.name,

            "ts": datetime.now().isoformat(),

            "payload": payload,
        }

        try:

            self._producer.send(
                topic,
                key=key.encode("utf-8") if key else None,
                value=msg
            )

            self.sent += 1

            self.log.info(
                f"Event Published → {topic} [{event_type}]"
            )

        except Exception as e:

            self.log.error(f"Publish failed: {e}")

    # _______________________________________________________________
    # Main Consume Loop
    # _______________________________________________________________

    def consume(self):

        if not self._consumer:

            self.log.error("Consumer not connected")
            return

        self.log.info(
            f"Waiting messages from [{self.topic}]"
        )

        try:

            for msg in self._consumer:

                try:

                    envelope = msg.value

                    event = envelope.get(
                        "event_type",
                        "UNKNOWN"
                    )

                    payload = envelope.get(
                        "payload",
                        {}
                    )

                    key = msg.key

                    self.received += 1

                    self.log.info(
                        f"📨 [{event}] "
                        f"partition={msg.partition} "
                        f"offset={msg.offset}"
                    )

                    handler = getattr(
                        self,
                        f"on_{event.lower()}",
                        None
                    )

                    if handler:
                        handler(payload, key)

                    else:
                        self.on_unknown(
                            event,
                            payload,
                            key
                        )

                except Exception as e:

                    self.errors += 1

                    self.log.error(
                        f"Processing Error: {e}"
                    )

        except KeyboardInterrupt:

            self.log.warning("Stopped by user")

        finally:

            if self._consumer:
                self._consumer.close()

            if self._producer:
                self._producer.flush()
                self._producer.close()

            self.log.info(
                f"Finished | "
                f"received={self.received} | "
                f"sent={self.sent} | "
                f"errors={self.errors}"
            )

    # _______________________________________________________________

    def on_unknown(
        self,
        event_type: str,
        payload: dict,
        key: str
    ):

        self.log.warning(
            f"Unknown event={event_type}"
        )

    def __enter__(self):
        return self

    def __exit__(self, *_):
        pass

# ──────────────────────────────────────────────────────────────────────
# Topic: pharmacy.sales
# Events: SALE_COMPLETED
# ──────────────────────────────────────────────────────────────────────
class SalesConsumer(BaseConsumer):

    def __init__(self):
        super().__init__(
            "SalesConsumer",
            "pharmacy.sales"
        )

    def on_sale_completed(self, p, key):

        self.log.info(

            f"Sale Completed | "
            f"{p['pharm_name']} | "
            f"{p['medication_name']}"
        )

        self.publish(

            topic="pharmacy.inventory.updates",

            key=str(p["pharm_id"]),

            event_type="INVENTORY_UPDATED",

            payload={

                "inventory_id": p["sale_id"],

                "pharm_id": p["pharm_id"],

                "pharm_name": p["pharm_name"],

                "warehouse_id": 1,

                "warehouse_name": "Main Warehouse",

                "medication_id": p["medication_id"],

                "medication_name": p["medication_name"],

                "quantity": max(
                    0,
                    100 - p["quantity_ordered"]
                ),

                "availability": "Available",

                "date_expiry": "2026-12-31",
            }
        )
# ──────────────────────────────────────────────────────────────────────
# Topic: pharmacy.orders
# Events: ORDER_COMPLETED | ORDER_PENDING | ORDER_CANCELLED | ORDER_UPDATED
# ──────────────────────────────────────────────────────────────────────
class OrdersConsumer(BaseConsumer):

    def __init__(self):
        super().__init__("OrdersConsumer", "pharmacy.orders")

    def on_order_completed(self, p: dict, key: str):
        self.log.info(
            f"  Order completed | order_id={p['order_id']} "
            f"| client_id={p['client_id']} | pharm_name={p['pharm_name']}"
        )

    def on_order_pending(self, p: dict, key: str):
        self.log.info(
            f"   order waiting | order_id={p['order_id']} "
            f"| pharm_name={p['pharm_name']} | date={p['order_date']}"
        )

    def on_order_cancelled(self, p: dict, key: str):
        self.log.warning(
            f"   Order cancelled | order_id={p['order_id']} "
            f"| client_id={p['client_id']} | pharm_name={p['pharm_name']}"
        )

    def on_order_updated(self, p: dict, key: str):
        self.log.info(
            f"   order updated | order_id={p['order_id']} "
            f"| status={p['status']}"
        )


# ──────────────────────────────────────────────────────────────────────
# Topic: pharmacy.inventory.updates
# Events: INVENTORY_UPDATED | INVENTORY_OUT_OF_STOCK
# ──────────────────────────────────────────────────────────────────────
class PharmInventoryConsumer(BaseConsumer):

    def __init__(self):
        super().__init__("PharmInventoryConsumer", "pharmacy.inventory.updates")

    def on_inventory_updated(self, p: dict, key: str):
        self.log.info(
            f"   Inventory updated | {p['pharm_name']} "
            f"| {p['medication_name']} "
            f"| quantity={p['quantity']} "
            f"| expiry date={p['date_expiry']}"
        )

    def on_inventory_out_of_stock(self, p: dict, key: str):

        self.log.warning(
        f"Inventory out of stock! | {p['pharm_name']} "
        f"| {p['medication_name']} "
        f"| warehouse={p['warehouse_name']}"
    )

    #  when inventory is out of stock, we can publish an event to the warehouse to restock it 

        self.publish(

        topic="warehouse.inventory.updates",

        key=str(p["warehouse_id"]),

        event_type="WAREHOUSE_STOCK_LOW",

        payload={

            "warehouse_id": p["warehouse_id"],

            "warehouse_name": p["warehouse_name"],

            "medication_id": p["medication_id"],

            "medication_name": p["medication_name"],

            "quantity": 10,

            "price_per_unit": 0
        }
    )

# ──────────────────────────────────────────────────────────────────────
# Topic: pharmacy.expiry.alerts
# Events: EXPIRY_ALERT
# urgency: EXPIRED | CRITICAL | HIGH | MEDIUM | LOW
# ──────────────────────────────────────────────────────────────────────
class ExpiryAlertConsumer(BaseConsumer):

    # Icons for urgency levels
    URGENCY_ICON = {
        "EXPIRED":  "💀",
        "CRITICAL": "🔴",
        "HIGH":     "🟠",
        "MEDIUM":   "🟡",
        "LOW":      "🟢",
    }

    def __init__(self):
        super().__init__("ExpiryAlertConsumer", "pharmacy.expiry.alerts")

    def on_expiry_alert(self, p: dict, key: str):
        icon = self.URGENCY_ICON.get(p["urgency"], "⚪")
        self.log.warning(
            f"  {icon} [{p['urgency']}] "
            f"| {p['pharm_name']} "
            f"| {p['medication_name']} "
            f"| quantity={p['quantity']} "
            f"| days left={p['days_left']} "
            f"| expiry date={p['date_expiry']}"
        )


# ──────────────────────────────────────────────────────────────────────
# Topic: pharmacy.exchange
# Events: EXCHANGE_REQUESTED | EXCHANGE_APPROVED | EXCHANGE_COMPLETED | EXCHANGE_REJECTED
# ──────────────────────────────────────────────────────────────────────
class ExchangeConsumer(BaseConsumer):

    def __init__(self):
        super().__init__("ExchangeConsumer", "pharmacy.exchange")

    def on_exchange_requested(self, p: dict, key: str):
        self.log.info(
            f"   Exchange is requested | {p['from_pharm_name']} ← {p['to_pharm_name']} "
            f"| {p['medication_name']} "
            f"| price={p['price_after_discount']:.2f} (discount {p['discount_percent']}%)"
        )

    def on_exchange_approved(self, p: dict, key: str):
        self.log.info(
            f"  Exchange is approved | request={p['request_id']} "
            f"| {p['medication_name']} "
            f"| {p['from_pharm_name']} → {p['to_pharm_name']}"
        )

    def on_exchange_completed(self, p: dict, key: str):
        self.log.info(
            f"   Exchange is completed | request={p['request_id']} "
            f"| {p['medication_name']} "
            f"| Final price={p['price_after_discount']:.2f} EGP"
        )

    def on_exchange_rejected(self, p: dict, key: str):
        self.log.warning(
            f"  Exchange is rejected | request={p['request_id']} "
            f"| {p['medication_name']} "
            f"| من {p['from_pharm_name']}"
        )

    def on_exchange_updated(self, p: dict, key: str):
        self.log.info(
            f"   Exchange is updated  | request={p['request_id']} "
            f"| status={p['status']}"
        )


# ──────────────────────────────────────────────────────────────────────
# Topic: warehouse.inventory.updates
# Events: WAREHOUSE_STOCK_UPDATED | WAREHOUSE_STOCK_LOW
# ──────────────────────────────────────────────────────────────────────
class WarehouseInventoryConsumer(BaseConsumer):

    def __init__(self):
        super().__init__("WarehouseInventoryConsumer", "warehouse.inventory.updates")

    def on_warehouse_stock_updated(self, p: dict, key: str):
        self.log.info(
            f"  warehouse stock is updated | {p['warehouse_name']} "
            f"| {p['medication_name']} "
            f"| quantity={p['quantity']:,} "
            f"| price per unit={p['price_per_unit']:.2f}"
        )

    def on_warehouse_stock_low(self, p: dict, key: str):
        self.log.warning(
            f"  warehouse stock is low | {p['warehouse_name']} "
            f"| {p['medication_name']} "
            f"| quantity={p['quantity']} ( less than 15 )"
        )



# ══════════════════════════════════════════════════════════════════════
# ❺  RUNNER
# ══════════════════════════════════════════════════════════════════════

REGISTRY = {
    "sales":     SalesConsumer,
    "orders":    OrdersConsumer,
    "inventory": PharmInventoryConsumer,
    "expiry":    ExpiryAlertConsumer,
    "exchange":  ExchangeConsumer,
    "warehouse": WarehouseInventoryConsumer,
}


def _run(name: str, cls):
    with cls() as c:
        c.consume()


def main():
    parser = argparse.ArgumentParser(
        description="Pharmacy Kafka Consumers",
        formatter_class=argparse.RawTextHelpFormatter,
    )
    parser.add_argument(
        "--topic",
        choices=list(REGISTRY.keys()) + ["all"],
        default="all",
        help=(
            "اسم الـ consumer:\n"
            + "\n".join(f"  {k}" for k in REGISTRY)
            + "\n  all  (default)"
        ),
    )
    args = parser.parse_args()

    selected = list(REGISTRY.items()) if args.topic == "all" \
                else [(args.topic, REGISTRY[args.topic])]

    print(f"\n{'═'*55}")
    print(f"   Pharmacy Kafka Consumers")
    print(f"  Topics  : {', '.join(k for k, _ in selected)}")
    print(f"  Kafka   : {KAFKA_SERVERS}")
    print(f"{'═'*55}\n")

    threads = [
        threading.Thread(
            target=_run,
            args=(name, cls),
            name=f"t-{name}",
            daemon=True,
        )
        for name, cls in selected
    ]

    for t in threads: t.start()

    try:
        for t in threads: t.join()
    except KeyboardInterrupt:
        print("\n  stopped by user.")
        sys.exit(0)


if __name__ == "__main__":
    main()