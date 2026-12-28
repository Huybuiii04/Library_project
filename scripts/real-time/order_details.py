

import hashlib
import json
import logging
import os
from pathlib import Path

import redis
from kafka_handler import KafkaHandler, run_workers

# Logging Configuration
BASE_DIR = Path(__file__).resolve().parent.parent.parent
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(module)s - %(message)s",
    handlers=[
        logging.FileHandler(BASE_DIR / "logs" / "real-time.log"),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

# Outlives Kafka retention (7 days by default), so consumer lag, late updates and
# replays still find the order state.
STATE_TTL_SECONDS = int(os.getenv("ORDER_STATE_TTL_SECONDS", 8 * 24 * 60 * 60))

# Redis Configuration
redis_dynamic = redis.Redis(
    host=os.getenv("REDIS_HOST", "localhost").strip(),
    port=int(str(os.getenv("REDIS_PORT", 6379)).strip()),
    db=int(str(os.getenv("REDIS_DB", 1)).strip()),
    decode_responses=True,
)


def build_final_order(order_id, redis_state):
    """Return the order_final payload, or None while the order is incomplete."""
    order_info = redis_state.hgetall(f"order_info:{order_id}")
    if not order_info:
        logger.debug(f"[ORDER_INFO_MISSING] {order_id} waiting for order_info in Redis")
        return None

    num_products = int(order_info.get("num_products", 0))
    lines = redis_state.hgetall(f"ordered_products:{order_id}")
    if len(lines) != num_products:
        logger.debug(f"[PRODUCTS_INCOMPLETE] {order_id} (current={len(lines)}, expected={num_products})")
        return None

    return {
        "order_id": order_id,
        "customer_id": order_info["customer_id"],
        "payment_method_id": order_info["payment_method_id"] or None,
        "product_ids": sorted(set(lines.values())),
    }


def check_and_trigger(order_id, producer, redis_client=None):
    """Emit a complete order once, and again only when its content changes."""
    redis_state = redis_client or redis_dynamic

    if build_final_order(order_id, redis_state) is None:
        return

    # Read again under the lock: the orders and order_details workers can both
    # reach this point, and the last one must emit the latest state.
    with redis_state.lock(f"order_lock:{order_id}", timeout=120, blocking_timeout=60):
        payload = build_final_order(order_id, redis_state)
        if payload is None:
            return

        digest = hashlib.sha1(json.dumps(payload, sort_keys=True).encode("utf-8")).hexdigest()
        status_key = f"order_status:{order_id}"
        completed = f"completed:{digest}"
        if redis_state.get(status_key) == completed:
            return

        logger.info(f"[ORDER_COMPLETE] {order_id} with {len(payload['product_ids'])} products")
        producer.send("order_final", key=order_id, value=payload).get(timeout=10)
        redis_state.set(status_key, completed, ex=STATE_TTL_SECONDS)


def process_message(message, producer):
    """Process order detail message from Kafka."""
    try:
        if message.value is None:
            return

        order_detail_payload = message.value.get("payload", {})
        op = order_detail_payload.get("op")

        if op == "d":
            before = order_detail_payload.get("before") or {}
            order_id = before.get("order_id")
            detail_id = before.get("id")
            if order_id and detail_id is not None:
                redis_dynamic.hdel(f"ordered_products:{order_id}", detail_id)
                logger.info(f"[PRODUCT_REMOVED] Order {order_id} - Detail {detail_id}")
                check_and_trigger(order_id, producer)
            return

        if op not in ("c", "u", "r") or "after" not in order_detail_payload:
            logger.warning("Invalid order detail message structure")
            return

        order_detail_data = order_detail_payload.get("after") or {}
        order_id = order_detail_data.get("order_id")
        product_id = order_detail_data.get("product_id")
        detail_id = order_detail_data.get("id")

        if not order_id or product_id is None or detail_id is None:
            logger.warning("Invalid order detail payload for order_id=%s", order_id)
            return

        # Keyed by row id: updates replace the old product, and two rows with the
        # same product still count as two.
        redis_dynamic.hset(f"ordered_products:{order_id}", mapping={detail_id: product_id})
        redis_dynamic.expire(f"ordered_products:{order_id}", STATE_TTL_SECONDS)
        
        logger.info(f"[PRODUCT_ADDED] Order {order_id} - Product {product_id}")
        
        check_and_trigger(order_id, producer)
        
    except (AttributeError, KeyError, TypeError, ValueError) as e:
        # Bad data never succeeds on retry; skip it instead of blocking the partition.
        logger.error(f"Skipping invalid message: {e}", exc_info=True)
    except Exception as e:
        logger.error(f"Error processing message: {e}", exc_info=True)
        raise


def ordered_products_worker(worker_id: int):
    """Worker process to consume order detail messages."""
    logger.info(f"Starting ordered_products_worker {worker_id}")
    
    bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP", "127.0.0.1:9093,127.0.0.1:9095").split(",")
    kafka_client = KafkaHandler(bootstrap_servers)
    producer = kafka_client.create_producer()
    consumer = kafka_client.create_consumer(
        topic="mysql.project_db.order_details",
        group_id="order_products_tracker"
    )

    try:
        logger.info(f"Worker {worker_id} consuming from mysql.project_db.order_details")
        while True:
            message_pack = consumer.poll(timeout_ms=1000)
            for _, messages in message_pack.items():
                for message in messages:
                    process_message(message, producer)
            if message_pack:
                consumer.commit()
    except KeyboardInterrupt:
        logger.info(f"Worker {worker_id} received shutdown signal")
    except Exception as e:
        logger.error(f"Worker {worker_id} error: {e}", exc_info=True)
    finally:
        producer.flush()
        producer.close()
        consumer.close()
        logger.info(f"Worker {worker_id} closed")


def main():
    """Start multiple worker processes."""
    num_workers = 3
    logger.info(f"Starting {num_workers} order detail tracking workers...")
    run_workers(ordered_products_worker, num_workers)


if __name__ == "__main__":
    main()
