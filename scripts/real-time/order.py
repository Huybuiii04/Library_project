

import logging
import os
from pathlib import Path

import redis
from kafka_handler import KafkaHandler, run_workers
from order_details import STATE_TTL_SECONDS, check_and_trigger

# Logging configuration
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

# Redis configuration
redis_dynamic = redis.Redis(
    host=os.getenv("REDIS_HOST", "localhost").strip(),
    port=int(str(os.getenv("REDIS_PORT", 6379)).strip()),
    db=int(str(os.getenv("REDIS_DB", 1)).strip()),
    decode_responses=True,
)


def process_message(message, producer):
    """Process order message from Kafka."""
    try:
        if message.value is None:
            return

        order_payload = message.value.get("payload", {})
        op = order_payload.get("op")

        if op == "d":
            before = order_payload.get("before") or {}
            order_id = before.get("id")
            if order_id:
                redis_dynamic.delete(f"order_info:{order_id}", f"ordered_products:{order_id}", f"order_status:{order_id}")
                logger.info(f"[ORDER_DELETED] {order_id} cache cleared")
            return

        if op not in ("c", "u", "r") or "after" not in order_payload:
            logger.warning("Invalid order message structure")
            return
        
        order_data = order_payload.get("after") or {}
        order_id = order_data.get("id")
        customer_id = order_data.get("customer_id")
        payment_method_id = order_data.get("payment_method_id")
        num_products = order_data.get("num_products")

        if not order_id or customer_id is None or num_products is None:
            logger.warning("Invalid order payload for order_id=%s", order_id)
            return
        
        redis_dynamic.hset(f"order_info:{order_id}", mapping={
            "customer_id": customer_id,
            # Nullable in MySQL; Redis cannot store None.
            "payment_method_id": "" if payment_method_id is None else payment_method_id,
            "num_products": num_products
        })
        redis_dynamic.expire(f"order_info:{order_id}", STATE_TTL_SECONDS)
        logger.info(f"[ORDER_CACHED] {order_id} - customer: {customer_id}, products: {num_products}")

        check_and_trigger(order_id, producer, redis_dynamic)
    except (AttributeError, KeyError, TypeError, ValueError) as e:
        # Bad data never succeeds on retry; skip it instead of blocking the partition.
        logger.error(f"Skipping invalid message: {e}", exc_info=True)
    except Exception as e:
        logger.error(f"Error processing message: {e}", exc_info=True)
        raise

def order_info_worker(worker_id: int):
    """Worker process to consume order messages."""
    logger.info(f"Starting order_info_worker {worker_id}")
    
    bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP", "127.0.0.1:9093,127.0.0.1:9095").split(",")
    kafka_client = KafkaHandler(bootstrap_servers)
    producer = kafka_client.create_producer()
    consumer = kafka_client.create_consumer(
        topic="mysql.project_db.orders",
        group_id="order_info_tracker"
    )

    try:
        logger.info(f"Worker {worker_id} consuming from mysql.project_db.orders")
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
    num_workers = 2
    logger.info(f"Starting {num_workers} order tracking workers...")
    run_workers(order_info_worker, num_workers)


if __name__ == "__main__":
    main()
