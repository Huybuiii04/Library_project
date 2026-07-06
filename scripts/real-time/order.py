

import logging
import multiprocessing
import os
from pathlib import Path

import redis
from kafka_handler import KafkaHandler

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
    host=os.getenv("REDIS_HOST", "localhost"),
    port=int(os.getenv("REDIS_PORT", 6379)),
    db=int(os.getenv("REDIS_DB", 1)),
    decode_responses=True,
)


def check_and_trigger(order_id, producer):
    """Check if order is complete and trigger processing."""
    if redis_dynamic.get(f"order_status:{order_id}") == "completed":
        return
         
    order_info = redis_dynamic.hgetall(f"order_info:{order_id}")
    if not order_info:
        logger.debug(f"[ORDER_INFO_MISSING] {order_id} waiting for order_info in Redis")
        return
    
    num_products = int(order_info.get("num_products", 0))
    current_products = redis_dynamic.smembers(f"ordered_products:{order_id}")
    
    if len(current_products) == num_products:
        logger.info(f"[ORDER_COMPLETE] {order_id} with {num_products} products")
        producer.send("order_final", key=order_id, value={
            "order_id": order_id,
            "customer_id": order_info["customer_id"],
            "payment_method_id": order_info["payment_method_id"],
            "product_ids": list(current_products),
        }).get(timeout=10)
    
        redis_dynamic.set(f"order_status:{order_id}", "completed")
        
        redis_dynamic.delete(f"order_info:{order_id}")
        redis_dynamic.delete(f"ordered_products:{order_id}")
    else:
        logger.debug(f"[PRODUCTS_INCOMPLETE] {order_id} (current={len(current_products)}, expected={num_products})")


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
            logger.warning(f"Invalid message structure: {message.value}")
            return
        
        order_data = order_payload.get("after") or {}
        order_id = order_data.get("id")
        customer_id = order_data.get("customer_id")
        payment_method_id = order_data.get("payment_method_id")
        num_products = order_data.get("num_products")

        if not order_id or customer_id is None or payment_method_id is None or num_products is None:
            logger.warning(f"Invalid order payload: {order_data}")
            return
        
        if redis_dynamic.get(f"order_status:{order_id}") == "completed":
            return
        
        redis_dynamic.hset(f"order_info:{order_id}", mapping={
            "customer_id": customer_id,
            "payment_method_id": payment_method_id,
            "num_products": num_products
        })
        redis_dynamic.expire(f"order_info:{order_id}", 120)  # 2 minutes TTL
        logger.info(f"[ORDER_CACHED] {order_id} - customer: {customer_id}, products: {num_products}")
        
        # Note: do NOT call check_and_trigger here to avoid duplicates
        # Triggering will be done by order_details.py only
    except Exception as e:
        logger.error(f"Error processing message: {e}", exc_info=True)

def order_info_worker(worker_id: int):
    """Worker process to consume order messages."""
    logger.info(f"Starting order_info_worker {worker_id}")
    
    bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP", "localhost:9093,localhost:9095").split(",")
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
    processes = []

    logger.info(f"Starting {num_workers} order tracking workers...")
    
    for i in range(num_workers):
        p = multiprocessing.Process(target=order_info_worker, args=(i,))
        p.start()
        processes.append(p)
        logger.info(f"Started worker {i} (PID: {p.pid})")

    try:
        for p in processes:
            p.join()
    except KeyboardInterrupt:
        logger.info("Main process received shutdown signal")
        for p in processes:
            p.terminate()
            p.join()
        logger.info("All workers terminated")

        
if __name__ == "__main__":
    main()
