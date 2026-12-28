import json
import logging
import multiprocessing
import time

from kafka import KafkaConsumer, KafkaProducer

logger = logging.getLogger(__name__)


def deserialize_json(raw):
    """Decode a message value; malformed JSON becomes None so consumers skip it."""
    if not raw:
        return None
    try:
        return json.loads(raw.decode('utf-8'))
    except ValueError as e:
        logger.error(f"Skipping malformed Kafka message: {e}")
        return None


def start_worker(target, worker_id):
    process = multiprocessing.Process(target=target, args=(worker_id,))
    process.start()
    logger.info(f"Started worker {worker_id} (PID: {process.pid})")
    return process


def run_workers(target, num_workers, restart_delay=5):
    """Run worker processes and restart any that exit until interrupted."""
    processes = [start_worker(target, i) for i in range(num_workers)]
    try:
        while True:
            time.sleep(restart_delay)
            for i, process in enumerate(processes):
                if not process.is_alive():
                    logger.warning(f"Worker {i} exited (code {process.exitcode}), restarting")
                    process.join()
                    processes[i] = start_worker(target, i)
    except KeyboardInterrupt:
        logger.info("Main process received shutdown signal")
    finally:
        for process in processes:
            process.terminate()
            process.join()
        logger.info("All workers terminated")


class KafkaHandler:
    def __init__(self , bootstrap_server: str):
        self.bootstrap_server = bootstrap_server
        
    def create_producer(self):
        return KafkaProducer(
            bootstrap_servers=self.bootstrap_server,
            key_serializer=lambda v: str(v).encode('utf-8') if v is not None else None,
            value_serializer=lambda v : json.dumps(v).encode('utf-8')
        )
    def create_consumer(self , topic : str , group_id : str = None):
        return KafkaConsumer(
            topic,
            bootstrap_servers=self.bootstrap_server,
            auto_offset_reset='earliest',
            enable_auto_commit=False,
            # Notice new topics and partitions quickly (default is 5 minutes)
            metadata_max_age_ms=30000,
            group_id=group_id,
            value_deserializer=deserialize_json
        )
