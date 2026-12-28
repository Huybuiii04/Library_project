import importlib.util
import asyncio
import contextlib
import os
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest


ROOT = Path(__file__).resolve().parents[1]


def load_module(path, name):
    sys.path.insert(0, str((ROOT / path).parent))
    spec = importlib.util.spec_from_file_location(name, ROOT / path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_silver_layer_preserves_source_quantity():
    source = (ROOT / "scripts" / "batch" / "silver_layer.py").read_text(encoding="utf-8")
    assert '.withColumn("quantity", lit(1))  # Default quantity if not exists' not in source
    assert 'coalesce(col("quantity"), lit(1))' in source


def test_gold_layer_uses_subtotal_for_amounts():
    source = (ROOT / "scripts" / "batch" / "gold_layer.py").read_text(encoding="utf-8")
    assert '.withColumn("total_amount", lit(0.0))' not in source
    assert 'spark_sum("subtotal").alias("total_amount")' in source


def test_realtime_tombstone_is_ignored():
    sys.modules.setdefault("redis", SimpleNamespace(Redis=lambda *args, **kwargs: SimpleNamespace()))
    order_details = load_module("scripts/real-time/order_details.py", "order_details")
    order_details.process_message(SimpleNamespace(value=None), producer=SimpleNamespace())


class FakeRedis:
    def __init__(self):
        self.values = {}
        self.hashes = {}
        self.ttls = {}

    def get(self, key):
        return self.values.get(key)

    def set(self, key, value, ex=None):
        self.values[key] = value
        self.ttls[key] = ex

    def hgetall(self, key):
        return dict(self.hashes.get(key, {}))

    def hset(self, key, mapping):
        assert None not in mapping.values()
        self.hashes.setdefault(key, {}).update({str(k): str(v) for k, v in mapping.items()})

    def hdel(self, key, field):
        self.hashes.get(key, {}).pop(str(field), None)

    def expire(self, key, seconds):
        self.ttls[key] = seconds

    def delete(self, *keys):
        for key in keys:
            self.values.pop(key, None)
            self.hashes.pop(key, None)

    def lock(self, name, timeout, blocking_timeout):
        return contextlib.nullcontext()


class RealtimeFlow:
    """Feed CDC events through both consumers and collect order_final payloads."""

    def __init__(self):
        sys.modules.setdefault("redis", SimpleNamespace(Redis=lambda *args, **kwargs: SimpleNamespace()))
        self.details_module = load_module("scripts/real-time/order_details.py", "order_details")
        self.order_module = load_module("scripts/real-time/order.py", "order")
        self.redis = FakeRedis()
        self.details_module.redis_dynamic = self.order_module.redis_dynamic = self.redis
        self.sent = []
        self.producer = SimpleNamespace(send=self._send)

    def _send(self, topic, key=None, value=None):
        assert topic == "order_final" and key == value["order_id"]
        self.sent.append(value)
        return SimpleNamespace(get=lambda timeout=None: None)

    def order(self, op="c", **changes):
        row = {"id": "o1", "customer_id": 1, "payment_method_id": 2, "num_products": 1, **changes}
        self.order_module.process_message(self._message(op, row), self.producer)

    def detail(self, detail_id, product_id, op="c"):
        row = {"id": detail_id, "order_id": "o1", "product_id": product_id}
        self.details_module.process_message(self._message(op, row), self.producer)

    @staticmethod
    def _message(op, row):
        return SimpleNamespace(value={"payload": {"op": op, "before" if op == "d" else "after": row}})


def test_realtime_order_final_emits_once():
    flow = RealtimeFlow()
    for _ in range(2):  # the second round is a Kafka redelivery
        flow.order(num_products=2)
        flow.detail(1, 11)
        flow.detail(2, 12)
    assert flow.sent == [{"order_id": "o1", "customer_id": "1", "payment_method_id": "2", "product_ids": ["11", "12"]}]


def test_realtime_detail_before_order_still_emits_final():
    flow = RealtimeFlow()
    flow.detail(1, 11)
    assert flow.sent == []
    flow.order()
    assert [value["product_ids"] for value in flow.sent] == [["11"]]


def test_realtime_order_without_payment_method_is_emitted():
    flow = RealtimeFlow()
    flow.order(payment_method_id=None)
    flow.detail(1, 11)
    assert [value["payment_method_id"] for value in flow.sent] == [None]


def test_realtime_edited_order_is_emitted_again():
    flow = RealtimeFlow()
    flow.order()
    flow.detail(1, 11)
    flow.order(op="u", payment_method_id=5)
    flow.detail(1, 99, op="u")
    assert [(value["payment_method_id"], value["product_ids"]) for value in flow.sent] == [
        ("2", ["11"]), ("5", ["11"]), ("5", ["99"]),
    ]


def test_realtime_removed_line_and_repeated_product():
    flow = RealtimeFlow()
    flow.order(num_products=2)
    flow.detail(1, 11)
    flow.detail(2, 11)
    assert len(flow.sent) == 1
    flow.detail(3, 12)
    assert len(flow.sent) == 1
    flow.detail(2, 11, op="d")
    assert flow.sent[-1]["product_ids"] == ["11", "12"]


def test_realtime_state_outlives_kafka_retention():
    flow = RealtimeFlow()
    flow.order()
    flow.detail(1, 11)
    assert set(flow.redis.ttls) == {"order_info:o1", "ordered_products:o1", "order_status:o1"}
    assert min(flow.redis.ttls.values()) > 7 * 24 * 60 * 60


def test_openlibrary_crawler_uses_proxy_env_and_fails_closed():
    source = (ROOT / "scripts" / "crawl-data" / "crawl_openlibrary.py").read_text(encoding="utf-8")
    assert "aiohttp.ClientSession(trust_env=True)" in source
    assert "raise RuntimeError(f\"Failed to fetch offset {offset}" in source


def test_openlibrary_checkpoint_not_saved_when_insert_fails():
    os.environ.setdefault("MYSQL_USER", "test")
    os.environ.setdefault("MYSQL_PASSWORD", "test")
    sys.modules.pop("checkpoint", None)
    sys.modules.pop("db_helper", None)
    crawler = load_module("scripts/crawl-data/crawl_openlibrary.py", "crawl_openlibrary_checkpoint")

    saved_offsets = []
    crawler.TOTAL_RECORDS = 100
    crawler.LIMIT = 100
    crawler.CONCURRENCY = 1
    crawler.MAX_BATCH_SIZE = 1
    crawler.create_books_table = lambda: None
    crawler.load_checkpoint = lambda: 0
    crawler.get_books_count = lambda: 0
    crawler.save_checkpoint = saved_offsets.append
    async def fake_fetch_books(session, offset):
        return [{"key": "/works/w1", "title": "Book"}]

    crawler.fetch_books = fake_fetch_books

    def fail_insert(_books):
        raise RuntimeError("insert failed")

    crawler.bulk_insert_books = fail_insert

    class FakeSession:
        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return False

    crawler.aiohttp.ClientSession = lambda trust_env=True: FakeSession()

    try:
        asyncio.run(crawler.crawl_async())
    except RuntimeError as exc:
        assert str(exc) == "insert failed"
    else:
        raise AssertionError("crawl_async should fail when insert fails")

    assert saved_offsets == []


def test_openlibrary_checkpoint_waits_for_final_buffer_insert():
    os.environ.setdefault("MYSQL_USER", "test")
    os.environ.setdefault("MYSQL_PASSWORD", "test")
    sys.modules.pop("checkpoint", None)
    sys.modules.pop("db_helper", None)
    crawler = load_module("scripts/crawl-data/crawl_openlibrary.py", "crawl_openlibrary_checkpoint_success")

    saved_offsets = []
    crawler.TOTAL_RECORDS = 100
    crawler.LIMIT = 100
    crawler.CONCURRENCY = 1
    crawler.MAX_BATCH_SIZE = 999
    crawler.create_books_table = lambda: None
    crawler.load_checkpoint = lambda: 0
    crawler.get_books_count = lambda: 1
    crawler.save_checkpoint = saved_offsets.append

    async def fake_fetch_books(session, offset):
        return [{"key": "/works/w1", "title": "Book"}]

    crawler.fetch_books = fake_fetch_books
    crawler.bulk_insert_books = lambda books: len(books)

    class FakeSession:
        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return False

    crawler.aiohttp.ClientSession = lambda trust_env=True: FakeSession()

    asyncio.run(crawler.crawl_async())

    assert saved_offsets == [0]


def test_silver_order_details_dedupes_by_source_id():
    source = (ROOT / "scripts" / "batch" / "silver_layer.py").read_text(encoding="utf-8")
    assert 'Window.partitionBy("id")' in source
    assert 'Window.partitionBy("order_id", "product_id")' not in source


def load_crawler(name):
    os.environ.setdefault("MYSQL_USER", "test")
    os.environ.setdefault("MYSQL_PASSWORD", "test")
    sys.modules.pop("checkpoint", None)
    sys.modules.pop("db_helper", None)
    return load_module("scripts/crawl-data/crawl_openlibrary.py", name)


def test_openlibrary_completed_crawl_restarts_from_zero():
    crawler = load_crawler("crawl_openlibrary_restart")
    state = {"checkpoint": 0}
    fetched = []

    async def fake_fetch_books(session, offset):
        fetched.append(offset)
        return [{"key": f"/works/w{offset}", "title": "Book"}]

    crawler.TOTAL_RECORDS = 1000
    crawler.fetch_books = fake_fetch_books
    crawler.create_books_table = lambda: None
    crawler.get_books_count = lambda: 0
    crawler.bulk_insert_books = len
    crawler.load_checkpoint = lambda: state["checkpoint"]
    crawler.save_checkpoint = lambda offset: state.update(checkpoint=offset)

    asyncio.run(crawler.crawl_async())
    first_run = list(fetched)
    fetched.clear()
    asyncio.run(crawler.crawl_async())

    assert first_run == list(range(0, 1000, 100))
    assert fetched == first_run


def test_openlibrary_concurrent_requests_are_spaced():
    crawler = load_crawler("crawl_openlibrary_rate")
    crawler.REQUEST_DELAY = 0.1
    request_times = []

    class FakeResponse:
        status = 200

        async def __aenter__(self):
            request_times.append(asyncio.get_running_loop().time())
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return False

        async def json(self):
            return {"docs": [{"key": "/works/w1"}]}

    session = SimpleNamespace(get=lambda *args, **kwargs: FakeResponse())

    async def fetch_all():
        await asyncio.gather(*[crawler.fetch_books(session, i) for i in range(4)])

    asyncio.run(fetch_all())
    gaps = [b - a for a, b in zip(request_times, request_times[1:])]
    assert len(gaps) == 3
    assert min(gaps) > 0.05


def test_generate_orders_stops_after_repeated_failures(monkeypatch):
    monkeypatch.setenv("MYSQL_USER", "test")
    monkeypatch.setenv("MYSQL_PASSWORD", "test")
    monkeypatch.setenv("MAX_ORDERS", "5")
    monkeypatch.setenv("ORDER_SLEEP_SECONDS", "0")
    generator = load_module("scripts/database/generate_orders.py", "generate_orders_failures")
    attempts = []

    def fail(*args):
        attempts.append(args)
        raise RuntimeError("foreign key fails")

    @contextlib.contextmanager
    def fake_conn_cursor():
        yield SimpleNamespace(rollback=lambda: None), SimpleNamespace()

    monkeypatch.setattr(generator, "get_conn_cursor", fake_conn_cursor)
    monkeypatch.setattr(generator, "get_books", lambda cursor: [{"id": 1, "unit_price": 1}])
    monkeypatch.setattr(generator, "create_order", fail)

    with pytest.raises(RuntimeError, match="consecutive insert failures"):
        generator.main()
    assert len(attempts) == generator.MAX_CONSECUTIVE_FAILURES


def test_load_file_upserts_and_detects_line_endings(tmp_path, monkeypatch):
    monkeypatch.setenv("MYSQL_USER", "test")
    monkeypatch.setenv("MYSQL_PASSWORD", "test")
    loader = load_module("scripts/database/load_file.py", "load_file_upsert")
    for ending, escaped in ((b"\r\n", "\\r\\n"), (b"\n", "\\n")):
        csv_path = tmp_path / "payment.csv"
        csv_path.write_bytes(b"id,bank" + ending + b"1,null" + ending)
        statements = []
        loader.load_data_to_table(
            SimpleNamespace(execute=statements.append), "payment_method", str(csv_path), ["id", "bank"], nullable=("bank",)
        )
        sql = "\n".join(statements)
        assert f"LINES TERMINATED BY '{escaped}'" in sql
        assert "ON DUPLICATE KEY UPDATE" in sql
        assert "REPLACE" not in sql


def test_realtime_invalid_messages_are_skipped():
    sys.modules.setdefault("redis", SimpleNamespace(Redis=lambda *args, **kwargs: SimpleNamespace()))
    kafka_handler = load_module("scripts/real-time/kafka_handler.py", "kafka_handler_skip")
    order_details = load_module("scripts/real-time/order_details.py", "order_details_skip")

    assert kafka_handler.deserialize_json(b"{broken") is None
    assert kafka_handler.deserialize_json(b'{"a": 1}') == {"a": 1}
    order_details.process_message(SimpleNamespace(value=["not", "a", "dict"]), producer=None)


def test_realtime_infrastructure_errors_are_not_skipped():
    sys.modules.setdefault("redis", SimpleNamespace(Redis=lambda *args, **kwargs: SimpleNamespace()))
    order_details = load_module("scripts/real-time/order_details.py", "order_details_infra")

    def fail(*args, **kwargs):
        raise ConnectionError("redis down")

    order_details.redis_dynamic = SimpleNamespace(hset=fail)
    message = SimpleNamespace(value={"payload": {"op": "c", "after": {"id": 1, "order_id": "o1", "product_id": 1}}})
    with pytest.raises(ConnectionError):
        order_details.process_message(message, producer=None)


def test_realtime_dead_worker_is_restarted(monkeypatch):
    kafka_handler = load_module("scripts/real-time/kafka_handler.py", "kafka_handler_restart")
    started = []

    class FakeProcess:
        pid = exitcode = 1

        def __init__(self, target, args):
            self.alive = len(started) > 0
            started.append(args[0])

        def start(self):
            pass

        def join(self):
            pass

        def terminate(self):
            pass

        def is_alive(self):
            return self.alive

    ticks = []

    def fake_sleep(seconds):
        ticks.append(seconds)
        if len(ticks) == 3:
            raise KeyboardInterrupt

    monkeypatch.setattr(kafka_handler, "multiprocessing", SimpleNamespace(Process=FakeProcess))
    monkeypatch.setattr(kafka_handler, "time", SimpleNamespace(sleep=fake_sleep))
    kafka_handler.run_workers(lambda worker_id: None, 2)
    assert started == [0, 1, 0]


def test_openlibrary_empty_page_is_retried():
    crawler = load_crawler("crawl_openlibrary_empty_page")
    crawler.REQUEST_DELAY = 0
    pages = [{"numFound": 1000, "docs": []}, {"numFound": 1000, "docs": [{"key": "/works/w1"}]}]

    class FakeResponse:
        status = 200

        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return False

        async def json(self):
            return pages.pop(0)

    async def no_sleep(seconds):
        pass

    real_asyncio = crawler.asyncio
    crawler.asyncio = SimpleNamespace(
        sleep=no_sleep, get_running_loop=asyncio.get_running_loop, TimeoutError=asyncio.TimeoutError
    )
    try:
        session = SimpleNamespace(get=lambda *args, **kwargs: FakeResponse())
        docs = asyncio.run(crawler.fetch_books(session, 100))
        assert docs == [{"key": "/works/w1"}]

        pages.append({"numFound": 100, "docs": []})
        assert asyncio.run(crawler.fetch_books(session, 100)) == []
    finally:
        crawler.asyncio = real_asyncio


def test_thu_ci():
    assert 1 == 2