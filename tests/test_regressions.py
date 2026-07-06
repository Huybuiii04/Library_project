import importlib.util
import sys
from pathlib import Path
from types import SimpleNamespace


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


def test_realtime_order_final_emits_once():
    sys.modules.setdefault("redis", SimpleNamespace(Redis=lambda *args, **kwargs: SimpleNamespace()))
    order_details = load_module("scripts/real-time/order_details.py", "order_details_once")

    class FakeFuture:
        def get(self, timeout=None):
            return None

    class FakeProducer:
        def __init__(self):
            self.sent = []

        def send(self, topic, key=None, value=None):
            self.sent.append((topic, key, value))
            return FakeFuture()

    class FakeRedis:
        def __init__(self):
            self.values = {}
            self.hashes = {"order_info:o1": {"customer_id": "c1", "payment_method_id": "p1", "num_products": "2"}}
            self.sets = {"ordered_products:o1": {"b1", "b2"}}

        def get(self, key):
            return self.values.get(key)

        def hgetall(self, key):
            return self.hashes.get(key, {})

        def smembers(self, key):
            return self.sets.get(key, set())

        def set(self, key, value, nx=False):
            if nx and key in self.values:
                return False
            self.values[key] = value
            return True

        def delete(self, *keys):
            for key in keys:
                self.values.pop(key, None)
                self.hashes.pop(key, None)
                self.sets.pop(key, None)

    producer = FakeProducer()
    order_details.redis_dynamic = FakeRedis()
    order_details.check_and_trigger("o1", producer)
    order_details.check_and_trigger("o1", producer)

    assert len(producer.sent) == 1
    assert producer.sent[0][0] == "order_final"
    assert producer.sent[0][1] == "o1"


def test_openlibrary_crawler_uses_proxy_env_and_fails_closed():
    source = (ROOT / "scripts" / "crawl-data" / "crawl_openlibrary.py").read_text(encoding="utf-8")
    assert "aiohttp.ClientSession(trust_env=True)" in source
    assert "raise RuntimeError(f\"Failed to fetch offset {offset}" in source
