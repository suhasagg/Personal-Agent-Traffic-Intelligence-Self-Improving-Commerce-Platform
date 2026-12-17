"""Transactional outbox relay and Kafka -> ClickHouse projection.

Run as separate workers. Broker retries may duplicate records; ClickHouse's
ReplacingMergeTree with FINAL yields a logical deduplicated view.
"""
import json
import os
import time
from datetime import datetime, timezone
from .db import Database
from .models import Event, stamp

FIELDS = ("tenant","site","event_id","journey_id","occurred_at","actor","evidence",
          "route","stage","intent","status","latency_ms","experiment_id","variant")


def flush_once(db, send):
    """Lock a single outbox record until the broker confirms delivery."""
    with db.transaction(write=True) as tx:
        row = tx.one("""SELECT * FROM outbox WHERE published_at IS NULL
             ORDER BY created_at,tenant,site,event_id LIMIT 1"""
                     + (" FOR UPDATE SKIP LOCKED" if tx.pg else ""))
        if not row:
            return False
        envelope = json.loads(row["payload"])
        key = json.dumps([row["tenant"],row["site"],envelope["journey_id"]],separators=(",",":"))
        send(key, row["payload"])
        tx.execute("UPDATE outbox SET published_at=? WHERE tenant=? AND site=? AND event_id=?",
                   (stamp(datetime.now(timezone.utc)),row["tenant"],row["site"],row["event_id"]))
        return True


def kafka_config():
    configuration = {"bootstrap.servers":os.environ["ATI_KAFKA_BROKERS"]}
    # Broker authentication/TLS can be injected by the deployment secret manager.
    for env, key in (("ATI_KAFKA_SECURITY_PROTOCOL","security.protocol"),
                     ("ATI_KAFKA_SASL_MECHANISM","sasl.mechanism"),
                     ("ATI_KAFKA_USERNAME","sasl.username"),
                     ("ATI_KAFKA_PASSWORD","sasl.password"),
                     ("ATI_KAFKA_CA","ssl.ca.location")):
        if os.getenv(env):
            configuration[key] = os.environ[env]
    return configuration


def relay():
    from confluent_kafka import Producer
    db = Database(os.environ["ATI_DATABASE_URL"])
    db.migrate()
    producer = Producer({**kafka_config(),"enable.idempotence":True,
                         "acks":"all","message.timeout.ms":5000})
    topic = os.getenv("ATI_KAFKA_TOPIC","agent-events-v1")
    def send(key, payload):
        errors = []
        delivered = []
        def callback(err, message):
            delivered.append(True)
            if err:
                errors.append(str(err))
        producer.produce(topic,key=key,value=payload,on_delivery=callback)
        remaining = producer.flush(6)
        if remaining or errors or not delivered:
            raise RuntimeError("Broker delivery not confirmed")
    while True:
        if not flush_once(db, send):
            time.sleep(.5)


def decode_envelope(raw):
    item = json.loads(raw)
    if item.pop("schema_version",None) != 1:
        raise ValueError("Unsupported telemetry envelope")
    tenant, site = item.pop("tenant"), item.pop("site")
    event = Event.model_validate(item)
    payload = event.model_dump(mode="json")
    payload.update(tenant=tenant,site=site,occurred_at=event.occurred_at)
    return [payload[field] for field in FIELDS]


CLICKHOUSE_DDL = """CREATE TABLE IF NOT EXISTS agent_events (
  tenant String, site String, event_id UUID, journey_id UUID,
  occurred_at DateTime64(6,'UTC'), actor LowCardinality(String),
  evidence LowCardinality(String), route LowCardinality(String),
  stage LowCardinality(String), intent LowCardinality(String),
  status UInt16, latency_ms UInt32, experiment_id Nullable(String), variant Nullable(String)
) ENGINE=ReplacingMergeTree
PARTITION BY toYYYYMM(occurred_at)
ORDER BY (tenant,site,event_id)
TTL toDateTime(occurred_at) + INTERVAL 30 DAY"""


def consume():
    from confluent_kafka import Consumer
    import clickhouse_connect
    consumer = Consumer({**kafka_config(),"group.id":os.getenv("ATI_KAFKA_GROUP","ati-warehouse-v1"),
                         "enable.auto.commit":False,"auto.offset.reset":"earliest"})
    warehouse = clickhouse_connect.get_client(
        host=os.environ["ATI_CLICKHOUSE_HOST"],port=int(os.getenv("ATI_CLICKHOUSE_PORT","8123")),
        username=os.environ["ATI_CLICKHOUSE_USER"],password=os.environ["ATI_CLICKHOUSE_PASSWORD"],
        secure=os.getenv("ATI_CLICKHOUSE_TLS","false")=="true",connect_timeout=5,
        send_receive_timeout=10)
    warehouse.command(CLICKHOUSE_DDL)
    consumer.subscribe([os.getenv("ATI_KAFKA_TOPIC","agent-events-v1")])
    try:
        while True:
            message = consumer.poll(1)
            if message is None:
                continue
            if message.error():
                raise RuntimeError("Broker poll failed")
            data = decode_envelope(message.value())
            # Do not acknowledge malformed messages or failed inserts.
            warehouse.insert("agent_events",[data],column_names=list(FIELDS))
            consumer.commit(message=message,asynchronous=False)
    finally:
        consumer.close()
        warehouse.close()
