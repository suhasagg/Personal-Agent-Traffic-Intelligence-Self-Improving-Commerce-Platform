"""Fixed-window, minimized commerce report snapshots through Kafka and ClickHouse."""
import json
import os
import time
from datetime import date,datetime,time as midnight,timedelta,timezone
from typing import Annotated,Literal
from pydantic import BaseModel,ConfigDict,Field,model_validator
from .commerce import safety_report
from .config import Principal
from .db import Database
from .models import Window,stamp
from .stream import kafka_config

REPORT_IDS=(
 "assessments","agent_verified","merchant_verified","customer_consent","exact_quote_approved",
 "intent_matched","content_review_clear","currency_allowed","order_budget","category_allowed",
 "one_time_purchase","fresh_evidence","blocked","pending_review","reviewed","rejected","expired",
 "policy_changed","outcome_coverage","payment_completed","payment_declined","payment_error",
 "refunded","cancelled","audit_coverage","provider_evidence_verified","merchant_registry_approved",
 "opa_policy_allowed"
)
Label=Annotated[str,Field(pattern=r"^[a-zA-Z0-9_-]{1,64}$")]
Count=Annotated[int,Field(strict=True,ge=0,le=25000)]
class Metric(BaseModel):
    model_config=ConfigDict(extra="forbid")
    id:Label
    count:Count|None
    denominator:Count|None
    @model_validator(mode="after")
    def valid(self):
        if self.id not in REPORT_IDS:raise ValueError("unknown report")
        if self.denominator is not None and self.denominator<5:raise ValueError("sparse denominator")
        if self.count is not None:
            if self.denominator is None or self.count>self.denominator:raise ValueError("invalid count")
            if 0<self.count<5 or 0<self.denominator-self.count<5:raise ValueError("sparse count")
        return self

class Snapshot(BaseModel):
    model_config=ConfigDict(extra="forbid")
    schema_version:Literal[1]=1
    tenant:Label
    site:Label
    report_day:date
    reports:Annotated[list[Metric],Field(min_length=1,max_length=28)]
    @model_validator(mode="after")
    def distinct(self):
        if len({r.id for r in self.reports})!=len(self.reports):raise ValueError("duplicate report")
        return self

def enqueue_day(db,tenant,site,day,now=None):
    now=now or datetime.now(timezone.utc)
    start=datetime.combine(day,midnight.min,tzinfo=timezone.utc)
    end=start+timedelta(days=1)
    if not timedelta(days=1)<=now-end<=timedelta(days=29):
        raise ValueError("export only complete UTC days aged 1-29 days")
    with db.transaction() as tx:
        if tx.one("SELECT report_day FROM commerce_report_outbox WHERE tenant=? AND site=? AND report_day=?",(tenant,site,day.isoformat())):return False
    r=safety_report(db,Principal(tenant,site,"snapshot-export","analyst"),Window(start=start,end=end),now)
    if r["status"]!="ok":return False
    metrics=[Metric(id=m["id"],count=m["count"],denominator=m["denominator"]) for m in r["reports"]]
    snapshot=Snapshot(tenant=tenant,site=site,report_day=day,reports=metrics)
    with db.transaction(write=True) as tx:
        return bool(tx.execute("INSERT INTO commerce_report_outbox VALUES (?,?,?,?,?,NULL) ON CONFLICT DO NOTHING",
                    (tenant,site,day.isoformat(),snapshot.model_dump_json(),stamp(now))).rowcount)

def flush_commerce_once(db,send):
    with db.transaction(write=True) as tx:
        row=tx.one("SELECT * FROM commerce_report_outbox WHERE published_at IS NULL ORDER BY created_at,tenant,site,report_day LIMIT 1"+(" FOR UPDATE SKIP LOCKED" if tx.pg else ""))
        if not row:return False
        send(json.dumps([row["tenant"],row["site"],row["report_day"]]),row["payload"])
        tx.execute("UPDATE commerce_report_outbox SET published_at=? WHERE tenant=? AND site=? AND report_day=?",
            (stamp(datetime.now(timezone.utc)),row["tenant"],row["site"],row["report_day"]))
        return True

DDL="""CREATE TABLE IF NOT EXISTS commerce_safety_daily (
    tenant String,site String,report_day Date,report_id LowCardinality(String),
    count Nullable(UInt32),denominator Nullable(UInt32)
) ENGINE=ReplacingMergeTree ORDER BY (tenant,site,report_day,report_id)
PARTITION BY toYYYYMM(report_day) TTL report_day + INTERVAL 30 DAY"""
COLUMNS=["tenant","site","report_day","report_id","count","denominator"]

def decode_snapshot(raw):
    if len(raw)>16384:raise ValueError("snapshot too large")
    s=Snapshot.model_validate_json(raw)
    return [[s.tenant,s.site,s.report_day,m.id,m.count,m.denominator] for m in s.reports]

def relay_commerce():
    from confluent_kafka import Producer
    db=Database(os.environ["ATI_DATABASE_URL"]);db.migrate()
    producer=Producer({**kafka_config(),"enable.idempotence":True,"acks":"all","message.timeout.ms":5000})
    topic=os.getenv("ATI_COMMERCE_KAFKA_TOPIC","commerce-safety-v1")
    def send(key,payload):
        delivered=[]
        producer.produce(topic,key=key,value=payload,on_delivery=lambda error,msg:delivered.append(error))
        if producer.flush(6) or delivered!=[None]:raise RuntimeError("Commerce delivery failed")
    while True:
        if not flush_commerce_once(db,send):time.sleep(.5)

def consume_commerce():
    from confluent_kafka import Consumer
    import clickhouse_connect
    consumer=Consumer({**kafka_config(),"group.id":os.getenv("ATI_COMMERCE_KAFKA_GROUP","ati-commerce-warehouse-v1"),
                      "enable.auto.commit":False,"auto.offset.reset":"earliest"})
    warehouse=clickhouse_connect.get_client(host=os.environ["ATI_CLICKHOUSE_HOST"],
        port=int(os.getenv("ATI_CLICKHOUSE_PORT","8123")),username=os.environ["ATI_CLICKHOUSE_USER"],
        password=os.environ["ATI_CLICKHOUSE_PASSWORD"],secure=os.getenv("ATI_CLICKHOUSE_TLS","false")=="true",
        connect_timeout=5,send_receive_timeout=10)
    try:
        warehouse.command(DDL)
        consumer.subscribe([os.getenv("ATI_COMMERCE_KAFKA_TOPIC","commerce-safety-v1")])
        while True:
            msg=consumer.poll(1)
            if msg is None:continue
            if msg.error():raise RuntimeError("Commerce broker poll failed")
            warehouse.insert("commerce_safety_daily",decode_snapshot(msg.value()),column_names=COLUMNS)
            consumer.commit(message=msg,asynchronous=False)
    finally:
        consumer.close();warehouse.close()
