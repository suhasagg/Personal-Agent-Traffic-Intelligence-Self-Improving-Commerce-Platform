"""Portable transactional store. SQLite for local development; PostgreSQL for deployment."""
from contextlib import contextmanager
import sqlite3

SCHEMA = [
    """CREATE TABLE IF NOT EXISTS events (
      tenant TEXT NOT NULL, site TEXT NOT NULL, event_id TEXT NOT NULL,
      journey_id TEXT NOT NULL, occurred_at TEXT NOT NULL,
      actor TEXT NOT NULL, evidence TEXT NOT NULL, route TEXT NOT NULL,
      stage TEXT NOT NULL, intent TEXT NOT NULL, status INTEGER NOT NULL,
      latency_ms INTEGER NOT NULL, experiment_id TEXT, variant TEXT,
      digest TEXT NOT NULL, PRIMARY KEY (tenant, site, event_id))""",
    "CREATE INDEX IF NOT EXISTS events_time ON events(tenant, site, occurred_at)",
    "CREATE INDEX IF NOT EXISTS events_journey ON events(tenant, site, journey_id, occurred_at)",
    "CREATE INDEX IF NOT EXISTS events_experiment ON events(tenant, site, experiment_id, occurred_at)",
    """CREATE TABLE IF NOT EXISTS outbox (
      tenant TEXT NOT NULL, site TEXT NOT NULL, event_id TEXT NOT NULL,
      payload TEXT NOT NULL, created_at TEXT NOT NULL, published_at TEXT,
      PRIMARY KEY (tenant, site, event_id))""",
    "CREATE INDEX IF NOT EXISTS outbox_pending ON outbox(published_at, created_at)",
    """CREATE TABLE IF NOT EXISTS proposals (
      tenant TEXT NOT NULL, site TEXT NOT NULL, proposal_id TEXT NOT NULL,
      created_at TEXT NOT NULL, created_by TEXT NOT NULL, state TEXT NOT NULL,
      evidence TEXT NOT NULL, recommendation TEXT NOT NULL, review_by TEXT,
      approved_at TEXT, outcome TEXT,
      PRIMARY KEY (tenant, site, proposal_id))""",
    "CREATE INDEX IF NOT EXISTS proposals_time ON proposals(tenant, site, created_at)",
    """CREATE TABLE IF NOT EXISTS commerce_assessments (
      tenant TEXT NOT NULL, site TEXT NOT NULL, assessment_id TEXT NOT NULL,
      created_at TEXT NOT NULL, created_by TEXT NOT NULL, expires_at TEXT NOT NULL,
      request_digest TEXT NOT NULL, policy_digest TEXT NOT NULL, state TEXT NOT NULL,
      checks_json TEXT NOT NULL, reviewer TEXT, reviewed_at TEXT,
      PRIMARY KEY(tenant, site, assessment_id))""",
    "CREATE INDEX IF NOT EXISTS commerce_assessments_time ON commerce_assessments(tenant, site, created_at)",
    """CREATE TABLE IF NOT EXISTS commerce_audit (
      tenant TEXT NOT NULL, site TEXT NOT NULL, audit_id TEXT NOT NULL,
      assessment_id TEXT NOT NULL, actor TEXT NOT NULL, action TEXT NOT NULL,
      occurred_at TEXT NOT NULL, PRIMARY KEY(tenant, site, audit_id))""",
    """CREATE TABLE IF NOT EXISTS commerce_outcomes (
      tenant TEXT NOT NULL, site TEXT NOT NULL, observation_id TEXT NOT NULL,
      assessment_id TEXT NOT NULL, phase TEXT NOT NULL, kind TEXT NOT NULL,
      occurred_at TEXT NOT NULL, digest TEXT NOT NULL,
      PRIMARY KEY(tenant, site, observation_id),
      UNIQUE(tenant, site, assessment_id, phase))""",
    """CREATE TABLE IF NOT EXISTS commerce_report_outbox (
      tenant TEXT NOT NULL, site TEXT NOT NULL, report_day TEXT NOT NULL,
      payload TEXT NOT NULL, created_at TEXT NOT NULL, published_at TEXT,
      PRIMARY KEY(tenant,site,report_day))""",
    "CREATE INDEX IF NOT EXISTS commerce_report_pending ON commerce_report_outbox(published_at,created_at)",
    "CREATE INDEX IF NOT EXISTS commerce_outcomes_time ON commerce_outcomes(tenant, site, occurred_at)",
    """CREATE TABLE IF NOT EXISTS audit (
      tenant TEXT NOT NULL, site TEXT NOT NULL, audit_id TEXT NOT NULL,
      proposal_id TEXT NOT NULL, actor TEXT NOT NULL, action TEXT NOT NULL,
      occurred_at TEXT NOT NULL, PRIMARY KEY(tenant, site, audit_id))""",
]


class Transaction:
    def __init__(self, con, pg):
        self.con = con
        self.pg = pg

    def execute(self, sql, args=()):
        return self.con.execute(sql.replace("?", "%s") if self.pg else sql, args)

    def rows(self, sql, args=()):
        return [dict(row) for row in self.execute(sql, args).fetchall()]

    def one(self, sql, args=()):
        row = self.execute(sql, args).fetchone()
        return dict(row) if row is not None else None


class Database:
    def __init__(self, url):
        self.url = url
        self.pg = url.startswith(("postgresql://", "postgres://"))
        if not self.pg and not url.startswith("sqlite:///"):
            raise ValueError("Expected postgresql:// or sqlite:/// URL")
        if not self.pg and url.endswith(":memory:"):
            raise ValueError("Use a file-backed SQLite database")
        if not self.pg and not url[len("sqlite:///"):]:
            raise ValueError("SQLite path required")

    @contextmanager
    def transaction(self, write=False):
        if self.pg:
            import psycopg
            from psycopg.rows import dict_row
            con = psycopg.connect(self.url, row_factory=dict_row, connect_timeout=5)
        else:
            con = sqlite3.connect(self.url[len("sqlite:///"):], timeout=5)
            con.row_factory = sqlite3.Row
        try:
            if not self.pg:
                con.execute("BEGIN IMMEDIATE" if write else "BEGIN")
            else:
                if not write:
                    con.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
                con.execute("SET LOCAL statement_timeout = '10s'")
            yield Transaction(con, self.pg)
            con.commit()
        except BaseException:
            con.rollback()
            raise
        finally:
            con.close()

    def migrate(self):
        if not self.pg:
            with sqlite3.connect(self.url[len("sqlite:///"):]) as con:
                con.execute("PRAGMA journal_mode=WAL")
        with self.transaction(write=True) as tx:
            if self.pg:
                tx.execute("SELECT pg_advisory_xact_lock(416901)")
            for statement in SCHEMA:
                tx.execute(statement)
