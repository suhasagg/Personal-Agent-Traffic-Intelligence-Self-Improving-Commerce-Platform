"""Opt-in integration test against a dedicated test database."""
import os
import unittest
from datetime import datetime, timezone
from uuid import uuid4
from agent_traffic.db import Database
from agent_traffic.config import Principal
from agent_traffic.models import Event
from agent_traffic.ingest import ingest
from agent_traffic.stream import flush_once

@unittest.skipUnless(os.getenv("ATI_TEST_POSTGRES_URL"),"PostgreSQL integration URL not set")
class PostgresIntegration(unittest.TestCase):
    def test_postgres_transaction_and_outbox(self):
        db=Database(os.environ["ATI_TEST_POSTGRES_URL"])
        db.migrate()
        scope=Principal("test_"+uuid4().hex,"test","test","ingest")
        e=Event(event_id=uuid4(),journey_id=uuid4(),occurred_at=datetime.now(timezone.utc),
                route="checkout",actor="personal_agent",evidence="declared",stage="checkout",
                status=200,latency_ms=1,consent="permitted")
        try:
            self.assertEqual(ingest(db,scope,[e],True)["accepted"],1)
            self.assertEqual(ingest(db,scope,[e],True)["duplicates"],1)
            sent=[]
            # Dedicated empty test DB; relay is shared infrastructure.
            self.assertTrue(flush_once(db,lambda k,p:sent.append(p)))
            self.assertIn(str(e.event_id),sent[0])
        finally:
            with db.transaction(write=True) as tx:
                tx.execute("DELETE FROM outbox WHERE tenant=?",(scope.tenant,))
                tx.execute("DELETE FROM events WHERE tenant=?",(scope.tenant,))

if __name__=="__main__":
    unittest.main()
