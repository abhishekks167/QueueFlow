import concurrent.futures
import tempfile
import time
import unittest
from pathlib import Path
from app import Queue, Conflict, execute, demo, BASE_SCHEMA
import sqlite3
from contextlib import closing
from benchmark import benchmark

class QueueTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.q = Queue(Path(self.tmp.name)/"queue.db", retry_base=.05,lease_seconds=2)
    def tearDown(self):
        self.tmp.cleanup()
    def job(self, **kw):
        base={"name":"Test", "kind":"digest","payload":{"text":"abc"}}
        base.update(kw);return self.q.enqueue(base)[0]
    def test_idempotent_and_conflict(self):
        a, new=self.q.enqueue({"name":"x","kind":"digest","idempotency_key":"key"})
        b, again=self.q.enqueue({"name":"x","kind":"digest","idempotency_key":"key"})
        self.assertTrue(new);self.assertFalse(again);self.assertEqual(a["id"],b["id"])
        with self.assertRaises(Conflict):self.job(idempotency_key="key")
    def test_claim_atomic(self):
        j=self.job()
        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
            results=list(pool.map(self.q.claim,[str(i) for i in range(8)]))
        self.assertEqual(sum(x is not None for x in results),1)
    def test_priority_and_schedule(self):
        self.job(priority=2); high=self.job(priority=9); self.job(priority=10,delay_seconds=10)
        j,_=self.q.claim("worker");self.assertEqual(j["id"],high["id"])
    def test_retry_then_dead_and_redrive(self):
        j=self.job(max_attempts=2)
        claim,t=self.q.claim("w");self.assertTrue(self.q.complete(j["id"],t,error="bad"))
        time.sleep(.075)
        claim,t=self.q.claim("w");self.assertEqual(claim["attempt"],2)
        self.q.complete(j["id"],t,error="bad")
        self.assertEqual(self.q.details(j["id"])["job"]["status"],"dead")
        self.assertEqual(self.q.transition(j["id"],"redrive")["status"],"queued")
    def test_expired_lease_fences_old_worker(self):
        self.q.lease_seconds=.15
        self.q.retry_base=.01
        j=self.job()
        _,old=self.q.claim("w");time.sleep(.17)
        self.q.claim("recover")
        self.assertFalse(self.q.complete(j["id"],old,result={}))
        time.sleep(.02)
        _,new=self.q.claim("new")
        self.assertTrue(self.q.complete(j["id"],new,result={"ok":True}))
    def test_persists_and_events(self):
        j=self.job();c,t=self.q.claim("w");self.q.complete(j["id"],t,result={"x":1})
        recovered=Queue(self.q.path)
        d=recovered.details(j["id"]);self.assertEqual(d["job"]["result"],{"x":1})
        self.assertEqual([x["type"] for x in d["events"]],["queued","running","succeeded"])
    def test_cancel_and_validation(self):
        j=self.job();self.assertEqual(self.q.transition(j["id"],"cancel")["status"],"canceled")
        self.assertIsNone(self.q.claim("w"))
        with self.assertRaises(ValueError):self.job(priority=100)
        with self.assertRaises(Conflict):self.q.transition(j["id"],"cancel")
    def test_demo(self):
        self.assertEqual(len(demo(self.q)),5)
        self.assertEqual(self.q.overview()["scheduled"],1)
    def test_event_metadata_migration(self):
        old_path=Path(self.tmp.name)/"old.db"
        old_schema=BASE_SCHEMA.replace(",\n metadata TEXT NOT NULL DEFAULT '{}'", "")
        with closing(sqlite3.connect(old_path)) as db:
            db.executescript(old_schema)
        migrated=Queue(old_path)
        j,_=migrated.enqueue({"name":"Migrated","kind":"digest"})
        self.assertEqual(migrated.details(j["id"])["events"][0]["metadata"],{})
    def test_reproducible_benchmark(self):
        result=benchmark(8,3)
        self.assertEqual(result["unique_completed_jobs"],8)
        self.assertEqual(result["duplicate_completions"],0)
        self.assertEqual(result["idempotent_replays"],8)
    def test_workflows(self):
        self.assertEqual(execute({"kind":"transform","payload":{"values":[3,1]},"attempt":1})["sorted"],[1,3])
        with self.assertRaises(RuntimeError):execute({"kind":"flaky","payload":{},"attempt":1})
        self.assertEqual(execute({"kind":"flaky","payload":{},"attempt":2})["attempt"],2)
if __name__=="__main__":unittest.main()
