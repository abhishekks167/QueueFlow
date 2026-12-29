import argparse
import hashlib
import json
import math
import os
import sqlite3
import threading
import time
import uuid
from pathlib import Path
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs

ROOT = Path(__file__).resolve().parent
KINDS = {"digest", "transform", "flaky", "always_fail"}
STATES = {"queued", "running", "succeeded", "dead", "canceled"}
BASE_SCHEMA = """
CREATE TABLE IF NOT EXISTS jobs (
 id TEXT PRIMARY KEY, name TEXT NOT NULL, kind TEXT NOT NULL, payload TEXT NOT NULL,
 status TEXT NOT NULL CHECK(status IN ('queued','running','succeeded','dead','canceled')),
 priority INTEGER NOT NULL, attempt INTEGER NOT NULL, max_attempts INTEGER NOT NULL,
 created_at REAL NOT NULL, updated_at REAL NOT NULL, available_at REAL NOT NULL,
 lease_until REAL, lease_token TEXT, worker TEXT, result TEXT, error TEXT,
 idem_key TEXT UNIQUE, fingerprint TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS jobs_ready ON jobs(status,available_at,priority,created_at);
CREATE TABLE IF NOT EXISTS events (
 id INTEGER PRIMARY KEY AUTOINCREMENT, job_id TEXT NOT NULL REFERENCES jobs(id),
 timestamp REAL NOT NULL, type TEXT NOT NULL, message TEXT NOT NULL,
 metadata TEXT NOT NULL DEFAULT '{}'
);
CREATE INDEX IF NOT EXISTS events_job ON events(job_id,id);
"""
class Conflict(ValueError):
    pass

class AutoClosingConnection(sqlite3.Connection):
    def __exit__(self, exc_type, exc, tb):
        try:
            return super().__exit__(exc_type,exc,tb)
        finally:
            self.close()

class Queue:
    def __init__(self, path, lease_seconds=30, retry_base=2):
        self.path = str(path)
        self.lease_seconds = lease_seconds
        self.retry_base = retry_base
        with self.connect() as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.executescript(BASE_SCHEMA)
            # Upgrade earlier local databases without discarding event history.
            if "metadata" not in {r["name"] for r in db.execute("PRAGMA table_info(events)")}:
                db.execute("ALTER TABLE events ADD COLUMN metadata TEXT NOT NULL DEFAULT '{}'")
    def connect(self):
        db = sqlite3.connect(self.path, timeout=10, isolation_level=None,factory=AutoClosingConnection)
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA foreign_keys=ON")
        db.execute("PRAGMA busy_timeout=10000")
        return db
    def _event(self, db, job_id, kind, message, now, metadata=None):
        db.execute("INSERT INTO events(job_id,timestamp,type,message,metadata) VALUES(?,?,?,?,?)",
                   (job_id,now,kind,message,json.dumps(metadata or {},allow_nan=False)))
    @staticmethod
    def _event_row(row):
        event=dict(row)
        event["metadata"]=json.loads(event["metadata"])
        return event
    @staticmethod
    def _job(row):
        if row is None:
            return None
        d = dict(row)
        for field in ("payload","result"):
            if d[field] is not None:
                d[field] = json.loads(d[field])
        for field in ("lease_token","fingerprint"):
            d.pop(field,None)
        return d
    def enqueue(self, spec):
        if not isinstance(spec,dict):
            raise ValueError("Job must be an object")
        name, kind = spec.get("name"), spec.get("kind")
        payload = spec.get("payload", {})
        priority, max_attempts = spec.get("priority",5),spec.get("max_attempts",3)
        delay, key = spec.get("delay_seconds",0),spec.get("idempotency_key")
        if not isinstance(name,str) or not name.strip() or len(name)>100 or not isinstance(kind,str) or kind not in KINDS:
            raise ValueError("Provide a name (1–100 characters) and valid workflow kind")
        if not isinstance(payload,dict) or len(json.dumps(payload,allow_nan=False))>16000:
            raise ValueError("Payload must be an object up to 16 KB")
        if type(priority) is not int or not 1<=priority<=10 or type(max_attempts) is not int or not 1<=max_attempts<=10:
            raise ValueError("Priority and max_attempts must be integers from 1 to 10")
        if type(delay) is not int or not 0<=delay<=86400:
            raise ValueError("delay_seconds must be an integer from 0 to 86400")
        if key is not None and (not isinstance(key,str) or not key or len(key)>128):
            raise ValueError("Idempotency key must be 1–128 characters")
        fingerprint = hashlib.sha256(json.dumps([name,kind,payload,priority,max_attempts,delay],
                     sort_keys=True,separators=(",",":"),allow_nan=False).encode()).hexdigest()
        now=time.time()
        job_id=uuid.uuid4().hex
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            if key:
                old=db.execute("SELECT * FROM jobs WHERE idem_key=?",(key,)).fetchone()
                if old:
                    if old["fingerprint"]!=fingerprint:
                        raise Conflict("Idempotency key already used with a different request")
                    return self._job(old),False
            db.execute("""INSERT INTO jobs(id,name,kind,payload,status,priority,attempt,max_attempts,
                created_at,updated_at,available_at,idem_key,fingerprint)
                VALUES(?,?,?,?,'queued',?,0,?,?,?,?,?,?)""",
                (job_id,name.strip(),kind,json.dumps(payload),priority,max_attempts,now,now,now+delay,key,fingerprint))
            self._event(db,job_id,"queued","Scheduled" if delay else "Accepted into queue",now)
            return self._job(db.execute("SELECT * FROM jobs WHERE id=?",(job_id,)).fetchone()),True
    def _fail(self,db,row,message,now):
        dead=row["attempt"]>=row["max_attempts"]
        wait=min(60,self.retry_base*(2**max(0,row["attempt"]-1)))
        status="dead" if dead else "queued"
        db.execute("""UPDATE jobs SET status=?,updated_at=?,available_at=?,error=?,
            lease_until=NULL,lease_token=NULL,worker=NULL WHERE id=?""",
            (status,now,now if dead else now+wait,message,row["id"]))
        self._event(db,row["id"],"dead" if dead else "retry",
                    message if dead else f"{message}; retry in {wait:g}s",now,
                    {"decision":"dead_letter" if dead else "retry",
                     "attempt":row["attempt"],"max_attempts":row["max_attempts"],
                     "attempts_remaining":max(0,row["max_attempts"]-row["attempt"]),
                     "delay_seconds":0 if dead else wait,
                     "next_available_at":None if dead else now+wait,
                     "reason":message,
                     "policy":"attempt budget exhausted" if dead else "capped exponential backoff"})
    def claim(self,worker):
        now=time.time()
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            for row in db.execute("SELECT * FROM jobs WHERE status='running' AND lease_until<=?",(now,)).fetchall():
                self._fail(db,row,"Worker lease expired",now)
            row=db.execute("""SELECT * FROM jobs WHERE status='queued' AND available_at<=?
                ORDER BY priority DESC,available_at,created_at LIMIT 1""",(now,)).fetchone()
            if not row:
                return None
            token=uuid.uuid4().hex
            db.execute("""UPDATE jobs SET status='running',attempt=attempt+1,updated_at=?,
                lease_until=?,lease_token=?,worker=?,error=NULL WHERE id=?""",
                (now,now+self.lease_seconds,token,worker,row["id"]))
            self._event(db,row["id"],"running",f"{worker} claimed attempt {row['attempt']+1}",now)
            row=db.execute("SELECT * FROM jobs WHERE id=?",(row["id"],)).fetchone()
            return self._job(row),token
    def complete(self,job_id,token,result=None,error=None):
        now=time.time()
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            row=db.execute("SELECT * FROM jobs WHERE id=? AND status='running' AND lease_token=? AND lease_until>?",
                           (job_id,token,now)).fetchone()
            if not row:return False
            if error is not None:
                self._fail(db,row,str(error)[:500],now)
            else:
                db.execute("""UPDATE jobs SET status='succeeded',result=?,error=NULL,
                    lease_until=NULL,lease_token=NULL,worker=NULL,updated_at=? WHERE id=?""",
                    (json.dumps(result),now,job_id))
                self._event(db,job_id,"succeeded","Workflow finished",now)
            return True
    def transition(self,job_id,action):
        now=time.time()
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            row=db.execute("SELECT * FROM jobs WHERE id=?",(job_id,)).fetchone()
            if not row:raise KeyError("Job not found")
            if action=="cancel" and row["status"]=="queued":
                db.execute("UPDATE jobs SET status='canceled',updated_at=? WHERE id=?",(now,job_id))
                self._event(db,job_id,"canceled","Canceled by operator",now)
            elif action=="redrive" and row["status"]=="dead":
                db.execute("""UPDATE jobs SET status='queued',attempt=0,available_at=?,updated_at=?,
                      error=NULL,result=NULL WHERE id=?""",(now,now,job_id))
                self._event(db,job_id,"redrive","Operator returned dead letter to queue",now,
                            {"decision":"operator_redrive","previous_attempts":row["attempt"],
                             "max_attempts":row["max_attempts"],"job_id":job_id,
                             "reason":"manual replay retains original job identity and history"})
            else:raise Conflict("Action not permitted for current status")
            return self._job(db.execute("SELECT * FROM jobs WHERE id=?",(job_id,)).fetchone())
    def list_jobs(self,status=None,limit=100):
        if status and status not in STATES:raise ValueError("Invalid status")
        with self.connect() as db:
            if status:rows=db.execute("SELECT * FROM jobs WHERE status=? ORDER BY created_at DESC LIMIT ?",(status,limit))
            else:rows=db.execute("SELECT * FROM jobs ORDER BY created_at DESC LIMIT ?",(limit,))
            return [self._job(row) for row in rows]
    def details(self,job_id):
        with self.connect() as db:
            row=db.execute("SELECT * FROM jobs WHERE id=?",(job_id,)).fetchone()
            if row is None:raise KeyError("Job not found")
            events=[self._event_row(r) for r in db.execute(
                "SELECT * FROM events WHERE job_id=? ORDER BY id",(job_id,))]
            decisions=[e for e in events if e["type"] in ("retry","dead","redrive")]
            return {"job":self._job(row),"events":events,"retry_decisions":decisions,
                    "redrive_count":sum(e["type"]=="redrive" for e in events)}
    def overview(self):
        with self.connect() as db:
            counts={key:0 for key in STATES}
            for row in db.execute("SELECT status,count(*) n FROM jobs GROUP BY status"):
                counts[row["status"]]=row["n"]
            events=[self._event_row(r) for r in db.execute("""SELECT e.*,j.name FROM events e
                  JOIN jobs j ON j.id=e.job_id ORDER BY e.id DESC LIMIT 35""")]
            latency=db.execute("SELECT avg(updated_at-created_at) FROM jobs WHERE status='succeeded'").fetchone()[0]
            retries=db.execute("SELECT count(*) FROM events WHERE type='retry'").fetchone()[0]
            scheduled=db.execute("SELECT count(*) FROM jobs WHERE status='queued' AND available_at>?",(time.time(),)).fetchone()[0]
            return {"counts":counts,"events":events,"avg_completion_seconds":round(latency or 0,2),"retries":retries,"scheduled":scheduled}

def execute(job):
    # All tasks are bounded, local, deterministic and safe to retry.
    payload=job["payload"]
    time.sleep(0.35)
    if job["kind"]=="digest":
        text=str(payload.get("text","Hello QueueFlow"))
        return {"sha256":hashlib.sha256(text.encode()).hexdigest(),"characters":len(text)}
    if job["kind"]=="transform":
        values=payload.get("values",[5,2,9,3])
        if not isinstance(values,list) or len(values)>1000 or any(type(x) not in (int,float) or (type(x) is float and not math.isfinite(x)) for x in values):
            raise ValueError("values must be a numeric array")
        total=sum(values)
        if type(total) is float and not math.isfinite(total):raise ValueError("Numeric sum is outside finite range")
        return {"count":len(values),"sum":total,"sorted":sorted(values)}
    if job["kind"]=="flaky":
        if job["attempt"]<2:raise RuntimeError("Simulated transient upstream failure")
        return {"message":"Transient error recovered","attempt":job["attempt"]}
    raise RuntimeError("Simulated permanent workflow failure")

def work_loop(queue,stop,name):
    while not stop.is_set():
        try:
            claim=queue.claim(name)
            if not claim:
                stop.wait(.3)
                continue
            job,token=claim
            try:result=execute(job)
            except Exception as exc:queue.complete(job["id"],token,error=str(exc))
            else:queue.complete(job["id"],token,result=result)
        except sqlite3.Error as exc:
            print("Worker database warning:",exc,flush=True)
            stop.wait(1)

def demo(queue):
    prefix=uuid.uuid4().hex[:8]
    specs=[("Invoice pipeline","digest",{},0,4),("Sales aggregation","transform",{"values":[12,21,34,55]},0,7),
           ("Retry recovery","flaky",{},0,8),("Permanent failure","always_fail",{},0,6),
           ("Nightly report","digest",{"text":"Scheduled report"},30,3)]
    ids=[]
    for i,(name,kind,payload,delay,priority) in enumerate(specs):
        j,_=queue.enqueue({"name":name,"kind":kind,"payload":payload,"delay_seconds":delay,
                           "priority":priority,"max_attempts":2,"idempotency_key":f"demo-{prefix}-{i}"})
        ids.append(j["id"])
    return ids

def handler(queue,worker_count):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self,format,*args):pass
        def _send(self,status,body,ctype="application/json"):
            if ctype=="application/json":body=json.dumps(body).encode()
            self.send_response(status)
            self.send_header("Content-Type",ctype)
            self.send_header("Content-Length",str(len(body)))
            self.send_header("Cache-Control","no-store")
            self.send_header("X-Content-Type-Options","nosniff")
            self.end_headers()
            self.wfile.write(body)
        def _body(self):
            if self.headers.get("Content-Type","").split(";")[0]!="application/json":
                raise ValueError("Content-Type must be application/json")
            length=int(self.headers.get("Content-Length","0"))
            if not 0<=length<=65536:raise ValueError("Request too large")
            return json.loads(self.rfile.read(length) or b"{}",parse_constant=lambda x: (_ for _ in ()).throw(ValueError("Non-finite numbers are invalid JSON")))
        def do_GET(self):
            u=urlparse(self.path)
            try:
                if u.path=="/":return self._send(200,(ROOT/"index.html").read_bytes(),"text/html; charset=utf-8")
                if u.path=="/api/overview":
                    data=queue.overview();data["workers"]=worker_count
                    return self._send(200,data)
                if u.path=="/api/jobs":return self._send(200,queue.list_jobs(parse_qs(u.query).get("status",[None])[0]))
                if u.path.startswith("/api/jobs/") and len(u.path.split("/"))==4:return self._send(200,queue.details(u.path.split("/")[-1]))
                if u.path=="/api/health":return self._send(200,{"status":"ok","workers":worker_count})
                return self._send(404,{"error":"Not found"})
            except (KeyError,ValueError) as e:self._send(404 if isinstance(e,KeyError) else 400,{"error":str(e)})
        def do_POST(self):
            u=urlparse(self.path)
            try:
                body=self._body()
                # This demo deliberately binds to loopback; cross-origin browsers cannot send JSON without preflight.
                if u.path=="/api/jobs":
                    job,created=queue.enqueue(body)
                    return self._send(201 if created else 200,{"job":job,"created":created})
                if u.path=="/api/demo":return self._send(201,{"ids":demo(queue)})
                parts=u.path.split("/")
                if len(parts)==5 and parts[1:3]==["api","jobs"]:
                    return self._send(200,queue.transition(parts[3],parts[4]))
                return self._send(404,{"error":"Not found"})
            except Conflict as e:self._send(409,{"error":str(e)})
            except KeyError as e:self._send(404,{"error":str(e)})
            except (ValueError,TypeError,RecursionError) as e:self._send(400,{"error":str(e)})
    return Handler

def main():
    p=argparse.ArgumentParser(description="QueueFlow local job orchestration")
    p.add_argument("--db",default=str(ROOT/"queueflow.db"));p.add_argument("--port",type=int,default=8765)
    p.add_argument("--workers",type=int,default=2)
    args=p.parse_args()
    if not 1<=args.workers<=16:p.error("workers must be 1–16")
    q=Queue(args.db);stop=threading.Event()
    threads=[threading.Thread(target=work_loop,args=(q,stop,f"worker-{i+1:02}"),daemon=True) for i in range(args.workers)]
    for t in threads:t.start()
    server=ThreadingHTTPServer(("127.0.0.1",args.port),handler(q,args.workers))
    print(f"QueueFlow running at http://127.0.0.1:{args.port} with {args.workers} workers",flush=True)
    try:server.serve_forever()
    except KeyboardInterrupt:pass
    finally:
        server.server_close();stop.set()
        for t in threads:t.join(timeout=2)
if __name__=="__main__":main()
