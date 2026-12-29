"""End-to-end HTTP tests with a real queue, worker threads and temporary databases."""
import http.client
import json
import tempfile
import threading
import time
import unittest
from pathlib import Path
from http.server import ThreadingHTTPServer
from app import Queue, handler, work_loop

class HttpTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.db=Path(self.tmp.name)/"queue.db"
        self.start()
    def start(self):
        self.q=Queue(self.db, retry_base=.05)
        self.stop=threading.Event()
        self.server=ThreadingHTTPServer(("127.0.0.1",0),handler(self.q,2))
        self.thread=threading.Thread(target=self.server.serve_forever,kwargs={"poll_interval":.05},daemon=True);self.thread.start()
        self.workers=[threading.Thread(target=work_loop,args=(self.q,self.stop,"test-worker-"+str(i)),daemon=True) for i in range(2)]
        for t in self.workers:t.start()
    def halt(self):
        self.server.shutdown();self.server.server_close();self.thread.join(2)
        self.stop.set()
        for t in self.workers:t.join(2)
    def tearDown(self):
        self.halt();self.tmp.cleanup()
    def request(self,method,path,body=None,raw=None,headers=None):
        c=http.client.HTTPConnection("127.0.0.1",self.server.server_port,timeout=3)
        try:
            if raw is None and body is not None:raw=json.dumps(body).encode()
            c.request(method,path,body=raw,headers=headers or ({"Content-Type":"application/json"} if raw is not None else {}))
            r=c.getresponse();b=r.read()
            if r.getheader("Content-Type","").startswith("application/json"):b=json.loads(b)
            return r.status,b
        finally:c.close()
    def post(self,path,body):return self.request("POST",path,body)
    def get(self,path):return self.request("GET",path)
    def wait_state(self,job_id,state):
        stop=time.monotonic()+8
        while time.monotonic()<stop:
            status,d=self.get("/api/jobs/"+job_id)
            if status==200 and d["job"]["status"]==state:return d
            time.sleep(.03)
        self.fail("job did not reach "+state)
    def test_health_and_dashboard(self):
        self.assertEqual(self.get("/api/health"),(200,{"status":"ok","workers":2}))
        status,b=self.get("/");self.assertEqual(status,200);self.assertIn(b"QueueFlow",b)
        self.assertEqual(self.get("/not-found")[0],404)
    def test_enqueue_idempotency_result_restart(self):
        spec={"name":"Test report","kind":"transform","payload":{"values":[7,3,12]},"idempotency_key":"http-test"}
        status,a=self.post("/api/jobs",spec);self.assertEqual(status,201)
        j=a["job"]["id"];status,b=self.post("/api/jobs",spec)
        self.assertEqual(status,200);self.assertFalse(b["created"]);self.assertEqual(b["job"]["id"],j)
        self.assertEqual(self.post("/api/jobs",{**spec,"name":"different"})[0],409)
        d=self.wait_state(j,"succeeded");self.assertEqual(d["job"]["result"],{"count":3,"sum":22,"sorted":[3,7,12]})
        self.halt();self.start();self.assertEqual(self.get("/api/jobs/"+j)[1],d)
    def test_explainable_retry_dead_redrive(self):
        status,a=self.post("/api/jobs",{"name":"flaky","kind":"flaky","max_attempts":2})
        d=self.wait_state(a["job"]["id"],"succeeded")
        m=d["retry_decisions"][0]["metadata"]
        self.assertEqual((m["attempt"],m["attempts_remaining"],m["decision"]),(1,1,"retry"))
        self.assertEqual(m["delay_seconds"],.05)
        self.assertIsNotNone(m["next_available_at"])
        status,a=self.post("/api/jobs",{"name":"fail","kind":"always_fail","max_attempts":1});j=a["job"]["id"]
        d=self.wait_state(j,"dead");self.assertEqual(d["retry_decisions"][-1]["metadata"]["decision"],"dead_letter")
        self.assertIsNone(d["retry_decisions"][-1]["metadata"]["next_available_at"])
        self.assertEqual(self.post("/api/jobs/"+j+"/redrive",{})[0],200)
        d=self.wait_state(j,"dead");self.assertEqual(d["redrive_count"],1)
        self.assertEqual(d["retry_decisions"][1]["metadata"]["job_id"],j)
        self.assertEqual([e["type"] for e in d["retry_decisions"]],["dead","redrive","dead"])
    def test_validation_and_cancel(self):
        self.assertEqual(self.request("POST","/api/jobs",raw=b'{"payload":NaN}',headers={"Content-Type":"application/json"})[0],400)
        self.assertEqual(self.post("/api/jobs",{"name":"bad","kind":[]})[0],400)
        self.assertEqual(self.request("POST","/api/jobs",raw=b'{"name":"x","kind":"transform","payload":{"v":1e999}}',headers={"Content-Type":"application/json"})[0],400)
        self.assertEqual(self.get("/api/jobs?status=bad")[0],400)
        self.assertEqual(self.get("/api/jobs/unknown")[0],404)
        _,a=self.post("/api/jobs",{"name":"Scheduled","kind":"digest","delay_seconds":120})
        j=a["job"]["id"];self.assertEqual(self.post("/api/jobs/"+j+"/cancel",{})[0],200)
        self.assertEqual(self.get("/api/jobs?status=canceled")[1][0]["id"],j)
        self.assertEqual(self.post("/api/jobs/"+j+"/cancel",{})[0],409)
if __name__=="__main__":unittest.main()
