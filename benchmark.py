"""A bounded reproducible local benchmark. Measures queue overhead, not handler throughput."""
import argparse
import concurrent.futures
import json
import tempfile
import time
from pathlib import Path
from app import Queue

def benchmark(jobs=100,workers=4):
    if not 1<=jobs<=10000 or not 1<=workers<=16:
        raise ValueError("Choose 1–10000 jobs and 1–16 workers")
    with tempfile.TemporaryDirectory() as tmp:
        q=Queue(Path(tmp)/"benchmark.db")
        started=time.perf_counter()
        ids=[]
        for i in range(jobs):
            spec={"name":f"Benchmark {i}","kind":"transform","payload":{"values":[i,1]},"idempotency_key":f"bench-{i}"}
            j,created=q.enqueue(spec)
            replay,again=q.enqueue(spec)
            assert created and not again and replay["id"]==j["id"]
            ids.append(j["id"])
        enqueue_seconds=time.perf_counter()-started
        def worker(n):
            completed=[]
            while True:
                claim=q.claim("bench-"+str(n))
                if not claim:break
                j,token=claim
                # Deterministic no-sleep workload to isolate queue coordination overhead.
                result={"sum":sum(j["payload"]["values"])}
                if not q.complete(j["id"],token,result=result):raise RuntimeError("Lost claim")
                completed.append(j["id"])
            return completed
        started=time.perf_counter()
        with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
            completed=[j for lst in pool.map(worker,range(workers)) for j in lst]
        run_seconds=time.perf_counter()-started
        assert set(completed)==set(ids) and len(completed)==jobs
        stats=q.overview()["counts"]
        assert stats["succeeded"]==jobs
        return {"jobs":jobs,"workers":workers,"idempotent_replays":jobs,
                "unique_completed_jobs":len(set(completed)),"duplicate_completions":len(completed)-len(set(completed)),
                "enqueue_and_replay_seconds":round(enqueue_seconds,4),"claim_and_complete_seconds":round(run_seconds,4),
                "completed_jobs_per_second":round(jobs/max(run_seconds,.000001),2),
                "scope":"local, failure-free queue coordination with trivial handler; not production SLA"}
if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("--jobs",type=int,default=100);p.add_argument("--workers",type=int,default=4)
    a=p.parse_args();print(json.dumps(benchmark(a.jobs,a.workers),indent=2))
