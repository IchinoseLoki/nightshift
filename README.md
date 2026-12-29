![Nightshift · A job queue that survives a worker crash.](./cover.svg)

Nightshift is a Python job queue that keeps work in SQLite. If a worker crashes, another can pick up its job when the claim expires. Open the replay and step through **Worker crash** to watch the handoff, one event at a time.

## Run it

Use Python 3.10 or newer with the standard SQLite module. No package installation is needed.

```sh
python demo.py
python -m unittest -v
python nightshift.py put cover-42 '{"image":"lake.svg"}'
python nightshift.py show 1
```

The demo uses a temporary database and an adjustable clock. Open `index.html` to step through recordings of the same three scenarios. Run `python demo.py > traces.json` to inspect fresh traces. The replay page contains a snapshot and never connects to your database.

## Write a worker

```python
from nightshift import LeaseLost, Queue

queue = Queue("nightshift.sqlite3")
queue.enqueue("cover-42", {"image": "lake.svg"})

def run_one(render):
    job = queue.claim("worker-a", lease=30)
    if job is None:
        return False
    try:
        try:
            render(job.payload, job.job_id)
        except Exception as exc:
            queue.fail(job, type(exc).__name__)
        else:
            queue.complete(job)
    except LeaseLost:
        # Another attempt can own this job. Do not settle the stale claim.
        return False
    return True
```

A worker invokes your own handler. The queue never executes shell commands. The CLI only enqueues, inspects and releases expired jobs.

## Semantics

- A key identifies one JSON payload for the lifetime of the database. Repeating that request returns the original ID, even after completion. A conflicting payload raises an error.
- A claim is a time-limited reservation. Jobs run outside the transaction. The job ID, worker name and attempt number must still match when a worker completes, fails or extends the claim.
- Expired claims are released on the next claim or explicit `reap()`. At the exact deadline the old claim is already invalid. A snapshot only observes persisted state.
- Failure delays start at one second, double on each retry and stop growing at five minutes. Expirations and failures both consume attempts. Jobs stop in the `dead` state when attempts run out.
- A write uses `BEGIN IMMEDIATE`. Separate worker connections serialize claim selection and updates. A failed event insertion rolls back the state change.

### Limits

This is a single-host queue for trusted local workers. Use a local disk and a stable system clock. SQLite serializes writers. The event table retains history until the operator archives it. Job payloads and error text are stored unencrypted, so exclude secrets.

Delivery is **at least once** within the retry budget. If an external operation succeeds and the worker crashes before acknowledging it, the operation can run again. Use the stable job ID to deduplicate effects in the handler. There is no claim of exactly-once execution or distributed consensus.
