# Nightshift

**[Run online →](https://ichinoseloki.github.io/nightshift/)** &nbsp; · &nbsp; **[Download ZIP ↓](https://github.com/IchinoseLoki/nightshift/archive/refs/heads/main.zip)**

[![Nightshift · A job queue that survives a worker crash](./cover.svg)](https://ichinoseloki.github.io/nightshift/)

What happens if a worker crashes halfway through a job? Nightshift keeps the job in a local SQLite database. A second worker can pick it up once the first worker's time runs out.

## Watch a job change hands

You can try this part in a browser without installing Python.

1. [Open Nightshift](https://ichinoseloki.github.io/nightshift/).
2. Choose **Worker crash**, then **Restart** to go back to the beginning.
3. Click **Next step** until the clock reaches **T+6s**. The worker changes from **Koi** to **Lynx**. The job is still `thumbnail:42`, now on its second attempt.
4. Go forward one more step. Koi comes back late and tries to finish the job. Watch the event list stay the same. Only Lynx can finish it now.

This is a recording of a real queue run with a simulated clock. You can also replay **Retry limit** and **Lease extension**. The page never connects to your own database.

## Try the live queue

Choose **Start live queue**. Your browser loads Python and SQLite through Pyodide and runs [nightshift.py](./nightshift.py) in this tab. Choose **Claim as Koi**, advance the clock by five seconds, then **Claim as Lynx**. Try to finish the old job as Koi. The queue rejects the expired claim.

The live database is temporary. Reloading the page clears it. The recorded scenarios work offline if you extract the ZIP and open `index.html`. The live queue needs an internet connection to load its runtime.

## Run the queue on your computer

[Download the ZIP](https://github.com/IchinoseLoki/nightshift/archive/refs/heads/main.zip) and extract it.

You'll need [Python](https://www.python.org/downloads/) 3.10 or newer with SQLite support. There's nothing to install with `pip`.

Open the folder containing `demo.py` and `nightshift.py`. On Windows, type `cmd` into the File Explorer address bar and press Enter. On macOS or Linux, open Terminal, type `cd` and a space, then drag the folder into the window and press Enter.

Run the command for your system.

**Windows**

```bat
py demo.py > traces.json
```

**macOS or Linux**

```sh
python3 demo.py > traces.json
```

Open `traces.json` in a text editor and search for `Lynx`. You'll find the same handoff you saw in the browser. The script uses a temporary database. Running it again replaces `traces.json` and leaves the browser replay unchanged.

<details>
<summary><strong>Write a worker that finishes one job</strong></summary>

Save this as `worker.py` next to `nightshift.py`. The example uses a temporary folder so you can run it repeatedly with a fresh queue.

```python
from pathlib import Path
from tempfile import TemporaryDirectory
from nightshift import Queue

with TemporaryDirectory() as folder:
    queue = Queue(Path(folder) / "demo.sqlite3")
    job_id = queue.enqueue("cover-42", {"image": "lake.svg"})
    job = queue.claim("Lynx", lease=30)

    if job is not None:
        print("Processing", job.payload["image"])
        queue.complete(job)
        print(queue.snapshot(job_id)["state"])
```

Run `py worker.py` on Windows or `python3 worker.py` on macOS or Linux. It prints two lines.

```text
Processing lake.svg
done
```

The example only prints the filename. To process a real image, replace that first `print` with your own code. Call `queue.fail(job, "reason")` if it fails. If the lease has already expired, the queue raises `LeaseLost`. Let the current worker finish instead.

</details>

<details>
<summary><strong>Keep jobs between runs</strong></summary>

Use `Queue("nightshift.sqlite3")` to keep jobs on disk. The command line uses that filename by default. From a macOS or Linux shell, you can add a job and inspect it with these commands.

```sh
python3 nightshift.py put cover-42 '{"image":"lake.svg"}'
python3 nightshift.py show 1
```

Use the ID returned by `put` if it differs from `1`. A new job starts in `ready`. The command line can add, inspect and release expired jobs, but you need a worker to process them.

</details>

<details>
<summary><strong>How retries work and what to watch out for</strong></summary>

- A lease reserves a job for a limited time. The next `claim()` or `reap()` releases expired jobs. Calling `snapshot()` only reads the current state.
- Retrying a failed job takes one second at first. The delay doubles on each failure up to five minutes. Failures and expired leases both count toward the attempt limit. Jobs that reach it end in `dead`.
- Reusing a key with the same payload returns the original job ID. Reusing it with a different payload raises an error.
- A worker could finish an external action and crash before recording completion. Use the job ID to prevent duplicate effects, especially for actions like sending email.
- Keep the database on a local disk with trusted workers on one machine. SQLite serializes writes. A job change and its event commit together. Payloads and error messages are stored in plain text, so leave secrets out.

</details>

<details>
<summary><strong>Run the tests</strong></summary>

In the project folder, run `py -m unittest -v` on Windows or `python3 -m unittest -v` on macOS or Linux. Look for nine tests followed by `OK`.

</details>
