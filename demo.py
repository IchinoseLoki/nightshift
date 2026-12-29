"""Generate reproducible traces from real queue operations in a temporary database."""
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from nightshift import LeaseLost, Queue


def scenario(mode):
    with TemporaryDirectory() as directory:
        now = 0
        queue = Queue(Path(directory) / "demo.db", clock=lambda: now)
        job = queue.enqueue("thumbnail:42", {"asset": "lake.svg"})
        steps = []

        def record(label):
            row = queue.snapshot(job)
            steps.append(dict(t=now, label=label, state=row["state"], worker=row["worker"],
                              attempt=row["attempts"], deadline=row["deadline"],
                              available=row["available"], events=row["events"]))

        record("A thumbnail job enters the queue.")
        now = 1
        first = queue.claim("Koi", lease=5)
        record("Koi claims the job for five seconds.")
        if mode == "recovery":
            now = 4
            assert queue.claim("Lynx") is None
            record("Koi stops responding. The active lease keeps Lynx from claiming the job.")
            now = 6
            second = queue.claim("Lynx", lease=5)
            record("The lease expires. Lynx claims the same job on attempt two.")
            now = 7
            try:
                queue.complete(first)
            except LeaseLost:
                record("Koi returns late. Its completion is rejected, preserving the new claim.")
            else:
                raise AssertionError("An expired worker completed a reclaimed job")
            now = 9
            queue.complete(second)
            record("Lynx finishes the thumbnail. The queue records completion.")
        elif mode == "retry":
            now = 2
            queue.fail(first, "decoder unavailable")
            record("The first attempt fails. The queue waits one second.")
            now = 3
            second = queue.claim("Lynx")
            record("Lynx begins the second attempt.")
            now = 4
            queue.fail(second, "decoder unavailable")
            record("The delay doubles to two seconds.")
            now = 6
            third = queue.claim("Koi")
            record("Koi takes the last allowed attempt.")
            now = 8
            queue.fail(third, "decoder unavailable")
            record("The retry limit is reached. The job remains available for inspection.")
        else:
            now = 5
            current = queue.extend(first, seconds=6)
            record("Koi extends the lease for a large thumbnail.")
            now = 7
            assert queue.claim("Lynx") is None
            record("Lynx still cannot claim the job after the original deadline.")
            now = 10
            queue.complete(current)
            record("The original worker completes the job before the new deadline.")
        return steps


if __name__ == "__main__":
    print(json.dumps({k: scenario(k) for k in ("recovery", "retry", "renew")}, indent=2))
