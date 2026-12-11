# Durable Local Job Queue

Created and owned by Shoukhin.

A small dependency-free Python library for a persistent, single-machine SQLite job queue. It provides atomic job claims across processes, idempotent submission, bounded attempts, delayed retries, expiration, and rejection of stale acknowledgement tokens.

## Example (Python 3.10+)

```python
from queue_store import Queue

q = Queue("queue.db")
q.enqueue("sample-job", {"kind": "example"}, max_attempts=3)
lease = q.claim(lease_seconds=30)
if lease is not None:
    # Perform your separately authorized and idempotent work here.
    q.acknowledge(lease["id"], lease["token"])
print(q.status("sample-job"))
```

Use `q.retry(id, token, delay=5)` instead of acknowledgement on a retryable failure.

```sh
python -m unittest -v
```

## Guarantees and limits

Claims and state transitions use SQLite write transactions. An expired lease can be claimed again, and an old lease cannot acknowledge a newer lease. An expired final attempt is marked failed when status or claim is called. Job IDs are retained for idempotent submission; there is no automatic deletion. Payloads are data only and never executed.

This is at-least-once processing, not exactly-once external side effects or distributed fencing. A worker can keep acting after its lease expires: external operations require their own idempotency or receiver-side fencing. Use a local filesystem with reliable SQLite locking, not an SMB or NFS share. The default clock is wall-clock time; clock changes can affect expiry. No cluster ownership, authentication or remote API is provided. Restrict database access to trusted local accounts; payloads and lease tokens are not encrypted at rest. Do not publish actual queue databases or tokens.

## License

MIT. See LICENSE.
