# Redis Reservation Storage

This package coordinates sandbox creation reservations across API instances.

## Keys

- Storage index: `sandbox:storage:{teamID}:index`
- Pending zset: `sandbox:storage:{teamID}:reservations:pending`
- Pending owners hash: `sandbox:storage:{teamID}:reservations:pending-owners`
- Result owner key: `sandbox:storage:{teamID}:reservations:{sandboxID}:result-owner`
- Result key: `sandbox:storage:{teamID}:reservations:{sandboxID}:result`
- PubSub routing key: `sandbox:storage:{teamID}:reservations:{sandboxID}:notify`

## Flow

`Reserve` checks the kill claim, storage index, pending score and team limit in one script. The limit counts the storage index and the pending scores newer than the stale cutoff. Only the winner clears any previous result and sets the pending score and its owner. The hash maps each tagged sandbox ID to its execution ID. A compatibility writer sends an empty ID and clears any prior owner when it wins.

At 90 seconds a start stops using capacity. It cannot block a new start or a kill. At 120 seconds the pair becomes eligible for cleanup. On an idle team, a matching owner can still finish until another operation collects or replaces the pair. A new reservation replaces both. A successful `ClaimKill` removes both. Neither lets the old execution publish. Each reserve or claim cleans up to 256 older entries. Uncollected entries do not count against the limit.

`FinishStart` checks the execution ID and removes the pending start in one script. Only the owner can store the opaque result and notify waiters. Redis expires the result and its owner together after 30 seconds.

A waiter (`WaitForStart`) subscribes to the routing key, probes the result key immediately, then waits for PubSub notifications or the 1 second fallback ticker. PubSub is best-effort; the fallback ticker is required for correctness.

`Release` removes the pending start or result only for the specified execution ID. The sandbox ID can be reserved again before a previous execution finishes its removal. A delayed release or finish must leave that reservation visible to `ClaimKill`. Older callers without an execution ID can only change untagged starts.

## Rolling upgrade

Upgrade all API and scheduling writers for a Redis store in one promotion. A legacy script can clear a successor's reservation by sandbox ID. The new scripts check ownership even when the caller supplies an empty ID.

Before serving starts, each API reads `sandbox:storage:scheme:reservation-ownership:v1` from that store. A value of `1` enables execution IDs immediately, including on restarts and scale-up. A read error or an unexpected value stops startup. Only a missing key starts the API in compatibility mode. Two untagged executions can still race in this mode.

Each start keeps the ID it used at admission through completion or error cleanup. Removal still checks the actual execution ID on the sandbox record. A tagged removal cannot clear an older untagged reservation. The original caller can still publish its result, or the reservation stops blocking new work at the stale cutoff.

### First activation

On Kubernetes, keep every writer for the store in one namespace. Set `app.kubernetes.io/name` to `api` or `scheduling-api` on the corresponding pods. An unrelated workload may reuse those container names if its label identifies a different application. An unlabeled candidate blocks activation. Each API needs `POD_NAME`, `POD_NAMESPACE`, pod list access and access to the internal gRPC health ports. Writers advertise `sandbox.reservation-ownership.v1` independently of activation.

The API checks all live writers, including itself. Draining, unready, incompatible or changing pods delay activation. With a scheduler, the configured local headless service must resolve to exactly the scheduler pods and their gRPC ports. Without a scheduler address, the API checks the API pods and requires that no live scheduling pods remain.

After verification, the API writes the marker once without an expiry. Other replicas can read it even if their own discovery fails. Each API checks the marker every five seconds until activation. Failed discovery checks back off from five to 30 seconds. Repeated failures log the blocking error once a minute. The API logs `Enabled reservation ownership` on the transition and stops polling. Sandbox requests never read the marker.

### Stores without local discovery

If the API cannot verify all writers, it waits for the same marker. Before setting it manually, confirm every API and scheduler sharing the store runs the owner-aware scripts, every old process and in-flight operation has drained and no incompatible rollback can start. Only then run this once on the correct store.

```redis
SET sandbox:storage:scheme:reservation-ownership:v1 1 NX
```

Check that `GET` returns `1` and `TTL` returns `-1`. Running APIs observe the marker without another rollout.

## Rollback

Treat activation as permanent for that store. Keep the marker across failover and recovery. Prevent eviction of the marker. Do not copy it to a different writer fleet. Removing it does not turn off IDs in running replicas.

Keep ownership-compatible recovery images. Serialize promotions and block incompatible downgrades before rollout. Local discovery cannot see a detached process on a partitioned node. Stop the rollout if an old writer may still be running. Waiting 120 seconds cannot prove that idle teams have no tagged state.
