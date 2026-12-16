# Redis Reservation Storage

This package coordinates sandbox creation reservations across API instances.

## Keys

A sandbox ID belongs to one team. Use that team for every call, including retries. The layout pin is keyed by sandbox ID, while discovery uses the team marker. If a caller reserves for one team and adds the same ID to another, the second team can miss that sandbox when listing and counting.

Each sandbox uses one layout, `legacy` or `sharded`. An unmarked team starts on the legacy layout unless it opts in. `Reserve` pins the layout before admission, even when the team marker is absent. A rejected attempt can leave a transient pin. Reusing an ID follows the pin until it expires. Each layout determines the prefix for all reservation keys.

- **Legacy layout** (prefix `sandbox:storage:{<teamID>}`):
  - Storage index: `sandbox:storage:{<teamID>}:index`
  - Pending zset: `sandbox:storage:{<teamID>}:reservations:pending`
  - Result key: `sandbox:storage:{<teamID>}:reservations:<sandboxID>:result`
  - Kill claim key: `sandbox:storage:{<teamID>}:reservations:<sandboxID>:killed`
- **Sharded layout** (32 CRC16-balanced buckets, prefix `sandbox:storage:<teamID>:{<tag>}`):
  - Storage index: `sandbox:storage:<teamID>:{<tag>}:index`
  - Pending zset: `sandbox:storage:<teamID>:{<tag>}:reservations:pending`
  - Result key: `sandbox:storage:<teamID>:{<tag>}:reservations:<sandboxID>:result`
  - Kill claim key: `sandbox:storage:<teamID>:{<tag>}:reservations:<sandboxID>:killed`
- **Shared metadata**:
  - Layout pin: `sandbox:storage:{<sandboxID>}:slot_mode` (transient 120 s TTL during reservation/removal, persisted alongside the running record)
  - Persistent team marker: `sandbox:storage:{<teamID>}:sharded_used` (no TTL). Set it before the first sharded pin so listings and counts include the buckets.
  - PubSub routing key: `sandbox:storage:{<teamID>}:reservations:<sandboxID>:notify`

Braces denote a literal Redis hash tag. Replace each angle-bracketed value with its ID or tag. For example, bucket 0 for team `11111111-1111-1111-1111-111111111111` uses `sandbox:storage:11111111-1111-1111-1111-111111111111:{6u}:index`.

Each prefix carries an execution ID for every tagged owner in the `<prefix>:reservations:pending-owners` hash. A completed result uses `<prefix>:reservations:<sandboxID>:result-owner` in the same slot.

Preserve the team marker across failover. If it disappears, a retry that finds a sharded pin restores the marker on a cold replica. A replica that remembers the team rechecks Redis on the first reservation after one second, even after rollback. The healer restores the marker when it finds or rebuilds a live bucket entry. Until recovery, a cold replica can miss other IDs in lists and counts. A pending start with no surviving pin or marker cannot be discovered this way.

## Quota contract

Unmarked teams use the atomic single-slot limit. The flag `valkey-sharded-team-slots` only permits new sharded pins for unlimited teams or teams with a limit of at least 1,000. The flag and a lower limit cannot change an existing pin. Drain all sharded state before promising exact enforcement after a downgrade.

Each replica caches counts for 50 ms. A refresh pipelines `SCARD` and `ZCOUNT` for the legacy keys and 32 buckets. The replica adds local grants and in-flight reservations. If a local reservation completes during a refresh, it can briefly pause local admissions to take a second count after in-flight calls finish. A caller can cancel while waiting.

If local grants fill the quota, the next admission rechecks the count. A release on another replica can remain invisible until the next refresh. A sandbox can occupy the running index and the pending set between `Add` and `FinishStart`. Both cases can cause a refusal below the distinct sandbox limit.

### Observing excess

With R replicas observing the same F free slots and no departures, a single burst can spend those slots R times. For example, two replicas with 200 free slots can admit up to 400 starts in that snapshot. At 10,000 starts/s, 50 ms represents 500 arrivals before accounting for refresh latency. Neither figure guarantees a fixed percentage. Extra sandboxes can run for their full lifetime.

`api.redis.reservations.quota_excess` samples positive differences above the limit at count refresh. The `running` series counts index entries. The `charged` series includes non-stale pending starts. The snapshots span several slots and can overlap across replicas. Use the distribution to monitor excess. Summing observations would count the same sandboxes repeatedly. A burst that ends between refreshes can go unseen.

### Availability

A failed count read blocks admission on that refresh. The API returns a retryable 500 for a storage error and 429 for a quota refusal. One unavailable primary can affect every marked team, including one that has switched back to legacy writes. Listing and counting also depend on all relevant buckets. Disabling the flag leaves the marker in place.

## Rollout and rollback

1. Deploy compatible API and scheduling services everywhere before enabling the flag for any team. Old readers cannot see sharded members. Old removals can leave permanent layout pins.
2. To roll back, turn the flag off everywhere. Keep both services on versions that understand both layouts. A reusable sharded pin still routes to its bucket, including after a failed start.
3. Stop operations that can create or renew pins for the team. Drain running and pending work, claims, results and waiters. Check the primary for each of the 32 bucket prefixes from `teamindex.BucketPrefix`. Require zero for both `SCARD <prefix>:index` and `ZCARD <prefix>:reservations:pending`. An error blocks the downgrade. Stale pending entries can remain until cleanup runs.
4. Verify that no reusable sharded pins remain. Transient pins expire 120 seconds after the last renewal. Even a flag-off `ClaimKill` can renew a pin. Running pins have no expiry. Waiting alone cannot prove a drain. Never delete live pins.
5. Downgrade binaries only after every marked team passes these checks. Keep any other schema compatibility requirements in force.

The marker has no automatic retirement. To restore the unmarked fast path, first quiesce every writer and reader for the store, including background workers. Verify the drain again. Remove only the drained team's `sharded_used` marker while all writers are stopped. Restart all replicas with the flag off so no process retains cached marker state. If the drain cannot be proved, keep the marker and compatible binaries.

## Flow

For an unmarked team, `Reserve` takes two round trips with warm scripts. First it atomically chooses or renews the layout on the sandbox slot. For a legacy pin it then checks the marker and reserves on the team slot in one script. A sharded pin or a marker redirects admission to the aggregate count check.

When first opting in, `Reserve` stamps `sharded_used` before checking the legacy slot. It keeps probing that slot for 120 seconds and while the cached count shows non-stale legacy pending starts. Running records already force the legacy layout in `PinLayout`. They do not require an extra probe for every new start.

After pinning, `Reserve` checks the aggregate quota. Only the winning reservation clears the previous result and writes a new pending score. A compatibility writer uses an empty ID and clears any previous owner when it wins.

`FinishStart`, `Release`, `WaitForStart`, and `ReleaseKillClaim` resolve the sandbox's layout from `slot_mode` (defaulting an absent pin to `"legacy"`) so cross-pod re-reservations never read a stale local layout.

At 90 seconds a start stops using capacity. It cannot block a new start or a kill. At 120 seconds the pair becomes eligible for cleanup. On an idle team the owner may still finish while the pair and its routing information survive. Once a transient sharded pin expires, callbacks fall back to the legacy layout. They cannot recover an abandoned sharded result. A new reservation replaces both. A successful `ClaimKill` removes both. Neither lets the old execution publish. Each reserve or claim cleans up to 256 older entries. Uncollected entries do not count against the limit.

`FinishStart` checks the execution ID and removes the pending start in one script. It renews an existing transient pin before publishing so the pin covers the result lifetime. Only the owner can store the opaque result and notify waiters. Redis expires the result and its owner together after 30 seconds.

A waiter (`WaitForStart`) subscribes to the routing key and probes the result immediately. If the start is pending, it sets `<prefix>:reservations:<sandboxID>:waiters` in the same slot and probes again. It checks the layout on each notification or one-second fallback tick. The ticker covers missed notifications.

`Release` removes the pending start or result only for the specified execution ID. The sandbox ID can be reserved again before a previous execution finishes its removal. A delayed release or finish must leave that reservation visible to `ClaimKill`. Older callers without an execution ID can only change untagged starts.

Successful finishes and releases mark the replica’s cached count dirty. They publish only when they consume a waiter marker. Rejected callbacks do neither.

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
