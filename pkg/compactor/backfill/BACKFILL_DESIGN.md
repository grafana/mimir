# Backfill v2 design

## Implementation status

- In the code: the layout, the markers, and the API (Start, Finish, Cancel, Status, `GET /backfill`, block upload).
- In the code: the worker wiring for all backfill job types, and the validate job. The phase plan, compact and copy bodies are stubs that write nothing.
- Planned: the planner, the compact and copy jobs, and GC.

## Layout

```
__mimir_cluster/backfill/<tenant>/
├── phases/
│   ├── <backfillID>.upload      {}            Start, before any data. backfillID is a UUIDv7.
│   ├── <backfillID>.validate    {at}          Finish. at is the finish time.
│   ├── <backfillID>.compact     {}            planner
│   ├── <backfillID>.copy        {}            planner
│   ├── <backfillID>.canceled    {reason, at}  Cancel, or planner
│   ├── <backfillID>.failed      {reason, at}  validate worker or planner
│   └── <backfillID>.succeeded   {at}          planner
└── data/
    └── <backfillID>/
        ├── <block>/
        └── markers/
            ├── <block>-validated
            ├── <block>-copied
            └── <block>-deletion-mark.json
```

One listing of `phases/` gives the phase of all the tenant's backfills.

## Rules

- **One backfill at a time.**
  - A backfill is active from `upload` until it has an end marker.
  - Start returns 409 with the active ID if one exists.
  - If two concurrent Starts both get through, the planner keeps the oldest. It writes `canceled {superseded}` on the others.
- **Resume.** A client that lost its Start response retries. It gets 409 with its ID, and continues with it. `GET /backfill` also returns the active ID.
- **Markers are only created, never changed.**
  - A marker holds a JSON object. A marker with no fields is `{}`.
  - Create-only is best effort. Two concurrent writers of the same marker can overwrite it. This only changes a reason or a timestamp, never the phase.
  - The phase is the current marker, by precedence. A backfill has ended if `canceled`, `failed` or `succeeded` exists.
  - Status reports `succeeded` > `failed` > `canceled`.
- **Uploads freeze at Finish.**
  - The API accepts a block request only while the backfill has `upload` and nothing after it, and it is the oldest active backfill.
  - During the request, the API checks the markers again every `H` (a constant). Each check has a timeout of `H`.
  - The API cancels the request if `validate` or an end marker appears, if an older active backfill appears, or if the check fails.
  - Validation starts after `validate.at + G`. `G` is the wait before validation. `G ≥ 2H + clock skew margin`, because a check can take up to `H`.
  - A block request that comes after Finish or Cancel gets 410 "no longer accepting blocks", also when Finish or Cancel stops it in flight. A retry cannot succeed. The client decides whether to cancel or continue without that block.
  - A 410 or an error on a canceled request does not prove that the block was rejected. A PUT can still commit, so the block may be validated and copied.
  - Finish does not write `validate` again if it exists, so that retries do not move its time.
- **Validate.**
  - A block fails validation if its ULID exists or is marked in the tenant's storage.
  - A block without `meta.json` fails validation.
  - Only a block that fails validation makes the worker write `failed`. Other errors, such as local I/O or bucket read errors, reassign the job.
  - Just before it writes `failed` or `-validated`, the worker checks that the backfill is still in `validate`. If not, it writes nothing and abandons the job. A worker that cannot reach the scheduler keeps running after its lease expires.
- **Transitions.**
  - `validate → compact` (all blocks `-validated`) and `copy → succeeded` (all blocks `-copied`) depend only on markers. The planner makes them in the same run.
  - `compact → copy` needs compaction planning on the backfill's data to return no jobs. It does not use the scheduler's outstanding jobs, so it is safe if the scheduler loses its state.
  - A compaction job that has not finished leaves its sources in place and not marked for deletion, so compaction planning returns that work again. Planning filters must not hide such sources.
  - Copy jobs are planned only once `copy` exists.
- **Copy.**
  - Compact and copy only blocks whose sources all have `-validated`.
  - Files first, then `meta.json`, then `-copied`.
  - Just before it writes `meta.json`, copy checks that `upload` exists and that there is no end marker.
  - If the destination `meta.json` already exists, the job only writes `-copied`.
- **Ending.**
  - Cancel works in any phase until the backfill fails or succeeds.
  - Blocks that were already copied stay in tenant storage.
  - Once the backfill has ended, the planner returns `clear`, and the scheduler drops its jobs.
- **GC: delete a backfill after X days without activity.** X is the retention of a backfill.
  - An ended backfill becomes inactive at its end marker.
  - A backfill that is still uploading becomes inactive at its last block request.
  - GC lists `data/` first, then `phases/`. Start writes `upload` before any data, so a backfill that starts between the two listings is not seen as a directory without markers.
  - GC deletes `data/<backfillID>/` first, then the phase markers including `upload`, with the end marker last. Deleting the end marker before `upload` would make the backfill active again.
  - A `data/<backfillID>/` with no `upload` and no end marker contains only late writes. It is deleted at once.

## Status codes

| Code | When                                                                                                                                               |
| ---- | -------------------------------------------------------------------------------------------------------------------------------------------------- |
| 400  | Invalid backfill ID or tenant.                                                                                                                     |
| 404  | Unknown backfill (no `upload` marker). No active backfill for `GET /backfill`.                                                                     |
| 409  | Start while a backfill is active. The body has its ID.                                                                                             |
| 409  | Finish after the backfill ended. Cancel after it failed or succeeded. Cancel returns 200 if it is already canceled.                                |
| 409  | A block request for a block that already exists.                                                                                                   |
| 410  | A block request after Finish or Cancel, or for a backfill that is not the oldest active one. Also one that is stopped in flight for these reasons. |
| 422  | A block request for an invalid block: older than retention, longer than 24h, or across a 24h boundary.                                             |
| 500  | A block request that is canceled because a check failed or timed out. A retry can succeed.                                                         |

## What the X days protect against

- A late upload, worker or planner that writes into the backfill after it ended. Its writes land while the markers still exist, so all rules still apply.
- A slow copy worker that writes `meta.json` after a cancel. It would have to be stuck for X days to miss the end marker.
- Status after the end: the outcome stays readable for X days.
- Debugging: the data of a failed or canceled backfill stays for X days.
- Uploads that never finish: they are deleted after X days with no block requests.

## Races and failures

| Case                                                  | Outcome                                                                                                                                                    |
| ----------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Two Starts at the same time                           | Block requests for all but the oldest get 410. The planner cancels them.                                                                                   |
| Start response lost                                   | The retry gets 409 with the ID, and the client resumes.                                                                                                    |
| Upload in flight during Finish                        | Its next check, within `H`, sees `validate` and cancels it, before validation starts at `G`. Refer to Open questions for a block left without `meta.json`. |
| Two planners (expired lease)                          | Create-only markers give the same phases, because every transition depends only on the bucket.                                                             |
| Cancel races with `compact → copy` or the last copy   | Both markers can exist. Copied blocks stay, and Status shows the outcome by precedence.                                                                    |
| Late writes after ending                              | Covered by the X days. After GC, a data directory without markers is deleted.                                                                              |
| Crash at any step                                     | Every step is planned again from the markers.                                                                                                              |
| Partitioned compaction worker writes duplicate output | Accepted risk. The tenant's compactor merges the overlap.                                                                                                  |

## Requirements

- A bucket lifecycle rule that aborts incomplete multipart uploads. A canceled upload cannot abort its own multipart upload.
- The metadata cache key for staging blocks includes the backfill ID. Today the key is `tenant/ULID/meta.json`, the same as for tenant blocks.
- The partial-block deletion delay is not 0, so the tenant's compactor removes partial copies.
- Deleting a tenant also cancels and deletes its backfills.

## Open questions

- Values for `H`, `G`, the clock skew margin and X.
  - `G` must also cover a PUT that the store commits after its cancel (the PUT commit margin).
  - Finish takes `validate.at` before it writes the marker. A slow write uses part of the margin.
- Skip a block without `meta.json` with a warning, instead of failing the backfill? A client that gets 410 and continues without that block sees its backfill fail. A skipped block needs a marker, or the validate phase never completes.
- A job that keeps failing with a retryable error. The scheduler drops the job after its maximum leases, and the planner plans it again forever. Alert, fail the backfill, or both?
- How to track the time of the last block request without listing all of `data/<backfillID>/`.
- Copy under a new ULID derived from (backfillID, blockID), and rewrite only `meta.json`.
  - This avoids races on the same ULID in tenant storage with the v1 block-upload API.
  - It also avoids races with the tenant's cleaner while it deletes an old block. The cleaner deletes `meta.json` first, so a block that is being deleted looks "not copied".
- How users see what went wrong, and progress: which blocks failed validation and why, all failures and not only the first, and how far validate and copy are.
  - For example, the validate worker also writes `<block>-invalid {reason}` next to `-validated`. Status lists the invalid blocks with their reasons, and counts the blocks per marker.
