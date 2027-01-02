# Garbage Collection

Datahike uses persistent data structures that enable structural sharing—each update creates a new version efficiently by reusing unchanged parts. This allows [time-travel queries](./time_variance.md) and [git-like versioning](./versioning.md), but storage grows over time as old snapshots accumulate.

**Garbage collection removes old database snapshots from storage while preserving current branch heads.**

## GC and purging together

Garbage collection and data purging are different operations:

- **Garbage Collection** (this document) reclaims storage by deleting old database *snapshots* that no branch head still points to. Routine maintenance; doesn't touch data on a live snapshot.
- **[Data Purging](./time_variance.md#data-purging)** rewrites the indices to remove specific *data*. Used for privacy compliance (GDPR, HIPAA, CCPA).

The two compose for actual erasure:

1. `purge` produces a **new commit** whose indices no longer reach the targeted datoms.
2. The **pre-purge commit** is now a live intermediate commit and still references the old nodes in storage. Until GC sweeps it, `(d/commit-as-db conn <pre-purge-uuid>)` still sees the purged data.
3. `d/gc-storage` **with a grace-period cutoff** old enough to drop the pre-purge commit physically evicts those nodes from konserve.

With shared writers, the default, step 3 spares everything written in the last 15 minutes whatever the cutoff, so run it later than that (see [`:min-age-ms`](#where-to-run-gc)).

So the erasure recipe is **purge + cutoff-GC**, not purge alone. Plain `d/gc-storage` (no cutoff) only reclaims storage from deleted branches and leaves intermediate commits intact — useful as routine maintenance, but not as the eviction step for erasure.

For multi-branch databases, purge on every branch that holds the datom; for how secondary indices participate, see [Secondary indices: purge propagation](./secondary-indices.md#purge-propagation).

## How Garbage Collection Works

GC whitelists all current branches and marks snapshots as reachable based on a grace period. Snapshots older than the grace period are deleted from storage, but **branch heads are always retained** regardless of age.

## Basic Usage

```clojure
(require '[datahike.api :as d]
         '[superv.async :refer [<?? S]])

;; Remove only deleted branches, keep all snapshots
(<?? S (d/gc-storage conn))
;; => #{...} ; set of deleted storage blobs
```

Running without a date removes **only deleted branches**—all snapshots on active branches are preserved. This is safe to run anytime and reclaims storage from old experimental branches.

**Note:** Returns a `core.async` channel. Use `<??` to block, or run without it for background execution. GC never blocks transactions or reads.

## Where to run GC

**Run GC where the writers are.** A commit writes every value the new head references and only *then* flips the head — so for the duration of that sequence those objects exist in the store and nothing yet names them. A collector in the same process knows a commit is in flight and leaves them alone (`datahike.gc-guard`). A collector in another process cannot know: its view of "what is in flight" is empty because *its* heap is idle, not because the store is quiet.

With a single **exclusive** writer (`:writer {:backend :self :writer-ownership :exclusive}`) that is the whole story: `d/gc-storage` is a writer operation, so it already runs in the right place.

With **shared** writers (`:writer-ownership :shared`, the default) several processes may commit to the same branch. Head fencing keeps them from losing each other's commits, but a fence protects the *pointer*, not the *values*: a commit in flight in another process is invisible to the collector, and its objects are on disk reachable from nothing. The same is true of a cron sidecar collecting a store it never writes. In both cases the only protection is the sweep floor:

```clojure
(d/gc-storage conn (java.util.Date. 0) {:min-age-ms (* 15 60 1000)})
```

`:min-age-ms` spares anything written more recently than that, whatever the mark says. Size it above the longest window between "first value written" and "head flipped" any of your writers can have — a writer that awaits its transacts has that window closed when the call returns, so one request's duration is the bound — **plus the largest clock difference between your processes**: the `:last-write` stamps the sweep compares against come from each writer's own clock, so a writer twenty minutes behind the collector looks twenty minutes older than it is. A suspended process (a frozen Lambda resuming mid-commit) can exceed any bound you pick. The price of a generous value is only delayed reclamation; the price of a small one is a dangling head.

## The GC safety contract

What is protected **automatically**, in every process, under the default configuration:

- **Commits in flight** — in the collector's own process by the exact safe point (`datahike.gc-guard`); in every other process by the sweep floor (`:min-age-ms`, 15 minutes by default under shared or remote writers).
- **A secondary-index backfill** — the snapshot it scans is pinned with a [durable root](#durable-roots) until the ready commit lands.
- **A bulk import (`:build-indexes? true`)** — a durable checkpoint follows the build: flushed nodes of the family in flight, then each completed family's tree (JVM; a ClojureScript build is covered by the in-process guard and the floor).
- **`import-db`'s restored blobs** — rooted from the moment they are written until the import's last commit.
- **`export-db`'s snapshot** — pinned for the export's duration.

What needs **one line from you**, because Datahike cannot see it:

- **Writing a blob before the datom that names it** — wrap the two steps in `datahike.gc-guard/with-unreferenced-writes` (see [store-refs](./store-refs.md)).
- **Holding a snapshot for hours** — a reporting job over `(d/db conn)`, an analytics pass over `(d/as-of db t)`: pin it.

```clojure
(require '[datahike.gc-roots :as roots])
(let [db (d/db conn)
      id (<?? S (roots/pin! db {:note "nightly report"}))]
  (try (run-report db)
       (finally (<?? S (roots/release! db id)))))
```

A pin carries a lease (an hour, renewable), so a crashed job never retains storage for longer than that plus its grace. The automatic roots above are **best-effort**: if the store cannot take one (a transient backend failure), the operation warns and proceeds with the protection it had before roots existed — the guard and the floor — rather than failing; an operation whose lease is *lost* mid-run fails with `:gc/root-lost` rather than publish what may be gone. One caveat for mixed fleets: a collector running an **older Datahike** does not know about roots — upgrade the processes that run GC first.

## Grace Periods for Distributed Readers

Datahike's [Distributed Index Space](./distributed.md) allows readers to access storage directly without coordination. This is powerful for scalability but means **long-running processes might read from old snapshots for hours**.

Examples of long-running readers:
- **Reporting jobs**: Generate daily/weekly reports by querying yesterday's snapshot
- **Analytics pipelines**: Process historical data over several hours
- **Monitoring dashboards**: Display metrics from recent snapshots
- **Backup processes**: Copy database state while it's being updated

**The grace period ensures these readers don't encounter missing data.** Snapshots created after the grace period date are kept; older ones are deleted.

```clojure
(require '[datahike.api :as d])

;; Keep last 7 days of snapshots
(let [seven-days-ago (java.util.Date. (- (System/currentTimeMillis)
                                         (* 7 24 60 60 1000)))]
  (<?? S (d/gc-storage conn seven-days-ago)))

;; Keep last 30 days (common for compliance)
(let [thirty-days-ago (java.util.Date. (- (System/currentTimeMillis)
                                          (* 30 24 60 60 1000)))]
  (<?? S (d/gc-storage conn thirty-days-ago)))

;; Keep last 24 hours (for fast-moving data)
(let [yesterday (java.util.Date. (- (System/currentTimeMillis)
                                    (* 24 60 60 1000)))]
  (<?? S (d/gc-storage conn yesterday)))
```

**Choosing a grace period:**
- Consider your longest-running reader process
- Add buffer time for safety (if longest job is 2 hours, use 4-6 hours)
- Balance storage costs against reader safety
- Monitor reader patterns before shortening grace periods

**Branch heads are always kept** regardless of the grace period—only intermediate snapshots are removed.

**So are the commits a kept commit builds on.** Most commit records hold only the change since an earlier commit after the last [checkpoint](./write-amplification.md#checkpoints-and-changes). A collection keeps the records a commit needs and their trees, at most 6 for each commit it keeps, even if they are older than the cutoff. A purge is always a checkpoint, so what it erased is not kept this way. A plain retraction erases nothing for certain, also where no history keeps the value (`:keep-history? false`, or an attribute with `:db/noHistory`): it can stay in these records and in the nodes of the indexes.

## Background collection

`datahike.gc/start-background-gc!` runs `gc-storage` in intervals, next to the writer
of the connection, and returns a function that stops it:

```clojure
(require '[datahike.gc :as gc])

(def stop! (gc/start-background-gc! conn {:interval-ms (* 60 60 1000)
                                          :history-window-ms (* 7 24 60 60 1000)}))
```

With `:history-window-ms` it also removes commits that are older, so that the nodes
only they refer to can go. Each run walks all reachable nodes.

## When to Run GC

- **After deleting branches**: Immediately reclaim storage
- **Periodic maintenance**: Weekly/monthly based on storage growth
- **Storage alerts**: When approaching capacity limits
- **Version cleanup**: After completing long-running migrations

## What Gets Deleted

GC removes:
- Old database snapshots older than the grace period
- Deleted branches and their snapshots
- Unreachable index nodes from old snapshots

GC preserves:
- All current branch heads (always)
- Snapshots created after the grace period
- All data on retained snapshots (GC doesn't delete data, only snapshots)

**Remember:** Actual erasure (GDPR / HIPAA / CCPA) requires [purging](./time_variance.md#data-purging) followed by a cutoff `d/gc-storage` sweep. Purge alone leaves the pre-purge commit reachable; GC alone doesn't delete data on a live snapshot.

## Durable roots

*Experimental.* Everything above rests on the collector seeing what is in flight, which it can only do inside its own process. Some work is too long for that to be enough, wherever it runs: a secondary-index backfill scanning a snapshot for an hour, a bulk import building trees for hours before it publishes them. For those, `datahike.gc-roots` lets a process persist a **root** in the store — a record the mark walks in addition to the branch heads, so a collector in *any* process keeps what it names.

A root protects only what a record names. That is the whole idea, and the whole limit:

- `:pin` — a copy of a commit record with its parents removed. Keeps that commit's trees, schema, secondary-index key-maps and the blobs its datoms name, and nothing older. For a long reader of an old snapshot.
- `:checkpoint` — a synthetic record in commit shape whose fields name *partial* state: the trees of a build in progress. For a long builder; republish it as the build advances.
- `:ref` — a commit record with its parents kept, so its ancestry is retained under the same `remove-before` gating as a branch. For durable references to old commits; permanent unless given a TTL.

```clojure
(require '[datahike.gc-roots :as roots])

(def id (<?? S (roots/pin! (d/db conn) {:note "report job" :ttl-ms (* 2 60 60 1000)})))
;; … hours of work against that snapshot …
(<?? S (roots/release! (d/db conn) id))
```

Roots carry a **lease**. A holder that dies must not pin forever, so an entry expires; the holder renews it (`renew!`, or `start-renewal!` for a background loop) at a fraction of its TTL, and the collector reaps an entry once it is past expiry by its own TTL again. A holder that finds its entry gone at renewal — reaped, or deleted by an older Datahike whose sweep does not know the registry — gets `:gc/root-lost` and must abandon what the root was protecting; `assert-live!` is the same check for the moment before publishing. Timestamps are wall-clock and only decide expiry; the sweep cutoff is unaffected.

What roots do not do: cover the milliseconds between "values written" and "record published" — no record exists yet, so that stays with the guard and the floor above.

With no roots declared, nothing changes: the registry key is never written and the mark is exactly what it was.
