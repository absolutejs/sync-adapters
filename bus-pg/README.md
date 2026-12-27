# @absolutejs/sync-bus-pg

## Journal migration

Use Sync 4.10 or later in the 4.x line. Stop old writers, switch to an isolated channel and follow the [journal cutover](https://github.com/absolutejs/sync#transactional-clusters-in-410). Pass journal, journalTenant, sessionKey and authorizeSession to each engine and use durableMutations for writes. The cluster adapter accepts empty wakeups and bounded diagnostic probes only. Never put personal data in an instance ID. Use syntheticCluster on both engine and adapter only for offline legacy tests. Generic channel buses retain their existing payload API.

## Install

```bash
bun add @absolutejs/sync-bus-pg postgres
```

## Use

```ts
import postgres from 'postgres';
import { createSyncEngine } from '@absolutejs/sync/engine';
import { createPostgresClusterBus } from '@absolutejs/sync-bus-pg';

const sql = postgres(process.env.DATABASE_URL!);
const engine = createSyncEngine({
	journal,
	journalTenant,
	sessionKey,
	authorizeSession,
	durableMutations
});
// ...registerReader/Writer/Reactive/Mutation as usual...

const bus = createPostgresClusterBus({ sql });
await engine.connectCluster(bus);
```

Every instance of your Elysia app does the same. A mutation committed on instance A now fans out to subscribers on B/C/... via Postgres `pg_notify`.

## Live pages for an app

`createAppLive` tells open pages that something changed, on every server the app runs on. A signal carries a topic and no data: the page asks for the data again through the app's own routes, which check who is asking.

```ts
import { createAppLive } from '@absolutejs/sync-bus-pg/app';

const live = createAppLive({ connectionString: process.env.DATABASE_URL! });

app.use(
	live.route({
		// Return only the topics this person may see.
		mayWatch: async (topics, { cookies }) => {
			const user = await signedInUser(cookies);
			return topics.filter((topic) => topic === `notes:${user?.id}`);
		}
	})
);

// After the change is saved, never inside the transaction:
await live.changed(`notes:${user.id}`);
```

```ts
import { createSyncSubscriber } from '@absolutejs/sync/client';

createSyncSubscriber({
	onEvent: refetchNotes, // also on every (re)connect, which is when to catch up
	shared: true,
	topics: [`notes:${user.id}`],
	url: '/api/live'
});
```

- It connects a listener when the first page opens and closes it 30 seconds after the last one leaves, so a database that sleeps when unused still does.
- After a lost connection every open page is told to look again.
- `changed` never throws: the change is already saved. Failures go to `onError` and the `sync_bus` health check.
- `LISTEN` needs a direct connection. Neon's is worked out from a pooled address; for another pooler pass `listenConnectionString`.
- Permission is checked when a page connects. A page that stays open after access ends still hears that something changed, and gets nothing when it asks for the data.

## Options

```ts
createPostgresClusterBus({
	sql, // your postgres client
	channel: 'absolutejs_sync_cluster', // override to scope multiple engines on the same PG
	spill: 'never', // forced on live journal channels
	listenerHealth: {
		// optional; these are the defaults
		probeIntervalMs: 15_000,
		probeTimeoutMs: 5_000
	},
	onError: (e) => log.warn(e) // listener-side errors
});
```

Generic channel and synthetic fixture `spill` strategies:

- **`'overflow'`** (default) — inline JSON when small, table-backed when oversized. Best for typical workloads.
- **`'always'`** — every message goes through the `sync_cluster_spill` table (durable, slightly slower; useful when you want every cross-instance change to survive a NOTIFY drop).
- **`'never'`** — throws if a message exceeds the inline budget. Useful in tests to assert payload-size discipline.

## Listener health and reconnects

postgres.js automatically recreates its dedicated listener connection and
reissues `LISTEN` after a disconnect. A query-pool health check cannot prove
that recovery has completed, so this adapter also sends a private probe through
the full `pg_notify` → dedicated listener path every 15 seconds.

```ts
const health = bus.listenerHealth();
// {
//   state: 'connected' | 'connecting' | 'reconnecting' | 'idle',
//   activeSubscriptions, connections, reconnects,
//   probeAttempts, probeSuccesses, probeFailures,
//   lastConnectedAt, lastProbeAttemptAt,
//   lastProbeSucceededAt, lastProbeFailedAt
// }

const receivingNotifications = await bus.probeListener();
```

Probe envelopes never reach application callbacks and do not inflate message
publish/receive counters. Monitoring starts with the first subscription and
stops with the last unsubscribe. Set `listenerHealth: false` only when another
owner calls `probeListener()` on its own cadence.

### Health checks

With `@absolutejs/sync` 4.4 or later, the bus records into `sync_bus` from
`@absolutejs/sync/health`:

- subscribing (`pg.subscribe`);
- the listener self-probe (`pg.listener`: a timeout when the probe never comes
  back, or why sending it failed);
- received messages (`pg.receive`: a payload it can't read is `invalid`, a
  spill row already vacuumed is `expired`);
- your handler throwing (`pg.deliver`);
- vacuum (`pg.vacuum`).

A channel bus also records its publishes (`pg.publish`). A cluster bus leaves
publishes to the engine, which records each one.

## Vacuum for generic channels and fixtures

Oversized messages spill to `sync_cluster_spill`. Rows aren't auto-deleted on consume (every listener on the channel needs to read them, including the publisher's own listener which fetches but doesn't double-apply via the engine's `origin` filter). Sweep periodically:

```ts
import { defineSchedule } from '@absolutejs/sync/engine';

engine.registerSchedule(
	defineSchedule({
		name: 'vacuum-cluster-spill',
		pattern: '*/5 * * * *', // every 5 minutes
		run: async () => {
			const pruned = await bus.vacuum(60_000); // older than 60s
			console.log(`pruned ${pruned} spill rows`);
		}
	})
);
```

For workloads where messages stay small (the common case), the spill table never gets touched and `vacuum()` always returns 0.

## License

Apache License 2.0. See [LICENSE](./LICENSE).

## Check configuration

Run `absolute doctor --sync-bus-pg` with Doctor 0.17. Supply a postgres.js
client as sql. Doctor checks the driver version, channel, spill strategy
and listener health intervals offline. Use createPostgresClusterBus for
engine.connectCluster. The channel bus implements the messaging contract.
