# @absolutejs/sync-capacitor

Native persistence and lifecycle wiring for `@absolutejs/sync` applications
running in Capacitor. It stores confirmed rows, cursors, installation identity,
and the durable mutation outbox in one principal-partitioned SQLite database.

## Cutover to Sync 4.7

Stop all previous writers, including suspended app versions and scheduled jobs. Disable the old endpoint before switching. Run quarantineSyncNamespace for each legacy namespace under offline review with evidence of stopped workers. Clear cached rows and retain protected pending work. Verify completion or no effect independently with reviewSyncOperation. Only verified no effect permits reissue with fresh approval and a new operation ID.

Open a fresh opaque namespace per verified login. Pass tenant, actor, account, permissionRevision and sessionId from the authenticated host, a read lease of at most 24 hours, an AbortSignal and live verify checks. Use session.store for managed access. Use the same session identity across workers and derive sessionKey and durableMutations.scope independently from server credentials. Default to review unless the server atomically retains exact receipts for the entire retry window.

Await session.logout() on account change, signal every runtime and revoke server credentials. An offline runtime needs the host signal or lease expiry to notice remote revocation. Keep keys available for protected review. Never restore a retired namespace. Generated clients using only a namespace need migration before this upgrade.

## Foreground and background work

Use runCapacitorSyncWorker while JavaScript is available. Native scheduling and enrollment are described below.

```ts
import { createSyncClient, openSyncSession } from '@absolutejs/sync/client'
import { createCapacitorSyncLocalStore, createCapacitorSyncProtection, runCapacitorSyncWorker } from '@absolutejs/sync-capacitor'
const store = createCapacitorSyncLocalStore({protection:createCapacitorSyncProtection()})
const session = await openSyncSession({store,namespace,identity,verify,signal,readUntil})
const client = createSyncClient({url,socketTicket,durable:{session,namespace,store:session.store}})
await runCapacitorSyncWorker({session, endpoint, headers})
```

## Installed-data upgrades

`storageSchema` accepts the same generated `SyncLocalStoreSchema` or
component bundle used by
`createIndexedDbSyncLocalStore`. Before any foreground transaction begins, the
adapter migrates every principal's collections, durable mutations, and logical
schema marker inside one SQLite transaction. A transform failure or process
death rolls back the entire upgrade; a runtime older than the stored schema
fails closed.

Migration callbacks are synchronous and deterministic. They may replace or
delete persisted records, but cannot change a mutation's stable operation ID.
AbsoluteJS will generate and provision the plan for ordinary applications;
direct Capacitor integrations can pass it explicitly:

```ts
const store = createCapacitorSyncLocalStore({
	storageSchema: {
		version: 2,
		migrations: [
			{
				toVersion: 2,
				migrateCollection(record) {
					return {
						...record,
						rows: record.rows.map((row) => ({
							...(row as object),
							archived: false
						}))
					};
				}
			}
		]
	}
});
```

Absolute composes the app schema and every installed Sync pack into a
deterministic component bundle. SQLite tracks each component independently,
keeps removed-pack ledgers as orphan diagnostics, and migrates all records and
ledger updates in one transaction.

## Protected local data and quotas

AbsoluteJS automatically installs `createCapacitorSyncProtection()`. It creates
one random AES-256-GCM data key, seals that key in the existing iOS Keychain or
Android Keystore vault, and writes only authenticated ciphertext envelopes to
SQLite. Namespace, record kind, and collection/mutation name are authenticated
as associated data. The foreground adapter and both finite native workers use
the same versioned format; a missing key, changed identity, or modified record
fails closed. Direct Capacitor integrations opt in as shown above.

The generated `localData` policy also enforces memory-only records,
whole-projection expiry, deterministic eviction priority, and a logical
per-principal byte ceiling. Pending mutations are never evicted. When protected
data declares a memory-only fallback, browsers without an audited key provider
remain usable without writing that data to disk.

## Platform notes

- AbsoluteJS protects record payloads with AES-256-GCM rather than claiming the
  default SQLite connection is SQLCipher-encrypted. SQLite keys, namespaces,
  and ordering columns remain metadata; sensitive row and mutation payloads are
  ciphertext. Review platform encryption-export requirements before shipping.
- Web/PWA builds should use `createIndexedDbSyncLocalStore` from
  `@absolutejs/sync/client`; they do not need the plugin's WASM/web component.
- The adapter serializes transactions so an app cannot overlap two explicit
  transactions on the same Capacitor connection.

## License

Apache-2.0.
## Native-only delivery

Use Sync 4.7.1 or later in the 4.x line. Retire legacy jobs with AbsoluteBackgroundSync.clear(). The old plugin API cannot configure the new sender. Provision ManagedSyncWorker.install only in trusted native code, once per verified login or lease renewal. Pass the HTTPS origin (lowercase DNS host, no path or port), namespace, exact syncSessionKey string, readUntil in Unix milliseconds, durable receipt retry approval and a dedicated device credential. Android also takes the Context first. Use the default database and createCapacitorSyncProtection. The credential is an opaque 24–2048 character token stored in the Devices vault, separate from interactive Auth. Never copy it to a WebView.

Android uses WorkManager. On iOS call ManagedSyncWorker.register() before launch completes, enable background processing and add <bundle-id>.absolutejs.managed-sync to BGTaskSchedulerPermittedIdentifiers. Both operating systems choose wake times. Resume foreground Sync on launch. Revoke the device credential server-side, call ManagedSyncWorker.clear() and await session.logout() on logout. Renew enrollment before readUntil, capped at 24 hours.

Mount createNativeSyncBroker from @absolutejs/sync-capacitor/server on the two POST paths /sync/native/lease and /sync/native/send at the configured origin. Authenticate a current device credential and resolve the five verified identity fields. Implement issue with an unpredictable opaque token and durable storage of NativeGrant. Implement consume with an atomic delete returning the unexpired grant. Apply no logging of credentials or bodies, enforce rate limits and reject anonymous traffic. authorize must check live permission for every mutation and pull on both calls. dispatch receives the verified identity and original JSON for Sync's authenticated v2 endpoint. Keep sessionKey, durableMutations.scope and receipt persistence active there. The grant digest covers origin and exact body bytes. Lifetime is 30 seconds. Every retry needs a new grant.

The native engines execute packaged rules without loading page code. Each scan allows 512 entries per table and 4 MiB of encrypted records combined. Larger stores need foreground handling. Each wake sends up to 20 mutations and 20 complete id-keyed snapshots with a 1 MiB HTTP limit. It checks the session marker and claims before sending and committing. Only exact retry-enabled claims may resume after 60 seconds, up to five attempts. Other unresolved outcomes are held on the next eligible wake. Use reviewed recovery for held work. Native background changes become visible on foreground reload. Run the Native Sync workflow on the candidate before merging a release.
