import { test, expect } from 'bun:test';
import {
	openSyncSession,
	quarantineSyncNamespace
} from '@absolutejs/sync/client';
import {
	createCapacitorSyncLocalStore,
	runCapacitorSyncWorker
} from '../src/index';
import { createFakeSqliteConnection } from './support/fakeSqlite';
const fixture = () => {
	const db = createFakeSqliteConnection();
	const store = createCapacitorSyncLocalStore({
		connection: () => db,
		protection: {
			prepare: async () => ({
				id: 'offline-only',
				open: (s) => atob(s),
				seal: (s) => btoa(s)
			})
		}
	});
	const namespace = 'device';
	const open = () =>
		openSyncSession({
			store,
			namespace,
			signal: new AbortController().signal,
			identity: {
				tenant: 'a',
				actor: 'b',
				account: 'c',
				permissionRevision: '1',
				sessionId: 's'
			},
			verify: () => true,
			readUntil: Date.now() + 60000
		});
	return { store, namespace, open };
};
test('SQLite holds a single claimed operation across foreground and background owners', async () => {
	const { open, store, namespace } = fixture();
	const a = await open(),
		b = await open();
	const op = {
		name: 'send',
		operationId: 'id',
		args: { n: 1 },
		optimistic: [],
		inverse: [],
		attempts: 0,
		createdAt: 1
	};
	await a.store.transaction(namespace, 'readwrite', (tx) =>
		tx.putMutation(op)
	);
	const started = Promise.withResolvers<void>(),
		end = Promise.withResolvers<void>();
	let count = 0;
	const run = (session: typeof a) =>
		runCapacitorSyncWorker({
			session,
			endpoint: 'https://offline.invalid',
			fetch: async () => {
				count++;
				started.resolve();
				await end.promise;
				return {
					ok: true,
					status: 200,
					json: async () => ({
						version: 2,
						sessionKey: a.key,
						mutations: [{ operationId: 'id', status: 'ack' }],
						pulls: []
					})
				};
			}
		});
	const first = run(a);
	await started.promise;
	await run(b);
	end.resolve();
	expect((await first).acknowledged).toBe(1);
	expect(count).toBe(1);
	await a.store.transaction(namespace, 'readwrite', async (tx) => {
		await tx.putMutation({ ...op, operationId: 'next' });
		await tx.putCollection('cached', { version: 1, rows: [{ id: 1 }] });
	});
	await a.logout();
	await expect(
		b.store.transaction(namespace, 'readonly', (tx) => tx.listCollections())
	).rejects.toThrow();
	expect(
		await store.transaction(namespace, 'readonly', (tx) =>
			tx.listCollections()
		)
	).toEqual([]);
	expect(
		(
			await store.transaction(namespace, 'readonly', (tx) =>
				tx.getMutation('next')
			)
		)?.held
	).toBe(true);
	await expect(open()).rejects.toThrow();
});
test('old SQLite state requires reviewed adoption and a fresh namespace', async () => {
	const { store, namespace, open } = fixture();
	await store.transaction(namespace, 'readwrite', (tx) =>
		tx.putCollection('items', { version: 1, rows: [] })
	);
	await expect(open()).rejects.toThrow();
	await quarantineSyncNamespace({
		store,
		namespace,
		review: {
			operator: 'a',
			stopped: true,
			reason: 'migration',
			evidence: 'inventory'
		}
	});
	expect(
		await store.transaction(namespace, 'readonly', (tx) =>
			tx.listCollections()
		)
	).toEqual([]);
	await expect(open()).rejects.toThrow();
});
