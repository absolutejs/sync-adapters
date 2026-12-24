import { afterAll, beforeEach, describe, expect, test } from 'bun:test';
import { clearSyncHealthLog, syncHealthEvents } from '@absolutejs/sync/health';
import postgres from 'postgres';
import {
	createPostgresChannelBus,
	createPostgresClusterBus
} from '../src/index';

const PG_URL =
	process.env.SYNC_BUS_PG_TEST_URL ??
	'postgresql://postgres:postgres@localhost:54330/sync_bus_pg_tests';
const sql = postgres(PG_URL, { max: 10 });
afterAll(() => sql.end());
beforeEach(() => clearSyncHealthLog());

const settle = () => new Promise((resolve) => setTimeout(resolve, 200));
const keys = (ok: boolean) =>
	syncHealthEvents('bus')
		.filter((event) => event.ok === ok)
		.map((event) => `${event.key}:${event.kind}`);

describe('sync-bus-pg records sync_bus', () => {
	test('a channel bus records its publishes, subscribe and receives', async () => {
		const channel = `health_${crypto.randomUUID().replaceAll('-', '')}`;
		const bus = createPostgresChannelBus<{ n: number }>({
			channel,
			listenerHealth: false,
			sql
		});
		const received: number[] = [];
		const unsubscribe = await bus.subscribe((message) => {
			received.push(message.n);
		});
		await bus.publish({ n: 1 });
		await settle();
		expect(received).toEqual([1]);
		expect(keys(true)).toEqual(
			expect.arrayContaining([
				'pg.subscribe:success',
				'pg.publish:success',
				'pg.receive:success'
			])
		);
		await unsubscribe();
	});

	test('a cluster bus leaves publishes to the engine', async () => {
		const channel = `health_${crypto.randomUUID().replaceAll('-', '')}`;
		const bus = createPostgresClusterBus({
			syntheticCluster: true,
			channel,
			listenerHealth: false,
			sql
		});
		const unsubscribe = await bus.subscribe(() => {});
		await bus.publish({
			changes: [],
			originId: 'other',
			originVersion: 1
		} as never);
		await settle();
		expect(keys(true)).not.toContain('pg.publish:success');
		await unsubscribe();
	});

	test('a payload this bus cannot read is invalid, and a failing handler is a delivery failure', async () => {
		const channel = `health_${crypto.randomUUID().replaceAll('-', '')}`;
		const bus = createPostgresChannelBus<{ n: number }>({
			channel,
			listenerHealth: false,
			onError: () => {},
			sql
		});
		const unsubscribe = await bus.subscribe(() => {
			throw new Error('handler failed');
		});
		await sql`select pg_notify(${channel}, ${'{not json'})`;
		await bus.publish({ n: 2 });
		await settle();
		expect(keys(false)).toEqual(
			expect.arrayContaining(['pg.receive:invalid', 'pg.deliver:error'])
		);
		await unsubscribe();
	});

	test('vacuum is recorded', async () => {
		const bus = createPostgresChannelBus<{ n: number }>({
			listenerHealth: false,
			sql
		});
		await bus.vacuum();
		expect(keys(true)).toContain('pg.vacuum:success');
	});
});
