import { beforeEach, describe, expect, test } from 'bun:test';
import { clearSyncHealthLog, syncHealthEvents } from '@absolutejs/sync/health';
import type { Sql } from 'postgres';
import { createPostgresChannelBus } from '../src/index';

/* Enough of postgres.js for the bus without a database: pg_notify loops back
 * to the listener, and listen can be told to fail. The real round trips are
 * in health.test.ts (test:integration). */
const fakeSql = (options: { listenFails?: unknown } = {}) => {
	let listener: ((payload: string) => void) | undefined;
	const tag = Object.assign(
		(strings: TemplateStringsArray, ...values: unknown[]) => {
			if (strings.join('?').toLowerCase().includes('pg_notify'))
				listener?.(String(values[1]));
			return Promise.resolve([]);
		},
		{
			listen: (_channel: string, next: (payload: string) => void) => {
				if (options.listenFails !== undefined)
					return Promise.reject(options.listenFails);
				listener = next;
				return Promise.resolve({ unlisten: () => Promise.resolve() });
			},
			unsafe: () => Promise.resolve([])
		}
	);
	return {
		deliver: (payload: string) => listener?.(payload),
		sql: tag as unknown as Sql
	};
};

const events = () =>
	syncHealthEvents('bus').map(
		(event) => `${event.key}:${event.ok ? 'ok' : event.kind}`
	);
const settle = () => new Promise((resolve) => setTimeout(resolve, 0));

beforeEach(() => clearSyncHealthLog());

describe('sync-bus-pg health recording (no database)', () => {
	test('a channel bus records subscribe, publish and receive', async () => {
		const fake = fakeSql();
		const bus = createPostgresChannelBus<{ n: number }>({
			listenerHealth: false,
			spill: 'never',
			sql: fake.sql
		});
		await bus.subscribe(() => {});
		await bus.publish({ n: 1 });
		await settle();
		expect(events()).toEqual(
			expect.arrayContaining([
				'pg.subscribe:ok',
				'pg.publish:ok',
				'pg.receive:ok'
			])
		);
	});

	test('unreadable payloads, failing handlers and a refused LISTEN are recorded', async () => {
		const fake = fakeSql();
		const bus = createPostgresChannelBus<{ n: number }>({
			listenerHealth: false,
			onError: () => {},
			spill: 'never',
			sql: fake.sql
		});
		await bus.subscribe(() => {
			throw new Error('handler failed');
		});
		fake.deliver('{not json');
		await bus.publish({ n: 1 });
		await settle();
		const refused = createPostgresChannelBus<{ n: number }>({
			listenerHealth: false,
			onError: () => {},
			spill: 'never',
			sql: fakeSql({
				listenFails: Object.assign(
					new Error('password authentication failed'),
					{ code: '28P01' }
				)
			}).sql
		});
		await expect(refused.subscribe(() => {})).rejects.toThrow();
		expect(events()).toEqual(
			expect.arrayContaining([
				'pg.receive:invalid',
				'pg.deliver:error',
				'pg.subscribe:credentials'
			])
		);
	});
});
