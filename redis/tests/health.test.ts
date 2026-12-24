import { beforeEach, expect, test } from 'bun:test';
import { clearSyncHealthLog, syncHealthEvents } from '@absolutejs/sync/health';
import { createRedisChannelBus, createRedisClusterBus } from '../src';

beforeEach(() => clearSyncHealthLog());

const events = () =>
	syncHealthEvents('bus').map(
		(event) => `${event.key}:${event.ok ? 'ok' : event.kind}`
	);

const fakeRedis = () => {
	let listener: ((message: string) => void) | undefined;
	return {
		deliver: (raw: string) => listener?.(raw),
		publisher: {
			publish: async (_channel: string, message: string) => {
				listener?.(message);
				return 1;
			}
		},
		subscriber: {
			subscribe: async (
				_channel: string,
				next: (message: string) => void
			) => {
				listener = next;
				return async () => {
					listener = undefined;
				};
			}
		}
	};
};

test('a channel bus records publish, subscribe and receive', async () => {
	const redis = fakeRedis();
	const bus = createRedisChannelBus<{ n: number }>(redis);
	await bus.subscribe(() => {});
	await bus.publish({ n: 1 });
	expect(events()).toEqual(
		expect.arrayContaining([
			'redis.subscribe:ok',
			'redis.publish:ok',
			'redis.receive:ok'
		])
	);
});

test('a cluster bus leaves publishes to the engine', async () => {
	const redis = fakeRedis();
	const bus = createRedisClusterBus({ ...redis, syntheticCluster: true });
	await bus.subscribe(() => {});
	await bus.publish({
		changes: [],
		originId: 'a',
		originVersion: 1
	} as never);
	expect(events()).not.toContain('redis.publish:ok');
});

test('unreadable payloads, failing handlers and refused subscribes are recorded', async () => {
	const redis = fakeRedis();
	const bus = createRedisChannelBus<{ n: number }>({
		...redis,
		onError: () => {}
	});
	await bus.subscribe(() => {
		throw new Error('handler failed');
	});
	redis.deliver('{not json');
	redis.deliver('{"n":1}');
	const refused = createRedisChannelBus<{ n: number }>({
		...redis,
		subscriber: {
			subscribe: async () => {
				throw new Error('NOAUTH Authentication required.');
			}
		}
	});
	await expect(refused.subscribe(() => {})).rejects.toThrow();
	expect(events()).toEqual(
		expect.arrayContaining([
			'redis.receive:invalid',
			'redis.deliver:error',
			'redis.subscribe:credentials'
		])
	);
});
