import { RedisClient } from 'bun';
import { test, expect } from 'bun:test';
import { createRedisClusterBus } from '../src';
const url = process.env.SYNC_REDIS_TEST_URL;
test.skipIf(!url)(
	'Redis receives journal wakeups on a dedicated subscriber',
	async () => {
		const pub = new RedisClient(url!),
			sub = new RedisClient(url!);
		try {
			const bus = createRedisClusterBus({
				channel: crypto.randomUUID(),
				publisher: pub,
				subscriber: {
					subscribe: async (channel, listener) => {
						await sub.subscribe(channel, listener);
						return async () => {
							await sub.unsubscribe(channel);
						};
					}
				}
			});
			const wake = { changes: [], origin: 'replica' };
			const seen = Promise.withResolvers<unknown>();
			const off = await bus.subscribe((m) => seen.resolve(m));
			await bus.publish(wake);
			expect(await seen.promise).toEqual(wake);
			await off();
		} finally {
			pub.close();
			sub.close();
		}
	}
);
