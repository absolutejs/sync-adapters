/** Sync 4.10 live clusters use journal wakeups and diagnostic probes only. Generic channels remain independent. */

import type { ClusterBus, ClusterMessage } from '@absolutejs/sync/engine';
import {
	recordSyncFailure,
	recordSyncProblem,
	recordSyncSuccess
} from '@absolutejs/sync/health';

/**
 * Minimal Redis publisher contract. Both `ioredis` and `node-redis` v4
 * structurally satisfy this (`publish(channel, message)` is the
 * canonical signature; both return a Promise that resolves to the
 * number of subscribers that received the message).
 */
export type RedisPublisher = {
	publish: (channel: string, message: string) => Promise<number | unknown>;
};

/**
 * Minimal Redis subscriber contract. The shape diverges between
 * ioredis (EventEmitter-based) and node-redis (callback-based);
 * `RedisSubscriber` is the lowest-common-denominator:
 *
 *   - `subscribe(channel, listener)` registers `listener` for messages
 *     on `channel` AND returns an unsubscribe function. The listener
 *     receives the raw message string.
 *
 * The README shows how to wrap ioredis (where you'd call
 * `subscriber.on('message', handler)` once and route by channel) and
 * node-redis (where `subscribe(channel, listener)` is the SDK call
 * directly).
 */
export type RedisSubscriber = {
	subscribe: (
		channel: string,
		listener: (message: string) => void
	) => Promise<() => Promise<void>>;
};

export type CreateRedisClusterBusOptions = {
	/** Direct row transport for isolated offline fixtures only. */
	syntheticCluster?: true;
	/** The Redis client used for `publish()` calls. */
	publisher: RedisPublisher;
	/** The Redis subscriber. MUST be a dedicated connection (a
	 *  `duplicate()` of your main client) — Redis forbids other
	 *  commands on a subscribed connection. */
	subscriber: RedisSubscriber;
	/**
	 * Channel name. Defaults to `'absolutejs_sync_cluster'`. Two
	 * engines on the same Redis can scope themselves to different
	 * channels by overriding this.
	 */
	channel?: string;
	/**
	 * Called when message parsing / delivery fails. Defaults to
	 * `console.warn`. Note that Redis pub/sub doesn't surface delivery
	 * failures on the publisher side — `publish()` resolves to the
	 * count of subscribers that received the message (or 0); a 0 count
	 * does NOT fire onError (Redis treats "no subscribers" as success).
	 */
	onError?: (error: unknown) => void;
};

/**
 * Cumulative metrics since `createRedisClusterBus()`. Same shape
 * style as `sync-bus-pg`'s — minus the spill-table fields (Redis
 * has no equivalent).
 */
export type RedisClusterBusMetrics = {
	published: number;
	received: number;
	publishErrors: number;
	subscribeErrors: number;
	/**
	 * Cumulative count of subscribers reached on the publisher side.
	 * Returned by Redis's PUBLISH. Use it as a rough "is the cluster
	 * still wired up" signal — a drop to 0 when you expect peers means
	 * subscribers disconnected (replication lag, network partition).
	 */
	totalSubscribersReached: number;
};

export type RedisClusterBus = ClusterBus & {
	metrics: () => RedisClusterBusMetrics;
};

/** Payload-agnostic fan-out using the same Redis pub/sub transport. Messages
 * are at-most-once; durable commands and effects belong in `@absolutejs/queue`. */
export type RedisChannelBus<Message> = {
	metrics: () => RedisClusterBusMetrics;
	publish: (message: Message) => Promise<void>;
	subscribe: (
		onMessage: (message: Message) => void
	) => Promise<() => Promise<void>>;
};

/* Recorded for `sync_bus` in @absolutejs/sync/health. A cluster bus's
 * publishes are recorded by the engine that calls them; a channel bus has no
 * engine around it, so it records its own. */
const createRedisBus = <Message>(
	options: CreateRedisClusterBusOptions,
	recordPublish: boolean
): RedisChannelBus<Message> => {
	const liveCluster = !recordPublish && options.syntheticCluster !== true;
	const checked = (value: Message): Message => {
		if (!liveCluster) return value;
		const input = value as unknown as ClusterMessage;
		const valid = (s: unknown) =>
			typeof s === 'string' && s.trim() !== '' && s.length <= 256;
		if (
			!input ||
			!valid(input.origin) ||
			!Array.isArray(input.changes) ||
			input.changes.length !== 0 ||
			Object.keys(input).some(
				(k) => !['origin', 'changes', 'probe'].includes(k)
			)
		)
			throw Error('Expected a journal wakeup');
		const p = input.probe;
		if (p === undefined)
			return { origin: input.origin, changes: [] } as Message;
		if (
			!p ||
			!['request', 'reply'].includes(p.type) ||
			![p.id, p.sender, p.runtime].every(valid)
		)
			throw Error('Invalid cluster probe');
		return {
			origin: input.origin,
			changes: [],
			probe: {
				type: p.type,
				id: p.id,
				sender: p.sender,
				runtime: p.runtime
			}
		} as Message;
	};
	const channel = options.channel ?? 'absolutejs_sync_cluster';
	const onError =
		options.onError ?? ((error) => console.warn('[sync-bus-redis]', error));

	const counters: RedisClusterBusMetrics = {
		publishErrors: 0,
		published: 0,
		received: 0,
		subscribeErrors: 0,
		totalSubscribersReached: 0
	};

	return {
		metrics: () => ({ ...counters }),
		publish: async (message: Message): Promise<void> => {
			try {
				const serialized = JSON.stringify(checked(message));
				const result = await options.publisher.publish(
					channel,
					serialized
				);
				if (typeof result === 'number') {
					counters.totalSubscribersReached += result;
				}
				counters.published += 1;
				if (recordPublish) recordSyncSuccess('bus', 'redis.publish');
			} catch (error) {
				counters.publishErrors += 1;
				if (recordPublish)
					recordSyncFailure('bus', 'redis.publish', error);
				throw error;
			}
		},
		subscribe: async (
			onMessage: (message: Message) => void
		): Promise<() => Promise<void>> => {
			let active = true;
			const listener = (raw: string): void => {
				if (!active) return;
				let parsed: Message;
				try {
					parsed = JSON.parse(raw) as Message;
				} catch (error) {
					// A peer published something this bus can't read.
					counters.subscribeErrors += 1;
					recordSyncProblem('bus', 'redis.receive', 'invalid');
					onError(error);
					return;
				}
				counters.received += 1;
				recordSyncSuccess('bus', 'redis.receive');
				try {
					onMessage(checked(parsed));
				} catch (error) {
					// The message arrived but couldn't be applied here.
					counters.subscribeErrors += 1;
					recordSyncFailure('bus', 'redis.deliver', error);
					onError(error);
				}
			};
			try {
				const unsubscribe = await options.subscriber.subscribe(
					channel,
					listener
				);
				recordSyncSuccess('bus', 'redis.subscribe');
				return async () => {
					if (!active) return;
					active = false;
					await unsubscribe();
				};
			} catch (error) {
				counters.subscribeErrors += 1;
				recordSyncFailure('bus', 'redis.subscribe', error);
				throw error;
			}
		}
	};
};

export const createRedisChannelBus = <Message>(
	options: CreateRedisClusterBusOptions
): RedisChannelBus<Message> => createRedisBus<Message>(options, true);

export const createRedisClusterBus = (
	options: CreateRedisClusterBusOptions
): RedisClusterBus => createRedisBus<ClusterMessage>(options, false);
