import { beforeEach, expect, test } from 'bun:test';
import { EventEmitter } from 'node:events';
import { clearSyncHealthLog, syncHealthEvents } from '@absolutejs/sync/health';
import { createPubSubReaction, type PubSubReactionOptions } from '../src';

beforeEach(() => clearSyncHealthLog());

const reaction = (process: PubSubReactionOptions['process']) => {
	const emitter = new EventEmitter();
	const subscription = Object.assign(emitter, { close: async () => {} });
	const source = createPubSubReaction({
		process,
		subscription:
			subscription as unknown as PubSubReactionOptions['subscription']
	});
	return { emitter, source };
};

const message = () => ({
	ack: () => {},
	attributes: {},
	data: Buffer.from('event'),
	id: 'm1',
	nack: () => {},
	publishTime: new Date()
});

test('a stream error is recorded by its gRPC code, even with no onError', async () => {
	const { emitter, source } = reaction(async () => {});
	await source.start(() => {});
	emitter.emit(
		'error',
		Object.assign(new Error('16 UNAUTHENTICATED: invalid credentials'), {
			code: 16
		})
	);
	const failed = syncHealthEvents('source').filter((event) => !event.ok);
	expect(failed.map((event) => [event.key, event.kind])).toEqual([
		['pubsub.stream', 'credentials']
	]);
	await source.stop();
});

test('processing is recorded: a success, then a failure that nacks', async () => {
	let fail = false;
	const { emitter, source } = reaction(async () => {
		if (fail) throw new Error('database unavailable');
	});
	await source.start(() => {});
	emitter.emit('message', message());
	await new Promise((resolve) => setTimeout(resolve, 0));
	fail = true;
	emitter.emit('message', message());
	await new Promise((resolve) => setTimeout(resolve, 0));
	const events = syncHealthEvents('source').map(
		(event) => `${event.key}:${event.ok ? 'ok' : event.kind}`
	);
	expect(events).toEqual(
		expect.arrayContaining([
			'pubsub.stream:ok',
			'pubsub.process:ok',
			'pubsub.process:error'
		])
	);
	await source.stop();
});
