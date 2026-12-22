import type { ChangeSource } from '@absolutejs/sync/engine';
import {
	recordSyncFailure,
	recordSyncSuccess,
	syncFailure,
	type SyncFailureKind
} from '@absolutejs/sync/health';
import type { Message, Subscription } from '@google-cloud/pubsub';

/* Pub/Sub's streaming pull reports gRPC status codes as numbers, which no
 * text match reads: say what each means for `sync_source_reads`. */
const GRPC_KINDS: Readonly<Record<number, SyncFailureKind>> = {
	4: 'timeout', // DEADLINE_EXCEEDED
	5: 'schema', // NOT_FOUND: the subscription or topic doesn't exist
	7: 'permission', // PERMISSION_DENIED
	8: 'busy', // RESOURCE_EXHAUSTED
	9: 'rejected', // FAILED_PRECONDITION
	14: 'down', // UNAVAILABLE
	16: 'credentials' // UNAUTHENTICATED
};

const streamFailure = (error: unknown) => {
	const code =
		error instanceof Object ? Number(Reflect.get(error, 'code')) : NaN;
	const kind = GRPC_KINDS[code];
	return kind === undefined
		? error
		: syncFailure(kind, 'Pub/Sub streaming pull failed', { cause: error });
};

/** Host-owned SDK subscription, configured with bounded flow control.
 * The host supplies credentials, subscription identity, and durable processing.
 * The adapter never turns untrusted message fields into an authenticated actor.
 */
export type PubSubReactionOptions = {
	subscription: Pick<Subscription, 'on' | 'removeListener' | 'close'>;
	/** Resolve only after committing idempotent durable work. A failure nacks. */
	process: (
		message: Pick<Message, 'id' | 'data' | 'attributes' | 'publishTime'>
	) => Promise<void>;
	/** This adapter owns the supplied subscription by default. */
	closeOnStop?: boolean;
	onError?: (error: unknown) => void;
};

/** A lifecycle-owned StreamingPull reaction. SDK handles the stream, flow
 * control and lease extension. Ack follows durable processing; a crash between
 * commit and ack can redeliver, so process MUST deduplicate by message identity.
 * No provider polling and no direct collection emissions: database writes flow
 * through the application's normal Sync revision source.
 */
export const createPubSubReaction = (
	options: PubSubReactionOptions
): ChangeSource => {
	let running = false;
	let closed = false;
	let stopping: Promise<void> | undefined;
	const inFlight = new Set<Promise<void>>();
	const report = (error: unknown) => {
		try {
			options.onError?.(error);
		} catch {
			/* Diagnostics cannot prevent nack/drain. */
		}
	};
	// Recorded for `sync_source_reads`, so a stream that can't read (refused
	// credentials, a missing subscription) shows even without an onError.
	const onStreamError = (error: unknown) => {
		recordSyncFailure('source', 'pubsub.stream', streamFailure(error));
		report(error);
	};
	const onMessage = (message: Message) => {
		if (!running) {
			message.nack();
			return;
		}
		recordSyncSuccess('source', 'pubsub.stream');
		const work = (async () => {
			try {
				await options.process({
					id: message.id,
					data: message.data,
					attributes: message.attributes,
					publishTime: message.publishTime
				});
				message.ack();
				recordSyncSuccess('source', 'pubsub.process');
			} catch (error) {
				recordSyncFailure('source', 'pubsub.process', error);
				report(error);
				try {
					message.nack();
				} catch (error) {
					report(error);
				}
			}
		})();
		inFlight.add(work);
		void work.finally(() => inFlight.delete(work));
	};
	return {
		start() {
			if (closed || stopping)
				throw new Error(
					'Pub/Sub reaction has stopped; create a new reaction to reconnect'
				);
			if (running) return;
			running = true;
			options.subscription.on('error', onStreamError);
			options.subscription.on('message', onMessage);
		},
		stop() {
			if (stopping) return stopping;
			running = false;
			closed = true;
			options.subscription.removeListener('message', onMessage);
			stopping = (async () => {
				try {
					await Promise.allSettled([...inFlight]);
					if (options.closeOnStop !== false)
						await options.subscription.close();
				} finally {
					options.subscription.removeListener('error', onStreamError);
				}
			})();
			return stopping;
		}
	};
};
