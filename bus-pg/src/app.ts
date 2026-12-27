import { randomUUID } from 'node:crypto';
import {
	createReactiveHub,
	sync,
	type ReactiveHub,
	type SyncRequestContext
} from '@absolutejs/sync';
import {
	recordSyncFailure,
	recordSyncProblem,
	recordSyncSuccess
} from '@absolutejs/sync/health';
import postgres from 'postgres';

const MAX_TOPICS = 50;
const MAX_TOPIC_LENGTH = 200;
/* PostgreSQL refuses a notification of 8000 bytes or more. */
const MAX_NOTIFICATION_BYTES = 7900;
const RETRY_MS = 1_000;
const MAX_RETRY_MS = 30_000;
const IDLE_CONNECTION_SECONDS = 20;
const CONNECT_TIMEOUT_SECONDS = 10;
/* Bun.serve closes a connection that is quiet for 10 seconds unless told
 * otherwise, and every reconnect has the page ask for its data again. */
const HEARTBEAT_MS = 5_000;

export type AppLiveOptions = {
	/** The app's own database: a pooled address is fine. */
	connectionString: string;
	/** Apps sharing one database each need their own. */
	channel?: string;
	/** How long to keep listening after the last page leaves, so a reload
	 * doesn't cost a new connection. 30 seconds unless set. */
	idleListenerMs?: number;
	/** Where the listener connects, when it isn't the same address. LISTEN
	 * needs a direct connection; Neon's is worked out by itself. */
	listenConnectionString?: string;
	onError?: (error: unknown) => void;
};

export type AppLiveRouteOptions = {
	/**
	 * Which of the topics a browser asks for it may follow. Read who is signed
	 * in from the request and return only the topics that person may see.
	 * Prefix topics ("notes:*") never reach it.
	 */
	mayWatch: (
		topics: string[],
		context: SyncRequestContext
	) => string[] | Promise<string[]>;
	path?: string;
};

type Signal = { origin: string; topics: string[] };

/** Neon's pooled address ends the session after each transaction, and LISTEN
 * lives in the session: the same database without "-pooler" keeps it. */
export const directDatabaseUrl = (connectionString: string) => {
	const url = new URL(connectionString);
	if (url.hostname.endsWith('.neon.tech'))
		url.hostname = url.hostname.replace('-pooler.', '.');

	return url.toString();
};

const readSignal = (payload: string): Signal | undefined => {
	const value: unknown = JSON.parse(payload);
	if (value === null || typeof value !== 'object') return undefined;
	const { origin, topics } = value as Partial<Signal>;

	return typeof origin === 'string' &&
		Array.isArray(topics) &&
		topics.every((topic) => typeof topic === 'string')
		? { origin, topics }
		: undefined;
};

const checkTopic = (topic: string) => {
	if (!topic || topic.length > MAX_TOPIC_LENGTH || /[*,]/.test(topic))
		throw new TypeError(
			`A topic is 1 to ${MAX_TOPIC_LENGTH} characters without * or ,`
		);
};

/**
 * Tells open pages that something changed, on every server the app runs on.
 *
 * A signal says which topic changed and nothing else: the page asks for the
 * data again through the app's own routes, which check who is asking. So a
 * signal can be late, doubled or lost with a connection without showing
 * anyone the wrong data.
 *
 * It listens to the database only while a page is open. An idle listener
 * would keep a database that sleeps when unused awake, and billed.
 */
export const createAppLive = ({
	channel = 'absolutejs_app_live',
	connectionString,
	idleListenerMs = 30_000,
	listenConnectionString,
	onError = (error) => console.warn('[sync-bus-pg]', error)
}: AppLiveOptions) => {
	const origin = randomUUID();
	const connect = (address: string) =>
		postgres(address, {
			connect_timeout: CONNECT_TIMEOUT_SECONDS,
			idle_timeout: IDLE_CONNECTION_SECONDS,
			max: 1,
			onnotice: () => undefined,
			prepare: false
		});
	const sender = connect(connectionString);
	const listenAddress =
		listenConnectionString ?? directDatabaseUrl(connectionString);
	const local = createReactiveHub();
	/* One entry for each open page, by the topics it follows. */
	const pages = new Set<string[]>();
	let listener: ReturnType<typeof connect> | undefined;
	let starting = false;
	let connected = 0;
	let retryMs = RETRY_MS;
	let timer: ReturnType<typeof setTimeout> | undefined;
	let closed = false;

	const tellAll = () => {
		for (const topic of new Set([...pages].flat())) local.publish(topic);
	};
	const receive = (payload: string) => {
		let signal: Signal | undefined;
		try {
			signal = readSignal(payload);
		} catch {
			signal = undefined;
		}
		if (!signal) {
			recordSyncProblem('bus', 'pg.receive', 'invalid');

			return;
		}
		// Our own pages heard it from `changed`, without the round trip.
		if (signal.origin === origin) return;
		recordSyncSuccess('bus', 'pg.receive');
		for (const topic of signal.topics) local.publish(topic);
	};
	const later = (run: () => void, wait: number) => {
		clearTimeout(timer);
		timer = setTimeout(run, wait);
		timer.unref?.();
	};
	const stopWhenEmpty = () => {
		if (pages.size > 0) return;
		// The whole connection, not only LISTEN: nothing of it stays open.
		void listener?.end({ timeout: 1 });
		listener = undefined;
	};
	const start = async () => {
		if (closed || starting || listener || pages.size === 0) return;
		starting = true;
		const connection = connect(listenAddress);
		try {
			await connection.listen(channel, receive, () => {
				connected += 1;
				recordSyncSuccess('bus', 'pg.subscribe');
				// Whatever changed before this moment on another server was
				// said to nobody here: have every open page look again.
				tellAll();
			});
			listener = connection;
			retryMs = RETRY_MS;
		} catch (error) {
			void connection.end({ timeout: 0 });
			recordSyncFailure('bus', 'pg.subscribe', error);
			if (!closed) {
				onError(error);
				later(() => void start(), retryMs);
				retryMs = Math.min(retryMs * 2, MAX_RETRY_MS);
			}
		} finally {
			starting = false;
		}
		if (closed) void listener?.end({ timeout: 0 });
		else if (listener && pages.size === 0)
			later(stopWhenEmpty, idleListenerMs);
	};

	const hub: ReactiveHub = {
		publish: local.publish,
		subscribe: (topics, onEvent) => {
			const unsubscribe = local.subscribe(topics, onEvent);
			pages.add(topics);
			if (listener) clearTimeout(timer);
			void start();

			return () => {
				unsubscribe();
				pages.delete(topics);
				if (pages.size === 0) later(stopWhenEmpty, idleListenerMs);
			};
		},
		subscriberCount: local.subscriberCount
	};

	/**
	 * Say what changed, after the change is saved: never inside a transaction,
	 * or a page looks before there is anything new to see. It never throws.
	 * The change is already saved, and failing the request would only have
	 * someone make it again.
	 */
	const changed = async (...topics: string[]) => {
		try {
			topics.forEach(checkTopic);
			for (const topic of topics) local.publish(topic);
			const payload = JSON.stringify({ origin, topics });
			if (Buffer.byteLength(payload) > MAX_NOTIFICATION_BYTES)
				throw new RangeError('Too many topics in one change');
			await sender`select pg_notify(${channel}, ${payload})`;
			recordSyncSuccess('bus', 'pg.publish');
		} catch (error) {
			recordSyncFailure('bus', 'pg.publish', error);
			onError(error);
		}
	};

	/** The route browsers follow, mounted with `.use()`. */
	const route = ({
		mayWatch,
		path = '/api/live'
	}: AppLiveRouteOptions): ReturnType<typeof sync> =>
		sync({
			heartbeatMs: HEARTBEAT_MS,
			hub,
			path,
			resolveTopics: async (context) => {
				const asked = (context.query.topics ?? '')
					.split(',')
					.filter(
						(topic) =>
							topic !== '' &&
							topic.length <= MAX_TOPIC_LENGTH &&
							!topic.includes('*')
					)
					.slice(0, MAX_TOPICS);
				if (asked.length === 0) return [];
				const allowed = new Set(await mayWatch(asked, context));

				// Only what was asked for, whatever mayWatch returns.
				return asked.filter((topic) => allowed.has(topic));
			}
		});

	const close = async () => {
		closed = true;
		clearTimeout(timer);
		await Promise.all([listener?.end(), sender.end()]);
		listener = undefined;
	};

	return {
		changed,
		close,
		route,
		/** Open pages here, and whether other servers' changes reach them. */
		status: () => ({
			connections: connected,
			listening: listener !== undefined,
			pages: pages.size
		})
	};
};

export type AppLive = ReturnType<typeof createAppLive>;
