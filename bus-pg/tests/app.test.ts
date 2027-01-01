import { afterAll, afterEach, beforeAll, expect, test } from 'bun:test';
import postgres from 'postgres';
import { createAppLive, directDatabaseUrl } from '../src/app';

/* A real PostgreSQL, reached through a proxy the outage test can cut. */
const PG_URL =
	process.env.SYNC_BUS_PG_TEST_URL ??
	'postgresql://postgres:postgres@localhost:54330/sync_bus_pg_tests';
const upstream = new URL(PG_URL);
type Pair = {
	other?: { end: () => void; write: (data: Uint8Array) => number };
};
const open = new Set<{ terminate: () => void }>();
const early = new WeakMap<object, Uint8Array[]>();
let up = true;
const proxy = Bun.listen<Pair>({
	hostname: '127.0.0.1',
	port: 0,
	socket: {
		close: (client) => {
			open.delete(client);
			client.data.other?.end();
		},
		data: (client, data) => {
			if (client.data.other) client.data.other.write(data);
			else early.get(client)?.push(Uint8Array.from(data));
		},
		open: (client) => {
			client.data = {};
			early.set(client, []);
			if (!up) {
				client.terminate();

				return;
			}
			open.add(client);
			void Bun.connect({
				hostname: upstream.hostname,
				port: Number(upstream.port || 5432),
				socket: {
					close: () => {
						client.end();
					},
					data: (_, data) => {
						client.write(data);
					},
					open: (server) => {
						for (const data of early.get(client) ?? [])
							server.write(data);
						client.data.other = server;
					}
				}
			});
		}
	}
});
const url = new URL(PG_URL);
url.hostname = '127.0.0.1';
url.port = String(proxy.port);

const lives: ReturnType<typeof createAppLive>[] = [];
const servers: { stop: (force?: boolean) => unknown }[] = [];
const admin = postgres(PG_URL, { max: 1 });
const channel = `live_${crypto.randomUUID().slice(0, 8)}`;
const listeners = async () =>
	(
		await admin`select 1 from pg_stat_activity where query ilike ${`listen "${channel}%`}`
	).length;
const until = async (check: () => boolean | Promise<boolean>, what: string) => {
	for (let tries = 0; tries < 200; tries += 1) {
		if (await check()) return;
		await Bun.sleep(50);
	}
	throw new Error(`Never happened: ${what}`);
};

/** One server of the app: a page may follow only its own person's topics. */
const start = (extra: Partial<Parameters<typeof createAppLive>[0]> = {}) => {
	const errors: unknown[] = [];
	const live = createAppLive({
		channel,
		connectionString: url.toString(),
		onError: (error) => errors.push(error),
		...extra
	});
	const app = live.route({
		mayWatch: (topics, { request }) =>
			topics.filter(
				(topic) => topic === `notes:${request.headers.get('x-person')}`
			)
	});
	const server = Bun.serve({ fetch: app.fetch, idleTimeout: 0, port: 0 });
	lives.push(live);
	servers.push(server);

	return { errors, live, origin: server.url.origin };
};
// A read may split an SSE line or a UTF-8 character, or contain several events.
const topicReader = (heard: string[]) => {
	const decoder = new TextDecoder();
	let partial = '';
	return (chunk: Uint8Array) => {
		const lines = (partial + decoder.decode(chunk, { stream: true })).split(
			'\n'
		);
		partial = lines.pop()!;
		for (const line of lines) {
			if (line.startsWith('data: {'))
				heard.push(JSON.parse(line.slice(6)).topic);
		}
	};
};

test('live page reader keeps fragmented Unicode topics and coalesced events', () => {
	const heard: string[] = [];
	const read = topicReader(heard);
	const message = new TextEncoder().encode('data: {"topic":"notes:🌱"}\n\n');
	for (const byte of message) read(Uint8Array.of(byte));
	read(
		new TextEncoder().encode(
			'event: heartbeat\ndata: 123\n\ndata: {"topic":"a"}\n\ndata: {"topic":"b"}\n\n'
		)
	);
	expect(heard).toEqual(['notes:🌱', 'a', 'b']);
});

const follow = async (origin: string, topics: string, person = 'ann') => {
	const control = new AbortController();
	const response = await fetch(
		`${origin}/api/live?topics=${encodeURIComponent(topics)}`,
		{ headers: { 'x-person': person }, signal: control.signal }
	);
	const heard: string[] = [];
	const read = async () => {
		const accept = topicReader(heard);
		const reader = response.body!.getReader();
		for (;;) {
			const { done, value } = await reader.read();
			if (done) return;
			accept(value);
		}
	};
	read().catch(() => undefined);
	await until(() => heard.length > 0, 'the open event');
	heard.length = 0;

	return { heard, leave: () => control.abort() };
};

beforeAll(async () => {
	await admin`select 1`;
});
afterEach(async () => {
	up = true;
	for (const server of servers.splice(0)) server.stop(true);
	await Promise.all(lives.splice(0).map((live) => live.close()));
});
afterAll(async () => {
	proxy.stop(true);
	await admin.end();
});

test('a change on one server reaches pages on another, once', async () => {
	const [here, there] = [start(), start()];
	const near = await follow(here.origin, 'notes:ann');
	const far = await follow(there.origin, 'notes:ann');
	await until(() => there.live.status().listening, 'listening');
	await until(() => here.live.status().listening, 'listening');
	await Bun.sleep(100);
	near.heard.length = 0;
	far.heard.length = 0;
	await here.live.changed('notes:ann');
	await until(() => far.heard.length > 0, 'the other server hearing it');
	await Bun.sleep(150);
	expect(near.heard).toEqual(['notes:ann']);
	expect(far.heard).toEqual(['notes:ann']);
});

test('a page hears only what its person may watch', async () => {
	const { live, origin } = start();
	const bob = await follow(origin, 'notes:ann,notes:*,*,notes:bob', 'bob');
	await until(() => live.status().listening, 'listening');
	await Bun.sleep(100);
	bob.heard.length = 0;
	await live.changed('notes:ann');
	await live.changed('notes:bob');
	await until(() => bob.heard.length > 0, 'his own topic');
	await Bun.sleep(100);
	expect(bob.heard).toEqual(['notes:bob']);
	const nobody = await follow(origin, 'notes:ann', 'eve');
	await live.changed('notes:ann');
	await Bun.sleep(150);
	expect(nobody.heard).toEqual([]);
});

test('nothing listens to the database unless a page is open', async () => {
	const { live, origin } = start({ idleListenerMs: 200 });
	await live.changed('notes:ann');
	expect(await listeners()).toBe(0);
	const page = await follow(origin, 'notes:ann');
	await until(async () => (await listeners()) === 1, 'one listener');
	const second = await follow(origin, 'notes:ann');
	page.leave();
	await Bun.sleep(500);
	expect(await listeners()).toBe(1);
	second.leave();
	await until(async () => (await listeners()) === 0, 'the listener leaving');
	expect(live.status()).toMatchObject({ listening: false, pages: 0 });
	// And again, for the next visitor.
	const next = await follow(origin, 'notes:ann');
	await until(async () => (await listeners()) === 1, 'listening again');
	next.leave();
});

test('after an outage every open page looks again, and hears new changes', async () => {
	const [here, there] = [start(), start({ connectionString: PG_URL })];
	const page = await follow(here.origin, 'notes:ann');
	await until(() => here.live.status().listening, 'listening');
	await Bun.sleep(100);
	page.heard.length = 0;
	up = false;
	for (const client of open) client.terminate();
	await Bun.sleep(300);
	await there.live.changed('notes:ann');
	await Bun.sleep(2500);
	expect(page.heard).toEqual([]);
	up = true;
	await until(() => page.heard.length > 0, 'catching up');
	expect(page.heard).toEqual(['notes:ann']);
	await there.live.changed('notes:ann');
	await until(() => page.heard.length > 1, 'a change after the outage');
}, 20_000);

test('a database that is down when the first page opens is tried again', async () => {
	up = false;
	const { errors, live, origin } = start();
	const page = await follow(origin, 'notes:ann');
	await until(() => errors.length > 0, 'the failed connection');
	// The change is saved already: saying so may fail, the request may not.
	await live.changed('notes:ann');
	expect(page.heard).toEqual(['notes:ann']);
	up = true;
	await until(() => live.status().listening, 'listening once it is back');
}, 20_000);

test('a quiet page stays connected on a server with default settings', async () => {
	const { live } = start();
	const app = live.route({ mayWatch: (topics) => topics });
	const server = Bun.serve({ fetch: app.fetch, port: 0 });
	servers.push(server);
	const page = await follow(server.url.origin, 'notes:ann');
	await Bun.sleep(13_000);
	await live.changed('notes:ann');
	await until(() => page.heard.length > 0, 'a change after a quiet spell');
}, 20_000);

test('a topic nobody could follow is reported, not thrown', async () => {
	const { errors, live } = start();
	await live.changed('notes:*');
	await live.changed('');
	await live.changed(
		...Array.from({ length: 100 }, (_, i) => `${i}`.padEnd(150, 'x'))
	);
	expect(errors).toHaveLength(3);
});

test('listens at the direct address of a pooled Neon database', () => {
	expect(
		directDatabaseUrl(
			'postgresql://u:p@ep-calm-1-pooler.us-east-2.aws.neon.tech/db?sslmode=require'
		)
	).toBe(
		'postgresql://u:p@ep-calm-1.us-east-2.aws.neon.tech/db?sslmode=require'
	);
	expect(directDatabaseUrl('postgres://u:p@my-pooler.example.com/db')).toBe(
		'postgres://u:p@my-pooler.example.com/db'
	);
});
