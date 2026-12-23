import { syncSessionKey, type SyncIdentity } from '@absolutejs/sync/client';

export type NativeGrant = Readonly<{
	identity: SyncIdentity;
	digest: string;
	expiresAt: number;
}>;
export type NativeBrokerOptions = {
	origin: string;
	/** Authenticate the dedicated device credential and resolve current server scope. */
	authenticate: (deviceCredential: string) => Promise<SyncIdentity>;
	/** Persist this grant atomically under a fresh, opaque random token. */
	issue: (grant: NativeGrant) => Promise<string>;
	/** Atomic take. Reject expired, unknown and previously consumed tokens. */
	consume: (token: string) => Promise<NativeGrant>;
	/** Check device revocation, current identity revision and every operation. */
	authorize: (
		identity: SyncIdentity,
		batch: Readonly<Record<string, unknown>>,
		phase: 'lease' | 'send'
	) => Promise<boolean>;
	/** Run Sync's authenticated headless endpoint with this verified scope and exact JSON. */
	dispatch: (identity: SyncIdentity, body: string) => Promise<unknown>;
};
const tokenPattern = /^[a-zA-Z0-9._~-]{24,2048}$/;
const limit = 1048576;
async function read(request: Request) {
	if (!request.body) throw Error();
	const reader = request.body.getReader(),
		buffer = new Uint8Array(limit);
	let used = 0;
	try {
		for (;;) {
			const { done, value } = await reader.read();
			if (done) break;
			if (value.length > limit - used) {
				void reader.cancel().catch(() => {});
				throw Error();
			}
			buffer.set(value, used);
			used += value.length;
		}
	} finally {
		reader.releaseLock();
	}
	return new TextDecoder('utf-8', { fatal: true, ignoreBOM: true }).decode(
		buffer.subarray(0, used)
	);
}
export function createNativeSyncBroker(options: NativeBrokerOptions) {
	if (
		new URL(options.origin).origin !== options.origin ||
		!options.origin.startsWith('https://')
	)
		throw Error('HTTPS origin required');
	return async (request: Request) => {
		try {
			const lease = request.url === options.origin + '/sync/native/lease';
			if (
				(!lease &&
					request.url !== options.origin + '/sync/native/send') ||
				request.method !== 'POST' ||
				request.signal.aborted
			)
				throw Error();
			const token = request.headers
				.get('authorization')
				?.match(/^Bearer ([a-zA-Z0-9._~-]{24,2048})$/)?.[1];
			if (!token) throw Error();
			const body = await read(request);
			const batch = JSON.parse(body);
			if (
				batch.version !== 2 ||
				!Array.isArray(batch.mutations) ||
				!Array.isArray(batch.pulls) ||
				batch.mutations.length > 20 ||
				batch.pulls.length > 20 ||
				!(batch.mutations.length + batch.pulls.length)
			)
				throw Error();
			const digest = Array.from(
				new Uint8Array(
					await crypto.subtle.digest(
						'SHA-256',
						new TextEncoder().encode(options.origin + '\n' + body)
					)
				),
				(b) => b.toString(16).padStart(2, '0')
			).join('');
			const grant = lease ? undefined : await options.consume(token);
			if (
				!lease &&
				(!grant ||
					grant.digest !== digest ||
					!Number.isSafeInteger(grant.expiresAt) ||
					grant.expiresAt <= Date.now() ||
					grant.expiresAt > Date.now() + 30000)
			)
				throw Error();
			const identity = Object.freeze({
				...(lease ? await options.authenticate(token) : grant!.identity)
			});
			const key = syncSessionKey(identity);
			if (
				key !== batch.sessionKey ||
				(await options.authorize(
					identity,
					batch,
					lease ? 'lease' : 'send'
				)) !== true ||
				request.signal.aborted
			)
				throw Error();
			let result: unknown;
			if (lease) {
				const expiresAt = Date.now() + 30000;
				const issued = await options.issue({
					identity,
					digest,
					expiresAt
				});
				if (
					typeof issued !== 'string' ||
					!tokenPattern.test(issued) ||
					issued === token
				)
					throw Error();
				result = { token: issued, expiresAt };
			} else {
				if (grant!.expiresAt <= Date.now()) throw Error();
				result = await options.dispatch(identity, body);
				if (
					!result ||
					typeof result !== 'object' ||
					Reflect.get(result, 'sessionKey') !== key ||
					Reflect.get(result, 'version') !== 2
				)
					throw Error();
			}
			const bytes = new TextEncoder().encode(JSON.stringify(result));
			if (bytes.length > limit) throw Error();
			return new Response(bytes, {
				headers: {
					'Content-Type': 'application/json',
					'Cache-Control': 'no-store'
				}
			});
		} catch {
			return new Response(null, { status: 403 });
		}
	};
}
