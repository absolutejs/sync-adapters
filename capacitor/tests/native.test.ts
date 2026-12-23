import { test, expect } from 'bun:test';
import { createNativeSyncBroker, type NativeGrant } from '../src/server';
import { syncSessionKey } from '@absolutejs/sync/client';
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
test('the same offline contract runs in both native engines', () => {
	const code = (name: string) =>
		readFileSync(join(import.meta.dir, '../native', name + '.js'), 'utf8');
	expect(eval(code('protocol').split('export {')[0] + code('fixture'))).toBe(
		'ok'
	);
});
test('device leases are short, single-use, scope and byte exact, and reauthorized', async () => {
	const identity = {
		tenant: 't',
		actor: 'a',
		account: 'c',
		sessionId: 's',
		permissionRevision: '1'
	};
	const sessionKey = syncSessionKey(identity),
		origin = 'https://sync.example',
		device = 'd'.repeat(32);
	let allowed = true,
		calls = 0;
	const leases = new Map<string, NativeGrant>();
	const handler = createNativeSyncBroker({
		origin,
		authenticate: async (token) => {
			if (token !== device) throw Error('secret');
			return identity;
		},
		issue: async (g) => {
			const t = crypto.randomUUID();
			leases.set(t, g);
			return t;
		},
		consume: async (token) => {
			const g = leases.get(token);
			leases.delete(token);
			if (!g) throw Error();
			return g;
		},
		authorize: async () => allowed,
		dispatch: async () => {
			calls++;
			return { version: 2, sessionKey, mutations: [], pulls: [] };
		}
	});
	const body = JSON.stringify({
		version: 2,
		sessionKey,
		mutations: [{ operationId: 'x', name: 'write' }],
		pulls: []
	});
	const post = (route: string, token: string, b = body) =>
		handler(
			new Request(origin + '/sync/native/' + route, {
				method: 'POST',
				headers: { authorization: 'Bearer ' + token },
				body: b
			})
		);
	const lease = async () =>
		((await (await post('lease', device)).json()) as { token: string })
			.token;
	expect(
		(
			await post(
				'lease',
				device,
				body.replace('write', 'w'.repeat(1048576))
			)
		).status
	).toBe(403);
	expect(
		(await post('lease', device, body.replace('sessionKey', 'other')))
			.status
	).toBe(403);
	const a = await lease();
	expect((await post('send', a, body + ' ')).status).toBe(403);
	expect((await post('send', a)).status).toBe(403);
	const b = await lease();
	allowed = false;
	expect((await post('send', b)).status).toBe(403);
	allowed = true;
	const c = await lease();
	leases.set(c, { ...leases.get(c)!, expiresAt: 1 });
	expect((await post('send', c)).status).toBe(403);
	const d = await lease();
	expect(
		(await Promise.all([post('send', d), post('send', d)]))
			.map((r) => r.status)
			.sort()
	).toEqual([200, 403]);
	expect(calls).toBe(1);
});
