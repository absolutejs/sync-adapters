import { expect, test } from 'bun:test';
import { readFile } from 'node:fs/promises';
import { join } from 'node:path';
import { configureCapacitorBackgroundSync } from '../src';

test('rejects legacy configuration before calling the native plugin', async () => {
	let received: unknown;
	await expect(
		configureCapacitorBackgroundSync(
			{
				clientId: 'native-client',
				endpoint: 'https://app.example/__absolute/sync/background',
				issuer: 'https://app.example',
				namespace: 'principal'
			},
			{
				configure: async (value) => {
					received = value;
				},
				clear: async () => undefined,
				runNow: async () => ({ configured: true, running: false }),
				status: async () => ({ configured: true, running: false })
			}
		)
	).rejects.toThrow('managed Sync session');
	expect(received).toBeUndefined();
});
test('old scheduled workers cannot send', async () => {
	for (const [file, cleanup] of [
		[
			'android/src/main/java/js/absolute/sync/AbsoluteBackgroundSyncWorker.java',
			'cancelUniqueWork'
		],
		[
			'android/src/main/java/js/absolute/sync/AbsoluteBackgroundSyncPlugin.java',
			'cancelUniqueWork'
		],
		[
			'ios/Sources/AbsoluteSyncCapacitor/AbsoluteBackgroundSyncPlugin.swift',
			'cancel(taskRequestWithIdentifier:'
		]
	] as const) {
		const source = await readFile(
			join(import.meta.dir, '..', file),
			'utf8'
		);
		expect(source).toContain(cleanup);
		expect(source).not.toMatch(
			/URLSession|HttpURLConnection|AbsoluteBackgroundSyncEngine/
		);
	}
});
