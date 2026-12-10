import { expect, test } from 'bun:test';
import { Type } from 'typebox';
import { Value } from 'typebox/value';
import { manifest } from '../src/manifest';

/* @absolutejs/manifest 0.10 validates with typebox 1.x, which recognises its
 * schemas by a marker. A schema built with @sinclair/typebox has the same JSON
 * without it: its defaults are silently skipped and its tools are refused when
 * called. */
test('settings are a typebox 1.x schema', () => {
	expect(Type.IsObject(manifest.settings)).toBe(true);
	expect(Value.Default(manifest.settings, {})).toEqual({});
});

test('every tool input is a typebox 1.x schema', () => {
	for (const [name, tool] of Object.entries(manifest.tools ?? {})) {
		expect({
			name,
			typebox: Type.IsObject(tool.input) || Type.IsUnion(tool.input)
		}).toEqual({ name, typebox: true });
	}
});

test('every implementation settings schema is a typebox 1.x schema', () => {
	for (const implementation of manifest.implements ?? []) {
		if (implementation.settings === undefined) continue;
		expect({
			factory: implementation.factory,
			typebox: Type.IsObject(implementation.settings)
		}).toEqual({ factory: implementation.factory, typebox: true });
	}
});

test('the Pub/Sub reaction settings apply their closeOnStop default', () => {
	const reaction = manifest.implements?.find(
		(implementation) => implementation.factory === 'createPubSubReaction'
	);
	expect(reaction?.settings).toBeDefined();
	if (!reaction?.settings) return;
	expect(Value.Default(reaction.settings, {})).toEqual({ closeOnStop: true });
});
