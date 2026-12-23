const code = (await Bun.file('native/protocol.js').text()).split('export {')[0];
for (const [file, text] of [
	[
		'android/src/main/java/js/absolute/sync/NativeProtocol.java',
		'package js.absolute.sync;\nfinal class NativeProtocol { static final String SOURCE = ' +
			JSON.stringify(code) +
			'; }\n'
	],
	[
		'ios/Sources/AbsoluteSyncCapacitor/NativeProtocol.swift',
		'let nativeProtocol = #"""\n' + code + '\n"""#\n'
	]
]) {
	const content =
		'// Generated from native/protocol.js by native/generate.mjs\n' + text;
	if (process.argv.includes('--check')) {
		if ((await Bun.file(file).text()) !== content)
			throw Error('Stale protocol in ' + file);
	} else await Bun.write(file, content);
}
