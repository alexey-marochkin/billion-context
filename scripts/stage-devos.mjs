// Собираем отдельный пакет DSH, сохраняя исходные контракты CLI и остальных клиентов в дереве разработки.
import { readFile, writeFile, cp, mkdir } from 'node:fs/promises';
import { strict as assert } from 'node:assert';
import { resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { runInNewContext } from 'node:vm';

const root = fileURLToPath(new URL('../', import.meta.url));
const out = resolve(root, process.argv[2] ?? 'tmp/devos-package');
const name = '@devos-dsh/billion-context';
const source = JSON.parse(await readFile(resolve(root, 'package.json'), 'utf8'));
const repository = 'https://github.com/alexey-marochkin/billion-context';
const manifest = {
    name, version: source.version, type: 'module',
    description: 'Billion Context для DSH: сжатие истории перед сменой модели и русский интерфейс.',
    author: source.author, contributors: ['Alexey Marochkin · Developer OS'], license: 'SEE LICENSE IN LICENSE',
    repository: { type: 'git', url: `git+${repository}.git` }, homepage: 'https://devos.aicent.ru/dsh-plugins/billion-context/',
    keywords: ['dsh-plugin', 'deepseek-harness', 'billion-context', 'compression', 'devos'],
    main: source.exports['.'], icon: './icon.svg',
    exports: {
        '.': source.exports['.'], './client': source.exports['./client'], './package.json': './package.json',
        './dsh-compaction-gate': source.exports['./dsh-compaction-gate'],
        './locale/*.json': './locale/*.json', './icon': './icon.svg',
        './dsh-compaction-gate/locale/*.json': './gate/*.json', './dsh-compaction-gate/icon': './icon.svg',
        './dsh.bundle.patch.yml': './dsh.bundle.patch.yml',
    },
    dsh: source.dsh, engines: { ...source.engines, dsh: '>=0.2.2-rc.5 <0.4.0-0' },
    dependencies: source.dependencies, optionalDependencies: source.optionalDependencies,
    files: ['dist', 'dsh.bundle.patch.yml', 'locale', 'gate', 'icon.svg', 'LICENSE', 'README.md'],
    publishConfig: source.publishConfig,
};

// При изменении формата сборки нельзя молча выпустить ссылку на исходный пакет.
function replaceOnce(text, from, to) {
    assert.equal(text.split(from).length, 2, `Ожидалось одно вхождение ${from}`);
    return text.replace(from, to);
}
await mkdir(resolve(root, 'tmp'), { recursive: true });
await mkdir(out);
await cp(resolve(root, 'dist'), resolve(out, 'dist'), { recursive: true });
await cp(resolve(root, 'LICENSE'), resolve(out, 'LICENSE'));
await cp(resolve(root, 'devos'), out, { recursive: true });
await writeFile(resolve(out, 'package.json'), JSON.stringify(manifest, null, 2) + '\n');
const patch = (await readFile(resolve(root, 'dsh.bundle.patch.yml'), 'utf8')).replaceAll('\r\n', '\n');
const scoped = replaceOnce(replaceOnce(patch, 'name: billion-context\n', `name: '${name}'\n`),
    'name: billion-context/dsh-compaction-gate', `name: '${name}/dsh-compaction-gate'`);
await writeFile(resolve(out, 'dsh.bundle.patch.yml'), scoped);
assert(!scoped.includes('name: billion-context'), 'В dsh.bundle.patch.yml осталась unscoped-ссылка name: billion-context');
for (const preset of ['preset-standard', 'preset-ptc', 'preset-minimal', 'preset-cordis', 'preset-chat']) {
    assert(
        scoped.includes(`- id: ${preset}\n  inject: [biliBasicCompactionPolicy]`),
        `В dsh.bundle.patch.yml отсутствует inject: [biliBasicCompactionPolicy] для ${preset}`,
    );
}
assert(scoped.includes('retryableCodes:'), 'В dsh.bundle.patch.yml отсутствует retryableCodes');
for (const code of ['EMPTY_RESPONSE', 'RATE_LIMIT', 'SERVER', 'TIMEOUT', 'TRANSPORT', 'MALFORMED_RESPONSE']) {
    assert(scoped.includes(code), `В dsh.bundle.patch.yml отсутствует код ${code}`);
}
const client = resolve(out, manifest.exports['./client']);
const code = await readFile(client, 'utf8');
const browser = replaceOnce(replaceOnce(code, 'id: "billion-context"', `id: "${name}"`),
    'key: "billion-context"', `key: "${name}"`);
let id;
runInNewContext(browser, { window: { __ModuleLoader__: { load: mod => { id = mod.id; } } } });
assert.equal(id, name);
await writeFile(client, browser);
for (const part of ['', '/dsh-compaction-gate']) {
    for (const lang of ['ru', 'en', 'zh']) {
        const path = manifest.exports[`.${part}/locale/*.json`].replace('*', lang);
        const { meta } = JSON.parse(await readFile(resolve(out, path), 'utf8'));
        assert(meta.title && meta.description);
    }
}
for (const file of ['dist/index.js', 'dist/registry-snapshot.json', 'dist/build-info.json', ...Object.values(manifest.exports)]) {
    if (!file.includes('*')) assert((await readFile(resolve(out, file))).length > 0);
}
console.log(`${name}@${manifest.version}: ${out}`);
