import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { readFileSync } from "node:fs";

const { GITHUB_REF, GITHUB_SHA, RELEASE_SHA, RELEASE_TAG } = process.env;
const { version } = JSON.parse(readFileSync("package.json", "utf8"));
assert.match(version, /^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)$/, "Нужна стабильная версия X.Y.Z");
assert(!version.startsWith("0.0."), "Версии 0.0.x зарезервированы для тестовых сборок");
assert.equal(RELEASE_TAG, `devos-v${version}`, "Тег не соответствует версии пакета");
assert.equal(GITHUB_REF, "refs/heads/master", "Выпуск разрешён только из master");
assert.equal(GITHUB_SHA, RELEASE_SHA, "После создания тега изменился SHA запуска");
assert.equal(execFileSync("git", ["rev-parse", "HEAD"], { encoding: "utf8" }).trim(), RELEASE_SHA, "Собран не тот коммит");

// Одна свежая выборка вместо локального кеша checkout. Для аннотированного тега нужен SHA коммита, не объекта тега.
const tag = `refs/tags/${RELEASE_TAG}`;
const listing = execFileSync("git", ["ls-remote", "origin", GITHUB_REF, tag, `${tag}^{}`], { encoding: "utf8" });
const refs = new Map(listing.trim().split("\n").map(line => {
  const [sha, ref] = line.split("\t");
  return [ref, sha];
}));
assert.equal(refs.get(GITHUB_REF), RELEASE_SHA, "Удалённый master изменился");
assert.equal(refs.get(`${tag}^{}`) ?? refs.get(tag), RELEASE_SHA, "Тег отсутствует или указывает на другой коммит");
console.log(`version=${version}`);
