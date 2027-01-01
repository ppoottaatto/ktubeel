// Publishes one Ktubeel release (the v1.0.0 snapshot or the current v1.1.0).
//
// Release policy:
//  - the repository keeps two releases: v1.0.0 (the previous build without the
//    traffic HUD and small-packet batching) and v1.1.0 (current, where the
//    project stays unless the user explicitly asks for another version);
//  - each run replaces only the release and tag it publishes; every other
//    release is left untouched;
//  - the release description lives in docs/RELEASE.md (current version) or
//    docs/RELEASE-1.0.0.md (the v1.0.0 snapshot) and is written as the first
//    update log to v1.1.0: what 1.1.0 adds, improves and fixes relative to
//    1.0.0, plus compatibility and downloads;
//  - every release carries the same six assets: two mod jars and four gateway
//    binaries, all built by GitHub Actions.
//
//   GH_TOKEN=... node tools/release.mjs [--tag v1.1.0] [--notes docs/RELEASE.md]
//                                       [--target <commit-sha>] [--dist dist]

import { readFileSync, statSync, existsSync, readdirSync } from 'node:fs';
import { join } from 'node:path';

const token = process.env.GH_TOKEN;
if (!token) {
  console.error('GH_TOKEN is required');
  process.exit(2);
}

const args = process.argv.slice(2);
const arg = (name, fallback) => {
  const i = args.indexOf(name);
  return i >= 0 && args[i + 1] ? args[i + 1] : fallback;
};

const owner = 'ppoottaatto';
const repo = 'ktubeel';
const tag = arg('--tag', 'v1.1.0');
const version = tag.replace(/^v/, '');
const notesPath = arg('--notes', tag === 'v1.0.0' ? 'docs/RELEASE-1.0.0.md' : 'docs/RELEASE.md');
const target = arg('--target', '');
const distDir = arg('--dist', 'dist');
const root = join(import.meta.dirname, '..');

// The mod jars carry the Minecraft version too, e.g. 1.1.0+mc26.3fabric.
const props = readFileSync(join(root, 'gradle.properties'), 'utf8');
const prop = (name) => new RegExp('^' + name + '=(.+)$', 'm').exec(props)[1].trim();
const currentModVersion = prop('mod_version');
const currentVersion = currentModVersion.split('+')[0];
const suffix26 = currentModVersion.slice(currentModVersion.indexOf('+'));
const otherModVersion = prop('mod_version_12111');
const suffix12111 = otherModVersion.slice(otherModVersion.indexOf('+'));
if (tag !== `v${currentVersion}` && tag !== 'v1.0.0') {
  console.error(`tag ${tag} is neither the current version v${currentVersion} nor the v1.0.0 snapshot`);
  process.exit(2);
}
const notes = readFileSync(join(root, notesPath), 'utf8').trim();
if (!notes) {
  console.error(`${notesPath} is empty: the release description must be a complete fresh introduction`);
  process.exit(2);
}

const headers = {
  Authorization: `token ${token}`,
  'User-Agent': 'ktubeel-release',
  Accept: 'application/vnd.github+json',
};

async function api(url, options = {}) {
  const response = await fetch(url, { ...options, headers: { ...headers, ...(options.headers || {}) } });
  const text = await response.text();
  if (!response.ok) {
    throw new Error(`${options.method || 'GET'} ${url} -> ${response.status}: ${text.slice(0, 500)}`);
  }
  return text ? JSON.parse(text) : null;
}

async function listAll(path) {
  const out = [];
  for (let page = 1; ; page++) {
    const batch = await api(`https://api.github.com${path}?per_page=100&page=${page}`);
    out.push(...batch);
    if (batch.length < 100) break;
  }
  return out;
}

// Replace only this tag's release; other releases stay in place.
const oldReleases = await listAll(`/repos/${owner}/${repo}/releases`);
for (const release of oldReleases) {
  if (release.tag_name !== tag) continue;
  await api(`https://api.github.com/repos/${owner}/${repo}/releases/${release.id}`, { method: 'DELETE' });
  console.log(`removed release ${release.tag_name} (id ${release.id})`);
}
const oldTags = await listAll(`/repos/${owner}/${repo}/tags`);
for (const tagRef of oldTags) {
  if (tagRef.name !== tag) continue;
  await api(
    `https://api.github.com/repos/${owner}/${repo}/git/refs/tags/${encodeURIComponent(tagRef.name)}`,
    { method: 'DELETE' },
  );
  console.log(`removed tag ${tagRef.name}`);
}

if (!target && tag === 'v1.0.0') {
  console.error('--target <commit-sha> is required for the historical v1.0.0 release');
  process.exit(2);
}

// Always a brand-new release, carrying the complete fresh introduction.
const releasePayload = {
  tag_name: tag,
  name: `ktubeel ${tag}`,
  body: notes,
  draft: false,
  prerelease: false,
};
if (target) {
  releasePayload.target_commitish = target;
}
const release = await api(`https://api.github.com/repos/${owner}/${repo}/releases`, {
  method: 'POST',
  headers: { 'Content-Type': 'application/json' },
  body: JSON.stringify(releasePayload),
});
console.log(`created release ${tag} (id ${release.id})`);

// Every release carries the same six assets: the forwarder and the mod.
const assets = [
  `ktubeel-${version}${suffix26}.jar`,
  `ktubeel-${version}${suffix12111}.jar`,
  'ktubeeld-windows-amd64.exe',
  'ktubeeld-windows-arm64.exe',
  'ktubeeld-linux-amd64',
  'ktubeeld-linux-arm64',
];

const dist = join(root, distDir);
const missing = assets.filter((name) => !existsSync(join(dist, name)));
if (missing.length > 0) {
  console.error(`missing from ${dist}: ${missing.join(', ')} (have: ${readdirSync(dist).join(', ') || 'nothing'})`);
  process.exit(2);
}

for (const name of assets) {
  const path = join(dist, name);
  const data = readFileSync(path);
  const uploaded = await api(
    `https://uploads.github.com/repos/${owner}/${repo}/releases/${release.id}/assets?name=${encodeURIComponent(name)}`,
    {
      method: 'POST',
      headers: { 'Content-Type': 'application/octet-stream' },
      body: data,
    },
  );
  console.log(`  uploaded ${name} (${statSync(path).size} bytes, asset id ${uploaded.id})`);
}

console.log(`done: https://github.com/${owner}/${repo}/releases/tag/${tag}`);
