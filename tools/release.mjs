// Publishes the one and only Ktubeel release.
//
// Release policy:
//  - the version stays at 1.0.0 (mod, transport and ktubeeld alike) unless the
//    user explicitly asks for another version, so the tag defaults to v1.0.0;
//  - the repository keeps exactly ONE release: every run deletes all existing
//    releases and tags and publishes a brand-new release from scratch (new id,
//    new publish date);
//  - the release description lives in docs/RELEASE.md and must be written as a
//    complete introduction for someone who has never seen the project ("brand
//    new release"), never as a changelog against the previous build.
//
//   GH_TOKEN=... node tools/release.mjs [--notes docs/RELEASE.md] [--tag v1.0.0]

import { readFileSync, statSync, existsSync } from 'node:fs';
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
const tag = arg('--tag', 'v1.0.0');
const version = tag.replace(/^v/, '');
const notesPath = arg('--notes', 'docs/RELEASE.md');
const root = join(import.meta.dirname, '..');

// The mod jars carry the Minecraft version too, e.g. 1.0.0+mc26.3fabric.
const props = readFileSync(join(root, 'gradle.properties'), 'utf8');
const prop = (name) => new RegExp('^' + name + '=(.+)$', 'm').exec(props)[1].trim();
const modVersion = prop('mod_version');
const modVersion12111 = prop('mod_version_12111');
if (!modVersion.startsWith(version + '+') || !modVersion12111.startsWith(version + '+')) {
  console.error(`gradle.properties (${modVersion}, ${modVersion12111}) does not match release tag ${tag}`);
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

// Single-release invariant: wipe every release and tag before publishing.
const oldReleases = await listAll(`/repos/${owner}/${repo}/releases`);
for (const release of oldReleases) {
  await api(`https://api.github.com/repos/${owner}/${repo}/releases/${release.id}`, { method: 'DELETE' });
  console.log(`removed release ${release.tag_name} (id ${release.id})`);
}
const oldTags = await listAll(`/repos/${owner}/${repo}/tags`);
for (const tagRef of oldTags) {
  await api(
    `https://api.github.com/repos/${owner}/${repo}/git/refs/tags/${encodeURIComponent(tagRef.name)}`,
    { method: 'DELETE' },
  );
  console.log(`removed tag ${tagRef.name}`);
}

// Always a brand-new release, carrying the complete fresh introduction.
const release = await api(`https://api.github.com/repos/${owner}/${repo}/releases`, {
  method: 'POST',
  headers: { 'Content-Type': 'application/json' },
  body: JSON.stringify({
    tag_name: tag,
    name: `ktubeel ${tag}`,
    body: notes,
    draft: false,
    prerelease: false,
  }),
});
console.log(`created release ${tag} (id ${release.id})`);

// The release carries only the forwarder and the mod.
const assets = [
  `ktubeel-${modVersion}.jar`,
  `ktubeel-${modVersion12111}.jar`,
  'ktubeeld-windows-amd64.exe',
  'ktubeeld-windows-arm64.exe',
  'ktubeeld-linux-amd64',
  'ktubeeld-linux-arm64',
];

for (const name of assets) {
  const path = join(root, 'dist', name);
  if (!existsSync(path)) {
    console.warn(`  skip ${name} (not built) -> ${path}`);
    continue;
  }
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
