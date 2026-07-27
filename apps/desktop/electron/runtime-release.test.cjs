'use strict'

const assert = require('node:assert/strict')
const crypto = require('node:crypto')
const fs = require('node:fs')
const os = require('node:os')
const path = require('node:path')
const test = require('node:test')

const {
  resolveActiveReleaseRoot,
  resolveBootstrapMarkerPath
} = require('./runtime-release.cjs')

function makeRelease(home, releaseId = 'aaaaaaaaaaaa') {
  const release = path.join(home, 'releases', releaseId)
  const source = path.join(release, 'hermes-agent')
  const entrypoint = path.join(source, 'hermes_cli', 'main.py')
  fs.mkdirSync(path.dirname(entrypoint), { recursive: true })
  fs.writeFileSync(entrypoint, 'print("release")\n')
  const hash = crypto.createHash('sha256').update(fs.readFileSync(entrypoint)).digest('hex')
  fs.writeFileSync(path.join(release, 'manifest.json'), JSON.stringify({
    schema_version: 1,
    release_id: releaseId,
    verified: true,
    required_hashes: { 'hermes_cli/main.py': hash }
  }))
  return source
}

test('missing release pointer preserves the legacy startup fallback', () => {
  const home = fs.mkdtempSync(path.join(os.tmpdir(), 'hermes-release-'))
  assert.equal(resolveActiveReleaseRoot(home), null)
})

test('bootstrap marker remains in mutable install when release pointer changes', () => {
  const home = fs.mkdtempSync(path.join(os.tmpdir(), 'hermes-release-'))
  const markerBefore = resolveBootstrapMarkerPath(home)
  makeRelease(home)
  fs.writeFileSync(path.join(home, 'current-release.json'), JSON.stringify({ release_id: 'aaaaaaaaaaaa' }))
  const markerAfter = resolveBootstrapMarkerPath(home)
  assert.equal(markerBefore, path.join(home, 'hermes-agent', '.hermes-bootstrap-complete'))
  assert.equal(markerAfter, markerBefore)
  assert.equal(markerAfter.includes(`${path.sep}releases${path.sep}`), false)
})

test('verified pointer resolves immutable release source', () => {
  const home = fs.mkdtempSync(path.join(os.tmpdir(), 'hermes-release-'))
  const source = makeRelease(home)
  fs.writeFileSync(path.join(home, 'current-release.json'), JSON.stringify({ release_id: 'aaaaaaaaaaaa' }))
  assert.equal(resolveActiveReleaseRoot(home), source)
})

test('invalid existing pointer fails closed instead of using legacy source', () => {
  const home = fs.mkdtempSync(path.join(os.tmpdir(), 'hermes-release-'))
  fs.writeFileSync(path.join(home, 'current-release.json'), JSON.stringify({ release_id: '../legacy' }))
  assert.throws(() => resolveActiveReleaseRoot(home), /Invalid Hermes release id/)
})

test('tampered release entrypoint fails integrity verification', () => {
  const home = fs.mkdtempSync(path.join(os.tmpdir(), 'hermes-release-'))
  const source = makeRelease(home)
  fs.writeFileSync(path.join(home, 'current-release.json'), JSON.stringify({ release_id: 'aaaaaaaaaaaa' }))
  fs.writeFileSync(path.join(source, 'hermes_cli', 'main.py'), 'tampered\n')
  assert.throws(() => resolveActiveReleaseRoot(home), /integrity verification/)
})
