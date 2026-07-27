'use strict'

const crypto = require('node:crypto')
const fs = require('node:fs')
const path = require('node:path')

const POINTER_FILENAME = 'current-release.json'
const MANIFEST_FILENAME = 'manifest.json'
const SOURCE_DIRNAME = 'hermes-agent'
const RELEASE_ID_PATTERN = /^[0-9a-f]{12}$/

function sleepSync(milliseconds) {
  const view = new Int32Array(new SharedArrayBuffer(4))
  Atomics.wait(view, 0, 0, milliseconds)
}

function readJsonWithRetry(filePath, { fsModule = fs, attempts = 10, delayMs = 10 } = {}) {
  let lastError = null
  for (let attempt = 0; attempt < attempts; attempt += 1) {
    try {
      return JSON.parse(fsModule.readFileSync(filePath, 'utf8'))
    } catch (error) {
      lastError = error
      if (!['EACCES', 'EPERM', 'ENOENT'].includes(error?.code) || attempt === attempts - 1) throw error
      sleepSync(delayMs)
    }
  }
  throw lastError || new Error(`Could not read ${filePath}`)
}

function sha256File(filePath, { fsModule = fs } = {}) {
  return crypto.createHash('sha256').update(fsModule.readFileSync(filePath)).digest('hex')
}

function resolveBootstrapMarkerPath(hermesHome, { pathModule = path } = {}) {
  return pathModule.join(hermesHome, SOURCE_DIRNAME, '.hermes-bootstrap-complete')
}

function resolveActiveReleaseRoot(hermesHome, {
  fsModule = fs,
  pathModule = path,
  allowMissingPointer = true
} = {}) {
  const pointerPath = pathModule.join(hermesHome, POINTER_FILENAME)
  if (!fsModule.existsSync(pointerPath)) {
    if (allowMissingPointer) return null
    throw new Error(`Missing Hermes release pointer: ${pointerPath}`)
  }
  const pointer = readJsonWithRetry(pointerPath, { fsModule })
  const releaseId = String(pointer?.release_id || '')
  if (!RELEASE_ID_PATTERN.test(releaseId)) {
    throw new Error(`Invalid Hermes release id: ${releaseId || '<empty>'}`)
  }
  const releaseDir = pathModule.join(hermesHome, 'releases', releaseId)
  const manifest = readJsonWithRetry(pathModule.join(releaseDir, MANIFEST_FILENAME), { fsModule })
  if (manifest?.verified !== true || manifest?.release_id !== releaseId) {
    throw new Error(`Hermes release ${releaseId} is not verified`)
  }
  const sourceRoot = pathModule.join(releaseDir, SOURCE_DIRNAME)
  const relative = 'hermes_cli/main.py'
  const entrypoint = pathModule.join(sourceRoot, ...relative.split('/'))
  const expected = manifest?.required_hashes?.[relative]
  if (!expected || !fsModule.existsSync(entrypoint)) {
    throw new Error(`Hermes release ${releaseId} is missing ${relative}`)
  }
  const actual = sha256File(entrypoint, { fsModule })
  if (actual !== expected) {
    throw new Error(`Hermes release ${releaseId} failed entrypoint integrity verification`)
  }
  return sourceRoot
}

module.exports = {
  MANIFEST_FILENAME,
  POINTER_FILENAME,
  RELEASE_ID_PATTERN,
  SOURCE_DIRNAME,
  readJsonWithRetry,
  resolveActiveReleaseRoot,
  resolveBootstrapMarkerPath,
  sha256File
}
