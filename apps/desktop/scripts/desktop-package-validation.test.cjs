'use strict'

const assert = require('node:assert/strict')
const fs = require('node:fs')
const os = require('node:os')
const path = require('node:path')
const test = require('node:test')
const { createPackageWithOptions } = require('@electron/asar')

const {
  DesktopPackageValidationError,
  normalizeAsarPath,
  validateDesktopPackage
} = require('./desktop-package-validation.cjs')

const VALID_STAMP = Object.freeze({
  schemaVersion: 1,
  commit: '0123456789abcdef0123456789abcdef01234567',
  branch: 'main',
  builtAt: '2026-07-28T00:00:00.000Z',
  dirty: false,
  source: 'ci'
})

function writeFile(root, relativePath, contents = relativePath) {
  const target = path.join(root, ...relativePath.split('/'))
  fs.mkdirSync(path.dirname(target), { recursive: true })
  fs.writeFileSync(target, contents)
  return target
}

async function makeWindowsPackage(t, options = {}) {
  const tempRoot = fs.mkdtempSync(path.join(os.tmpdir(), 'hermes-package-validation-'))
  t.after(() => fs.rmSync(tempRoot, { recursive: true, force: true }))

  const packageRoot = path.join(tempRoot, 'win-unpacked')
  const resourcesPath = path.join(packageRoot, 'resources')
  const asarSource = path.join(tempRoot, 'asar-source')
  fs.mkdirSync(resourcesPath, { recursive: true })

  writeFile(packageRoot, 'Hermes.exe', 'desktop executable')
  writeFile(asarSource, 'electron/main.cjs', "require('./runtime-release.cjs')\n")
  if (!options.omitRuntimeRelease) {
    writeFile(asarSource, 'electron/runtime-release.cjs', 'module.exports = {}\n')
  }

  const indexHtml = [
    '<!doctype html>',
    '<html><head>',
    '  <link rel="stylesheet" href="./assets/index-def456.css">',
    '</head><body>',
    '  <script type="module" src="./assets/index-abc123.js"></script>',
    '</body></html>'
  ].join('\n')
  writeFile(asarSource, 'dist/index.html', indexHtml)
  writeFile(asarSource, 'dist/assets/index-abc123.js', 'console.log("renderer")\n')
  writeFile(asarSource, 'dist/assets/index-def456.css', 'body { color: #111; }\n')

  await createPackageWithOptions(asarSource, path.join(resourcesPath, 'app.asar'), {
    unpackDir: 'dist'
  })

  if (options.missingPhysicalAsset) {
    fs.rmSync(path.join(resourcesPath, 'app.asar.unpacked', 'dist', 'assets', 'index-def456.css'))
  }
  if (options.undeclaredPhysicalAsset) {
    const mixedIndex = indexHtml.replace('index-abc123.js', 'index-old999.js')
    writeFile(resourcesPath, 'app.asar.unpacked/dist/index.html', mixedIndex)
    writeFile(resourcesPath, 'app.asar.unpacked/dist/assets/index-old999.js', 'console.log("old renderer")\n')
  }

  const stamp = { ...VALID_STAMP, ...(options.stamp || {}) }
  writeFile(resourcesPath, 'install-stamp.json', `${JSON.stringify(stamp, null, 2)}\n`)

  const nativeRoot = path.join(resourcesPath, 'native-deps', 'node-pty')
  writeFile(nativeRoot, 'package.json', '{"name":"node-pty"}\n')
  writeFile(nativeRoot, 'lib/index.js', 'module.exports = {}\n')
  writeFile(nativeRoot, 'prebuilds/win32-x64/pty.node', 'native binary')

  return packageRoot
}

function expectValidationCode(fn, code) {
  assert.throws(fn, error => {
    assert.ok(error instanceof DesktopPackageValidationError)
    assert.equal(error.code, code)
    assert.equal(error.result.ok, false)
    assert.equal(error.result.error.code, code)
    return true
  })
}

test('validates a complete Windows package and returns hashes', async t => {
  assert.equal(normalizeAsarPath('\\\\electron\\runtime-release.cjs'), 'electron/runtime-release.cjs')
  const packageRoot = await makeWindowsPackage(t)

  const result = validateDesktopPackage(packageRoot, { platform: 'win32', arch: 'x64' })

  assert.equal(result.ok, true)
  assert.equal(result.platform, 'win32')
  assert.equal(result.arch, 'x64')
  assert.equal(result.installStamp.dirty, false)
  assert.deepEqual(
    result.renderer.assets.map(asset => asset.asarPath),
    ['dist/assets/index-abc123.js', 'dist/assets/index-def456.css']
  )
  assert.ok(result.asar.entries.includes('electron/main.cjs'))
  assert.ok(result.asar.entries.includes('electron/runtime-release.cjs'))
  assert.match(result.hashes.files['Hermes.exe'].sha256, /^[a-f0-9]{64}$/)
  assert.match(result.hashes.files['resources/app.asar'].sha256, /^[a-f0-9]{64}$/)
  assert.match(
    result.hashes.files['resources/app.asar.unpacked/dist/assets/index-abc123.js'].sha256,
    /^[a-f0-9]{64}$/
  )
})

test('rejects a mixed renderer asset set when one declared asset is missing physically', async t => {
  const packageRoot = await makeWindowsPackage(t, { missingPhysicalAsset: true })

  expectValidationCode(
    () => validateDesktopPackage(packageRoot, { platform: 'win32', arch: 'x64' }),
    'RENDERER_ASSET_MISSING'
  )
})

test('rejects a mixed package when unpacked HTML references a physical asset absent from the ASAR header', async t => {
  const packageRoot = await makeWindowsPackage(t, { undeclaredPhysicalAsset: true })

  expectValidationCode(
    () => validateDesktopPackage(packageRoot, { platform: 'win32', arch: 'x64' }),
    'RENDERER_ASSET_UNDECLARED'
  )
})

test('rejects an ASAR missing electron/runtime-release.cjs', async t => {
  const packageRoot = await makeWindowsPackage(t, { omitRuntimeRelease: true })

  expectValidationCode(
    () => validateDesktopPackage(packageRoot, { platform: 'win32', arch: 'x64' }),
    'ASAR_ENTRY_MISSING'
  )
})

test('rejects a dirty install stamp', async t => {
  const packageRoot = await makeWindowsPackage(t, { stamp: { dirty: true } })

  expectValidationCode(
    () => validateDesktopPackage(packageRoot, { platform: 'win32', arch: 'x64' }),
    'INSTALL_STAMP_DIRTY'
  )
})
