'use strict'

const crypto = require('node:crypto')
const fs = require('node:fs')
const path = require('node:path')
const { listPackage } = require('@electron/asar')

const INSTALL_STAMP_SCHEMA_VERSION = 1
const REQUIRED_ASAR_ENTRIES = Object.freeze([
  'dist/index.html',
  'electron/main.cjs',
  'electron/runtime-release.cjs'
])

class DesktopPackageValidationError extends Error {
  constructor(code, message, details = {}, context = {}) {
    super(message)
    this.name = 'DesktopPackageValidationError'
    this.code = code
    this.details = details
    this.result = {
      ok: false,
      packageRoot: context.packageRoot || null,
      platform: context.platform || null,
      arch: context.arch || null,
      error: { code, message, details }
    }
  }

  toJSON() {
    return this.result
  }
}

function fail(context, code, message, details = {}) {
  throw new DesktopPackageValidationError(code, message, details, context)
}

function normalizeAsarPath(value) {
  return String(value).replace(/\\/g, '/').replace(/^\/+/, '')
}

function resolvePackageLayout(packageRoot, options = {}) {
  const platform = options.platform || process.platform
  const arch = options.arch || process.arch
  const root = path.resolve(packageRoot)
  const executableName = options.executableName || (platform === 'win32' ? 'Hermes.exe' : platform === 'darwin' ? 'Hermes' : 'hermes')

  if (platform === 'darwin') {
    return {
      packageRoot: root,
      platform,
      arch,
      executablePath: path.join(root, 'Contents', 'MacOS', executableName),
      resourcesPath: path.join(root, 'Contents', 'Resources')
    }
  }

  return {
    packageRoot: root,
    platform,
    arch,
    executablePath: path.join(root, executableName),
    resourcesPath: path.join(root, 'resources')
  }
}

function assertDirectory(target, context, code, label) {
  let stat
  try {
    stat = fs.statSync(target)
  } catch {
    fail(context, code, `Missing ${label}: ${target}`, { path: target })
  }
  if (!stat.isDirectory()) {
    fail(context, code, `${label} is not a directory: ${target}`, { path: target })
  }
}

function assertFile(target, context, code, label, options = {}) {
  let stat
  try {
    stat = fs.statSync(target)
  } catch {
    fail(context, code, `Missing ${label}: ${target}`, { path: target })
  }
  if (!stat.isFile()) {
    fail(context, code, `${label} is not a file: ${target}`, { path: target })
  }
  if (options.nonempty !== false && stat.size === 0) {
    fail(context, code, `${label} is empty: ${target}`, { path: target })
  }
  return stat
}

function validateInstallStamp(stampPath, context) {
  assertFile(stampPath, context, 'INSTALL_STAMP_MISSING', 'install-stamp.json')
  let stamp
  try {
    stamp = JSON.parse(fs.readFileSync(stampPath, 'utf8'))
  } catch (error) {
    fail(context, 'INSTALL_STAMP_INVALID', `install-stamp.json is not valid JSON: ${error.message}`, {
      path: stampPath
    })
  }

  const validCommit = typeof stamp.commit === 'string' && /^[a-f0-9]{7,64}$/i.test(stamp.commit)
  const validBranch = typeof stamp.branch === 'string' && stamp.branch.trim().length > 0
  const validBuiltAt =
    typeof stamp.builtAt === 'string' &&
    !Number.isNaN(Date.parse(stamp.builtAt)) &&
    new Date(stamp.builtAt).toISOString() === stamp.builtAt
  const validSource = stamp.source === 'ci' || stamp.source === 'local'

  if (
    stamp.schemaVersion !== INSTALL_STAMP_SCHEMA_VERSION ||
    !validCommit ||
    !validBranch ||
    !validBuiltAt ||
    typeof stamp.dirty !== 'boolean' ||
    !validSource
  ) {
    fail(context, 'INSTALL_STAMP_INVALID', 'install-stamp.json does not match schema version 1', {
      path: stampPath,
      schemaVersion: stamp.schemaVersion ?? null
    })
  }
  if (stamp.dirty) {
    fail(context, 'INSTALL_STAMP_DIRTY', 'install-stamp.json marks the package as dirty', {
      path: stampPath,
      commit: stamp.commit
    })
  }

  return Object.freeze({ ...stamp })
}

function localRendererAssetPaths(indexHtml, context) {
  const assets = new Set()
  const tagPattern = /<(script|link)\b[^>]*>/gi
  let tagMatch

  while ((tagMatch = tagPattern.exec(indexHtml)) !== null) {
    const attributeName = tagMatch[1].toLowerCase() === 'script' ? 'src' : 'href'
    const attributePattern = new RegExp(`\\b${attributeName}\\s*=\\s*(["'])(.*?)\\1`, 'i')
    const attributeMatch = attributePattern.exec(tagMatch[0])
    if (!attributeMatch) continue

    const rawReference = attributeMatch[2].trim()
    if (
      rawReference.length === 0 ||
      rawReference.startsWith('#') ||
      rawReference.startsWith('//') ||
      /^[a-z][a-z\d+.-]*:/i.test(rawReference)
    ) {
      continue
    }

    const withoutQuery = rawReference.split(/[?#]/, 1)[0]
    if (!/\.(?:js|css)$/i.test(withoutQuery)) continue

    let decoded
    try {
      decoded = decodeURIComponent(withoutQuery)
    } catch {
      fail(context, 'RENDERER_ASSET_INVALID', `Renderer asset reference is not valid URI encoding: ${rawReference}`, {
        reference: rawReference
      })
    }

    const slashNormalized = decoded.replace(/\\/g, '/')
    const relativeToDist = slashNormalized.startsWith('/') ? slashNormalized.slice(1) : slashNormalized
    const asarPath = path.posix.normalize(path.posix.join('dist', relativeToDist))
    if (!asarPath.startsWith('dist/') || asarPath.includes('/../')) {
      fail(context, 'RENDERER_ASSET_INVALID', `Renderer asset escapes dist/: ${rawReference}`, {
        reference: rawReference,
        asarPath
      })
    }
    assets.add(asarPath)
  }

  return [...assets].sort()
}

function sha256File(target) {
  const contents = fs.readFileSync(target)
  return {
    sha256: crypto.createHash('sha256').update(contents).digest('hex'),
    size: contents.length
  }
}

function atomicJsonWrite(target, payload) {
  const output = path.resolve(target)
  fs.mkdirSync(path.dirname(output), { recursive: true })
  const temporary = `${output}.${process.pid}.${crypto.randomUUID()}.tmp`
  try {
    fs.writeFileSync(temporary, `${JSON.stringify(payload, null, 2)}\n`, 'utf8')
    fs.renameSync(temporary, output)
  } catch (error) {
    try {
      fs.rmSync(temporary, { force: true })
    } catch {
      // Best effort only; preserve the original write/rename failure.
    }
    throw error
  }
}

function validateDesktopPackage(packageRoot, options = {}) {
  if (!packageRoot || typeof packageRoot !== 'string') {
    throw new TypeError('packageRoot must be a non-empty string')
  }

  const layout = resolvePackageLayout(packageRoot, options)
  const context = {
    packageRoot: layout.packageRoot,
    platform: layout.platform,
    arch: layout.arch
  }
  const asarPath = path.join(layout.resourcesPath, 'app.asar')
  const unpackedRoot = path.join(layout.resourcesPath, 'app.asar.unpacked')
  const unpackedIndexPath = path.join(unpackedRoot, 'dist', 'index.html')
  const stampPath = path.join(layout.resourcesPath, 'install-stamp.json')

  assertDirectory(layout.packageRoot, context, 'PACKAGE_ROOT_MISSING', 'desktop package root')
  assertDirectory(layout.resourcesPath, context, 'RESOURCES_MISSING', 'package resources directory')
  assertFile(layout.executablePath, context, 'EXECUTABLE_MISSING', 'desktop executable')
  if (layout.platform !== 'win32') {
    try {
      fs.accessSync(layout.executablePath, fs.constants.X_OK)
    } catch {
      fail(context, 'EXECUTABLE_NOT_EXECUTABLE', `Desktop executable lacks execute permission: ${layout.executablePath}`, {
        path: layout.executablePath
      })
    }
  }
  assertFile(asarPath, context, 'ASAR_MISSING', 'resources/app.asar')
  assertFile(unpackedIndexPath, context, 'RENDERER_INDEX_MISSING', 'unpacked renderer dist/index.html')

  const staleFactoryMarker = path.join(layout.resourcesPath, 'hermes-agent', 'hermes_cli', 'main.py')
  if (fs.existsSync(staleFactoryMarker)) {
    fail(context, 'STALE_FACTORY_PAYLOAD', `Thin-installer factory payload is present: ${staleFactoryMarker}`, {
      path: staleFactoryMarker
    })
  }

  const installStamp = validateInstallStamp(stampPath, context)

  let listedEntries
  try {
    listedEntries = listPackage(asarPath)
  } catch (error) {
    fail(context, 'ASAR_INVALID', `Unable to list resources/app.asar: ${error.message}`, { path: asarPath })
  }
  const asarEntries = [...new Set(listedEntries.map(normalizeAsarPath))].filter(Boolean).sort()
  const asarEntrySet = new Set(asarEntries)
  for (const requiredEntry of REQUIRED_ASAR_ENTRIES) {
    if (!asarEntrySet.has(requiredEntry)) {
      fail(context, 'ASAR_ENTRY_MISSING', `Required entry is not declared in app.asar: ${requiredEntry}`, {
        entry: requiredEntry,
        path: asarPath
      })
    }
  }

  const indexHtml = fs.readFileSync(unpackedIndexPath, 'utf8')
  const rendererAssetPaths = localRendererAssetPaths(indexHtml, context)
  if (!rendererAssetPaths.some(assetPath => assetPath.endsWith('.js'))) {
    fail(context, 'RENDERER_ENTRYPOINT_MISSING', 'Renderer index does not reference a local JavaScript entrypoint')
  }
  const rendererAssets = rendererAssetPaths.map(assetAsarPath => {
    if (!asarEntrySet.has(assetAsarPath)) {
      fail(context, 'RENDERER_ASSET_UNDECLARED', `Renderer asset is not declared in app.asar: ${assetAsarPath}`, {
        entry: assetAsarPath
      })
    }
    const physicalPath = path.join(unpackedRoot, ...assetAsarPath.split('/'))
    assertFile(physicalPath, context, 'RENDERER_ASSET_MISSING', `unpacked renderer asset ${assetAsarPath}`)
    return { asarPath: assetAsarPath, physicalPath }
  })

  const nativeRoot = path.join(layout.resourcesPath, 'native-deps', 'node-pty')
  const nativePackageJson = path.join(nativeRoot, 'package.json')
  const nativeLibIndex = path.join(nativeRoot, 'lib', 'index.js')
  const nativePrebuildsDir = path.join(nativeRoot, 'prebuilds', `${layout.platform}-${layout.arch}`)
  assertFile(nativePackageJson, context, 'NATIVE_DEP_MISSING', 'node-pty package.json')
  assertFile(nativeLibIndex, context, 'NATIVE_DEP_MISSING', 'node-pty lib/index.js')
  assertDirectory(nativePrebuildsDir, context, 'NATIVE_DEP_MISSING', `node-pty prebuilds/${layout.platform}-${layout.arch}`)

  const nodeBinaries = fs
    .readdirSync(nativePrebuildsDir, { withFileTypes: true })
    .filter(entry => entry.isFile() && entry.name.endsWith('.node'))
    .map(entry => path.join(nativePrebuildsDir, entry.name))
    .sort()
  if (nodeBinaries.length === 0) {
    fail(context, 'NATIVE_DEP_MISSING', `No .node native binaries found in ${nativePrebuildsDir}`, {
      path: nativePrebuildsDir
    })
  }

  let spawnHelper = null
  if (layout.platform === 'darwin') {
    spawnHelper = path.join(nativePrebuildsDir, 'spawn-helper')
    assertFile(spawnHelper, context, 'NATIVE_DEP_MISSING', 'node-pty spawn-helper')
  }

  const hashTargets = [
    layout.executablePath,
    asarPath,
    stampPath,
    unpackedIndexPath,
    ...rendererAssets.map(asset => asset.physicalPath),
    nativePackageJson,
    nativeLibIndex,
    ...nodeBinaries,
    ...(spawnHelper ? [spawnHelper] : [])
  ]
  const hashFiles = {}
  for (const target of hashTargets) {
    const relativePath = normalizeAsarPath(path.relative(layout.packageRoot, target))
    hashFiles[relativePath] = sha256File(target)
  }

  return {
    ok: true,
    packageRoot: layout.packageRoot,
    platform: layout.platform,
    arch: layout.arch,
    executable: path.relative(layout.packageRoot, layout.executablePath).replace(/\\/g, '/'),
    resources: path.relative(layout.packageRoot, layout.resourcesPath).replace(/\\/g, '/'),
    installStamp,
    asar: {
      path: path.relative(layout.packageRoot, asarPath).replace(/\\/g, '/'),
      entryCount: asarEntries.length,
      entries: asarEntries,
      requiredEntries: [...REQUIRED_ASAR_ENTRIES]
    },
    renderer: {
      index: path.relative(layout.packageRoot, unpackedIndexPath).replace(/\\/g, '/'),
      assets: rendererAssets.map(asset => ({
        asarPath: asset.asarPath,
        physicalPath: path.relative(layout.packageRoot, asset.physicalPath).replace(/\\/g, '/')
      }))
    },
    nativeDeps: {
      nodePtyRoot: path.relative(layout.packageRoot, nativeRoot).replace(/\\/g, '/'),
      binaries: nodeBinaries.map(binary => path.basename(binary)),
      spawnHelper: spawnHelper ? path.basename(spawnHelper) : null
    },
    hashes: {
      algorithm: 'sha256',
      files: hashFiles
    }
  }
}

function parseCliArgs(argv) {
  const args = [...argv]
  const options = {}
  let packageRoot = null
  let output = null
  while (args.length > 0) {
    const value = args.shift()
    if (value === '--platform') options.platform = args.shift()
    else if (value === '--arch') options.arch = args.shift()
    else if (value === '--output') output = args.shift()
    else if (!packageRoot) packageRoot = value
    else throw new Error(`Unexpected argument: ${value}`)
  }
  if (!packageRoot) {
    throw new Error('Usage: node desktop-package-validation.cjs <package-root> [--platform win32] [--arch x64] [--output result.json]')
  }
  return { packageRoot, options, output }
}

function main(argv = process.argv.slice(2)) {
  try {
    const { packageRoot, options, output } = parseCliArgs(argv)
    const result = validateDesktopPackage(packageRoot, options)
    if (output) atomicJsonWrite(output, result)
    process.stdout.write(`${JSON.stringify(result)}\n`)
    return 0
  } catch (error) {
    const result = error instanceof DesktopPackageValidationError
      ? error.toJSON()
      : { ok: false, error: { code: 'VALIDATION_COMMAND_FAILED', message: error.message } }
    process.stderr.write(`${JSON.stringify(result)}\n`)
    return 2
  }
}

if (require.main === module) {
  process.exitCode = main()
}

module.exports = {
  atomicJsonWrite,
  DesktopPackageValidationError,
  INSTALL_STAMP_SCHEMA_VERSION,
  REQUIRED_ASAR_ENTRIES,
  normalizeAsarPath,
  parseCliArgs,
  resolvePackageLayout,
  validateDesktopPackage
}
