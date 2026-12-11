import assert from 'node:assert/strict'
import {
  access,
  chmod,
  mkdir,
  readFile,
  rename,
  rm,
  symlink,
  writeFile,
} from 'node:fs/promises'
import { join } from 'node:path'
import { test } from 'node:test'
import { mergeEnv } from '../server/common.ts'
import {
  DATA_DIR_FLAG_RE,
  dataDirectory,
  inspectInstallation,
  providerStatus,
  removeSessionArtifacts,
  resolveCatalogCacheKey as cacheKey,
  resolveSpawnCwd,
} from '../server/preflight.ts'
import { deq, eq, tmpDir } from './helpers.ts'

const neq = (a: unknown, b: unknown) => assert.notEqual(a, b)
const id = '11111111-1111-4111-8111-111111111111'
type Launch = ReturnType<typeof mkL>

const mkL = (
  command: string,
  env: Record<string, string> = {},
  args = ['acp'],
) => ({ command, args, env })

async function wrBin(path: string, script: string) {
  await writeFile(`${path}.next`, script, { mode: 0o755 })
  await rename(`${path}.next`, path)
}

async function assertUnavail(launch: Launch, re: RegExp) {
  const st = await providerStatus(launch)
  eq(st.available, false)
  assert.match(st.diagnostic ?? '', re)
}

async function assertInval(
  bin: string,
  launch: Launch,
  mut: () => Promise<unknown>,
  re: RegExp,
) {
  await wrBin(bin, '#!/bin/sh\necho "1.5.16"\n')
  eq((await providerStatus(launch)).available, true)
  await mut()
  await assertUnavail(launch, re)
}

async function keyChanges(
  launch: Launch,
  mut: () => Promise<unknown>,
  plat?: NodeJS.Platform,
) {
  const before = await cacheKey(launch, plat)
  await mut()
  const after = await cacheKey(launch, plat)
  neq(after, before)
  return { before, after }
}

const rejectCwd = (cwd: string, l: Launch, allowMissingCwd = false) =>
  assert.rejects(
    resolveSpawnCwd(cwd, l, { allowMissingCwd }),
    /Working directory does not exist/,
  )

test('catalog key is environment-order independent and includes launch differences', async () => {
  const l = mkL('/nonexistent/agy-key-test', { A: 'a', B: 'b' })
  const base = await cacheKey(l)
  eq(base, await cacheKey({ ...l, env: { B: 'b', A: 'a' } }))
  neq(base, await cacheKey({ ...l, args: ['acp', '--sandbox'] }))
  neq(base, await cacheKey({ ...l, env: { A: 'changed', B: 'b' } }))
  eq(
    dataDirectory({
      ...l,
      args: [
        'acp',
        '--gemini-dir=/tmp/test-gemini',
        '--app-data-dir',
        'custom',
      ],
    }),
    '/tmp/test-gemini/custom',
  )
  eq(
    dataDirectory({
      ...l,
      args: [
        'acp',
        '--gemini-dir=/tmp/test-gemini',
        '--app-data_dir',
        'bad1',
        '--app_data-dir=bad2',
      ],
    }),
    '/tmp/test-gemini/antigravity-cli',
  )
  eq(DATA_DIR_FLAG_RE.test('--app-data-dir'), true)
  eq(DATA_DIR_FLAG_RE.test('--app_data_dir'), true)
  eq(DATA_DIR_FLAG_RE.test('--app-data_dir'), false)
  eq(DATA_DIR_FLAG_RE.test('--app_data-dir'), false)
})

test('catalog cleanup removes only its closed session and refuses symlinks', async (t) => {
  const root = await tmpDir(t, 'agy-cleanup-')
  const [data, conv] = [join(root, 'app'), join(root, 'app', 'conversations')]
  await mkdir(conv, { recursive: true })
  await mkdir(join(data, 'brain', id), { recursive: true })
  await writeFile(join(conv, `${id}.db`), 'tmp')
  await writeFile(join(conv, 'keep.db'), 'keep')

  await removeSessionArtifacts(data, id)
  await assert.rejects(access(join(data, 'brain', id)))
  await assert.rejects(access(join(conv, `${id}.db`)))
  eq(await readFile(join(conv, 'keep.db'), 'utf8'), 'keep')
  await assert.rejects(removeSessionArtifacts(data, '../escape'), /Unsafe/)

  await symlink(join(conv, 'keep.db'), join(conv, `${id}.db`))
  await assert.rejects(removeSessionArtifacts(data, id), /symlink/)
  await rm(join(conv, `${id}.db`))

  const outside = join(root, 'outside')
  await mkdir(outside)
  await writeFile(join(outside, `${id}.db`), 'outside')
  await rm(conv, { recursive: true })
  await symlink(outside, conv)
  await removeSessionArtifacts(data, id)
  eq(await readFile(join(outside, `${id}.db`), 'utf8'), 'outside')

  const ext = join(root, 'ext-app')
  await mkdir(join(ext, 'conversations'), { recursive: true })
  await writeFile(join(ext, 'conversations', `${id}.db`), 'keep-ext')
  await symlink(ext, join(root, 'linked-app'))
  await removeSessionArtifacts(join(root, 'linked-app'), id)
  eq(await readFile(join(ext, 'conversations', `${id}.db`), 'utf8'), 'keep-ext')
})

test('providerStatus validates version, coalesces/caches probes, and invalidates immediately on changes', async (t) => {
  await assertUnavail(mkL('/nonexistent/agy-test', {}, []), /Cannot run agy/)

  const tmp = await tmpDir(t, 'agy-version-')
  const [bin, log] = [join(tmp, 'fake-agy'), join(tmp, 'calls')]
  const l = mkL(bin, {}, [])
  await wrBin(bin, `#!/bin/sh\necho call >> "${log}"\necho "agy 1.5.16"\n`)

  const [first, second] = await Promise.all([
    providerStatus(l),
    providerStatus(l),
  ])
  deq(first, { available: true })
  eq(second.available, true)
  eq(await readFile(log, 'utf8'), 'call\n')
  eq((await providerStatus(l)).available, true)
  eq(await readFile(log, 'utf8'), 'call\n')

  await rm(bin)
  await assertUnavail(l, /Cannot run agy/)
  await assertInval(
    bin,
    l,
    () => wrBin(bin, '#!/bin/sh\necho "agy 1.5.15"\n'),
    /too old; requires >=1\.5\.16/,
  )
  await assertInval(
    bin,
    l,
    () => wrBin(bin, '#!/bin/sh\necho "agy 1.5.16-rc.1" >&2\n'),
    /too old; requires >=1\.5\.16/,
  )
  await assertInval(
    bin,
    l,
    () => wrBin(bin, '#!/bin/sh\necho "hello world"\n'),
    /Could not determine agy version/,
  )
  await assertInval(
    bin,
    l,
    () => wrBin(bin, '#!/bin/sh\nexit 1\n'),
    /Cannot run agy/,
  )
  await assertInval(bin, l, () => chmod(bin, 0o644), /Cannot run agy/)

  const dd = dataDirectory(
    mkL('agy', { HOME: '/tmp/home-test' }, ['acp', '--gemini-dir', '--stdio']),
    {},
    '/tmp',
  )
  eq(dd, '/tmp/home-test/.gemini/antigravity-cli')
})

test('resolveCatalogCacheKey fingerprints executables without spawning and tracks symlink, atomic replacement, PATH, and chmod changes', async (t) => {
  const tmp = await tmpDir(t, 'agy-catalog-key-')
  const [log, v1, v2, binDir, shadow] = [
    join(tmp, 'spawns'),
    join(tmp, 'v1'),
    join(tmp, 'v2'),
    join(tmp, 'bin'),
    join(tmp, 'shadow'),
  ]
  const linked = join(binDir, 'agy')
  await mkdir(binDir)
  await mkdir(join(shadow, 'agy'), { recursive: true })
  await wrBin(v1, `#!/bin/sh\necho ran >> "${log}"\necho 1.5.16\n`)
  await wrBin(v2, `#!/bin/sh\necho ran >> "${log}"\necho 1.5.17\n`)
  await symlink(v1, linked)

  const l = mkL(linked)
  const k1 = await cacheKey(l)
  assert.match(k1, /^[a-f0-9]{64}$/)
  await assert.rejects(access(log))

  const { after: k2 } = await keyChanges(
    l,
    async () => (await rm(linked), await symlink(v2, linked)),
  )
  const { after: k3 } = await keyChanges(l, () =>
    wrBin(v2, `#!/bin/sh\necho ran >> "${log}"\necho 1.5.18\n`),
  )
  await assert.rejects(access(log))

  const pL = mkL('agy', {
    PATH: `${shadow}:${binDir}`,
    HOME: join(tmp, 'empty-home'),
  })
  const { after: pk2 } = await keyChanges(pL, () =>
    wrBin(v2, `#!/bin/sh\necho ran >> "${log}"\necho 1.5.19\n`),
  )

  await chmod(v2, 0o644)
  const uxKey = await cacheKey(l)
  neq(uxKey, k1)
  neq(uxKey, k2)
  neq(uxKey, k3)
  await rm(linked)
  eq(await cacheKey(l), uxKey)

  const uxPath = await cacheKey(pL)
  neq(uxPath, pk2)
  await rm(v2)
  eq(await cacheKey(pL), uxPath)
})

test('resolveSpawnCwd falls back only when allowed and launch paths are cwd-independent', async (t) => {
  const tmp = await tmpDir(t, 'agy-spawn-cwd-')
  const [existing, missing] = [join(tmp, 'workspace'), join(tmp, 'deleted')]
  await mkdir(existing)
  const rel = mkL('./agy', { HOME: tmp }, ['acp', '--gemini-dir', './custom'])
  eq(await resolveSpawnCwd(existing, rel, { allowMissingCwd: true }), existing)
  eq(
    await resolveSpawnCwd(missing, mkL('agy', { HOME: tmp }), {
      allowMissingCwd: true,
    }),
    tmp,
  )
  await rejectCwd(missing, mkL('agy', { HOME: tmp }))
  await rejectCwd(missing, mkL('./agy', { HOME: tmp }), true)
  await rejectCwd(
    missing,
    mkL('agy', { HOME: tmp }, ['acp', '--gemini-dir', './custom']),
    true,
  )
  await rejectCwd(
    missing,
    mkL('agy', { HOME: join(tmp, 'missing-home') }),
    true,
  )
})

test('resolveCatalogCacheKey handles case-insensitive Path, quoted entries, Windows PATHEXT, and default install fallbacks', async (t) => {
  const tmp = await tmpDir(t, 'agy-xplat-key-')
  const qBin = join(tmp, 'my bin')
  await mkdir(qBin, { recursive: true })
  const pAgy = join(qBin, 'agy')
  await wrBin(pAgy, '#!/bin/sh\necho 1.5.16\n')
  await keyChanges(
    mkL('agy', { Path: `"${qBin}"`, HOME: join(tmp, 'eh') }),
    () => wrBin(pAgy, '#!/bin/sh\necho 1.5.17\n'),
    'linux',
  )

  const pHome = join(tmp, 'posix-home')
  const pDef = join(pHome, '.local', 'bin', 'agy')
  await mkdir(join(pHome, '.local', 'bin'), { recursive: true })
  const pEnv = { PATH: join(tmp, 'miss'), HOME: pHome }
  const [pFb, pCust] = [mkL('agy', pEnv), mkL('custom-agy', pEnv)]
  const cBefore = await cacheKey(pCust, 'linux')
  const { before: pMiss } = await keyChanges(
    pFb,
    () => wrBin(pDef, '#!/bin/sh\necho 1.5.16\n'),
    'linux',
  )
  await keyChanges(pFb, () => wrBin(pDef, '#!/bin/sh\necho 1.5.18\n'), 'linux')
  eq(await cacheKey(pCust, 'linux'), cBefore)
  await chmod(pDef, 0o644)
  eq(await cacheKey(pFb, 'linux'), pMiss)

  const [wSh, wBin] = [join(tmp, 'w-shadow'), join(tmp, 'win bin')]
  await mkdir(join(wSh, 'agy.exe'), { recursive: true })
  await mkdir(wBin, { recursive: true })
  const wExe = join(wBin, 'agy.exe')
  const wPath = mkL('agy', {
    Path: `${wSh}; "${wBin}" ; ""`,
    PathExt: '.COM;.EXE;.BAT;.CMD',
    USERPROFILE: join(tmp, 'weh'),
  })
  await keyChanges(
    wPath,
    () => writeFile(wExe, 'MZ-v1', { mode: 0o644 }),
    'win32',
  )
  await keyChanges(
    wPath,
    () => writeFile(wExe, 'MZ-v2-longer', { mode: 0o644 }),
    'win32',
  )

  const wLocal = join(tmp, 'w-local')
  const wLocalExe = join(wLocal, 'agy', 'bin', 'agy.exe')
  await mkdir(join(wLocal, 'agy', 'bin'), { recursive: true })
  const wEnv = {
    Path: join(tmp, 'w-miss'),
    LocalAppData: wLocal,
    USERPROFILE: join(tmp, 'weh'),
  }
  const [wL, wU, wE, wC] = [
    mkL('agy', wEnv),
    mkL('AGY', wEnv),
    mkL('AGY.EXE', wEnv),
    mkL('other-agy', wEnv),
  ]
  const [uB, eB, wcB] = await Promise.all([
    cacheKey(wU, 'win32'),
    cacheKey(wE, 'win32'),
    cacheKey(wC, 'win32'),
  ])
  await keyChanges(
    wL,
    () => writeFile(wLocalExe, 'MZ-local-1', { mode: 0o644 }),
    'win32',
  )
  neq(await cacheKey(wU, 'win32'), uB)
  neq(await cacheKey(wE, 'win32'), eB)
  eq(await cacheKey(wC, 'win32'), wcB)
  await keyChanges(
    wL,
    () => writeFile(wLocalExe, 'MZ-local-2-updated', { mode: 0o644 }),
    'win32',
  )

  const wProf = join(tmp, 'w-prof')
  const wProfBin = join(wProf, 'AppData', 'Local', 'agy', 'bin')
  await mkdir(wProfBin, { recursive: true })
  const wProfL = mkL('agy', { Path: join(tmp, 'w-miss'), USERPROFILE: wProf })
  await keyChanges(
    wProfL,
    () => writeFile(join(wProfBin, 'agy.exe'), 'MZ-prof-1', { mode: 0o644 }),
    'win32',
  )
})

test('dataDirectory and resolveSpawnCwd fall back through HOME, USERPROFILE, launch.env and baseEnv while ignoring empty strings', async (t) => {
  const tmp = await tmpDir(t, 'agy-home-fb-')
  const [envH, envP, lH, lP] = ['env-h', 'env-p', 'l-h', 'l-p'].map((s) =>
    join(tmp, s),
  )
  const baseEnv = { HOME: join(tmp, 'fb-h') }
  await mkdir(envP)
  await mkdir(lP)

  const l = mkL('agy', { HOME: lH, USERPROFILE: lP })
  const pOnly = mkL('agy', { HOME: '', USERPROFILE: lP })
  const empty = { HOME: '', USERPROFILE: '' }
  const app = (h: string) => join(h, '.gemini', 'antigravity-cli')
  const dirFor = (la: Launch, env: Record<string, string>) =>
    dataDirectory(la, env, tmp, baseEnv)

  eq(dirFor(l, { HOME: envH, USERPROFILE: envP }), app(envH))
  eq(dirFor(l, { HOME: '', USERPROFILE: envP }), app(envP))
  eq(dirFor(l, empty), app(lH))
  eq(dirFor(pOnly, empty), app(lP))
  eq(dirFor(mkL('agy', empty), empty), app(baseEnv.HOME))

  const cwdFor = (env: Record<string, string>) =>
    resolveSpawnCwd(join(tmp, 'del-cwd'), pOnly, {
      env,
      baseEnv,
      allowMissingCwd: true,
    })
  eq(await cwdFor({ HOME: '', USERPROFILE: envP }), envP)
  eq(await cwdFor(empty), lP)
})

test('mergeEnv deduplicates case-variant keys when caseInsensitive is true and preserves them when false', () => {
  deq(
    mergeEnv(
      { Path: 'C:\\old', KEEP: '1', DROP: undefined },
      { PATH: 'C:\\new', IGNORED: undefined },
      true,
    ),
    { KEEP: '1', PATH: 'C:\\new' },
  )
  deq(
    mergeEnv(
      { Path: '/old', KEEP: '1' },
      { PATH: '/new', IGNORED: undefined },
      false,
    ),
    { Path: '/old', KEEP: '1', PATH: '/new' },
  )
})

test('inspectInstallation reports not_installed and installed version, and providerStatus appends SSH sign-in note', async (t) => {
  const tmp = await tmpDir(t, 'agy-inspect-')
  const bin = join(tmp, 'fake-agy')
  await wrBin(bin, '#!/bin/sh\necho "1.5.23"\n')
  const { signal } = new AbortController()
  deq(
    await inspectInstallation({
      launch: { ...mkL(bin), resolved: false },
      signal,
    }),
    { status: 'not_installed' },
  )
  deq(
    await inspectInstallation({
      launch: { ...mkL(bin), resolved: true },
      signal,
    }),
    { status: 'installed', version: '1.5.23' },
  )
  const ssh = await providerStatus(
    mkL(bin, { SSH_CONNECTION: '1.2.3.4 5678 10.0.0.1 22' }),
  )
  eq(ssh.available, true)
  assert.match(ssh.diagnostic ?? '', /SSH session \(SSH_CONNECTION\)/)
})
