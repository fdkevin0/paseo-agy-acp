import assert from 'node:assert/strict'
import {
  mkdir,
  readFile,
  realpath,
  rm,
  stat,
  symlink,
  writeFile,
} from 'node:fs/promises'
import { join } from 'node:path'
import { test } from 'node:test'
import { fileURLToPath } from 'node:url'
import type { ProviderLaunch } from '@getpaseo/plugin/server/provider'
import { hashAccountKey } from '@getpaseo/plugin/server/usage'
import {
  AgyUsageSource,
  readLoggedEmail,
  usageWindows,
} from '../server/usage.ts'
import {
  deq,
  eq,
  isolatedEnv,
  tmpDir,
  waitForPidExit,
  writeTimedLog,
} from './helpers.ts'

const mkD = (p: string) => mkdir(p, { recursive: true })
const src = (env: Record<string, string>) => new AgyUsageSource({ env })
const mockScript = fileURLToPath(new URL('./mock-usage.ts', import.meta.url))
const STD = ['-p', '/usage', '--output-format', 'json']
const b = (
  window: string,
  rf?: number | null,
  rt?: string | null,
  ex?: Record<string, unknown>,
) => ({
  window,
  ...(rf !== undefined ? { remaining_fraction: rf } : {}),
  ...(rt !== undefined ? { reset_time: rt } : {}),
  ...ex,
})
const groups = ['Gemini Models', 'Claude and GPT models'].map((name) => ({
  name,
  buckets: [
    b('5h', 0.8, '2026-11-08T10:00:00Z'),
    b('weekly', 0.05, '2026-11-15T10:00:00Z'),
  ],
}))
const envOf = (g: unknown[], ex?: Record<string, unknown>) =>
  JSON.stringify({ ...ex, command: { data: { groups: g } } })
const dDir = (h: string) => join(h, '.gemini', 'antigravity-cli')
const noQuota = (detail: string) => ({
  status: 'unavailable',
  problem: { kind: 'no_quota', detail },
})
const sScope = (home: string, provider = 'agy') => ({
  kind: 'session' as const,
  provider,
  env: { HOME: home },
})
const authL = (e: string) => `applyAuthResult: email=${e}\n`
const oauthL = (e: string) => `OAuth: authenticated successfully as ${e}\n`

async function wrMockBin(binDir: string) {
  await mkD(binDir)
  await writeFile(
    join(binDir, 'agy'),
    `#!/bin/sh\nexec "${process.execPath}" "${mockScript}" "$@"\n`,
    { mode: 0o755 },
  )
  await writeFile(
    join(binDir, 'agy.cmd'),
    `@"${process.execPath}" "${mockScript}" %*\r\n`,
  )
}

const mkL = (
  home: string,
  extraEnv: Record<string, string>,
  extraArgs: string[] = [],
): ProviderLaunch => ({
  command: process.execPath,
  args: [mockScript, 'acp', ...extraArgs],
  env: isolatedEnv(home, extraEnv),
})
const readArgs = async (p: string): Promise<string[]> =>
  JSON.parse(await readFile(p, 'utf8'))
const okFetch = async (
  u: AgyUsageSource,
  inp: Parameters<AgyUsageSource['fetch']>[0],
) => eq((await u.fetch(inp)).status, 'available')

async function chkDisc(
  u: AgyUsageSource,
  scope: Parameters<AgyUsageSource['discover']>[0],
  dir: string,
  label: string,
) {
  const [acct] = await u.discover(scope)
  eq(acct.key, hashAccountKey(dir))
  deq(acct.input, { dataDir: dir })
  eq(acct.label, label)
  return acct
}

async function chkFetchErr(
  u: AgyUsageSource,
  inp: Parameters<AgyUsageSource['fetch']>[0],
  re: RegExp,
) {
  const res = await u.fetch(inp)
  assert.ok(res.status === 'error')
  assert.match(res.error, re)
}

const badStatus = (raw: Record<string, unknown>, re: RegExp) =>
  assert.throws(() => usageWindows(JSON.stringify(raw)), re)

async function chkTier(
  u: AgyUsageSource,
  dir: string,
  inp: Parameters<AgyUsageSource['fetch']>[0],
  tier: string | undefined,
  exp: string | undefined,
) {
  u.rememberTier(dir, tier)
  const res = await u.fetch(inp)
  assert.ok(res.status === 'available')
  eq(res.planLabel, exp)
}

const chkEmail = async (d: string, f: string, c: string, e?: string) => (
  await writeFile(f, c),
  eq(await readLoggedEmail(d), e)
)
const chkTimedEmail = async (
  d: string,
  f: string,
  c: string,
  m: number,
  e?: string,
) => (await writeTimedLog(f, c, m), eq(await readLoggedEmail(d), e))

async function discoverMany(
  u: AgyUsageSource,
  root: string,
  baseEnv: Record<string, string>,
  count: number,
) {
  await Promise.all(
    Array.from({ length: count }, async (_, i) => {
      const h = join(root, `many-${i}`)
      await mkD(dDir(h))
      await writeFile(join(dDir(h), 'cli.log'), authL(`s-${i}@example.test`))
      await u.discover({
        kind: 'session',
        provider: 'agy',
        env: { ...baseEnv, HOME: h },
      })
    }),
  )
}

async function chkRace(
  u: AgyUsageSource,
  home: string,
  flag: string,
  fix: string,
  log: string,
) {
  const dir = dDir(home)
  const pending = u.discover(sScope(home))
  const l = mkL(home, { AGY_USAGE_FIXTURE: fix, AGY_USAGE_ARGS: log }, [flag])
  eq(u.remember(l, {}, home), dir)
  const [acct] = await pending
  eq(acct.key, hashAccountKey(dir))
  await okFetch(u, acct.input)
  deq(await readArgs(log), [flag, ...STD])
}

test('usageWindows validates envelopes, handles non-standard/disabled/whitespace buckets, and enforces status', () => {
  const parsed = usageWindows(envOf(groups))
  eq(parsed[0].usedPct, 20)
  eq(parsed[3].resetsAt, '2026-11-15T10:00:00Z')
  deq(usageWindows(envOf([])), [])
  assert.throws(() => usageWindows('{}'))
  assert.throws(() =>
    usageWindows(
      envOf([
        { name: 'bad', buckets: [{ window: '5h', remaining_fraction: 'NaN' }] },
      ]),
    ),
  )
  eq(
    usageWindows(envOf([{ name: 'unknown', buckets: [b('daily')] }]))[0]
      .usedPct,
    null,
  )
  const protoWins = usageWindows(
    envOf([
      {
        name: 'toString',
        buckets: [b('toString', 0.5), b('constructor', 0.25)],
      },
    ]),
  )
  deq(
    protoWins.map((w) => [w.id, w.label, w.durationSeconds, w.usedPct]),
    [
      ['tostring:toString', 'toString · toString', undefined, 50],
      ['tostring:constructor', 'toString · constructor', undefined, 75],
    ],
  )

  const mixed = usageWindows(
    envOf(
      [
        {
          name: 'Gemini Models',
          buckets: [
            b('weekly', 0.9501999020576477, '   \t\n  ', {
              id: 'gemini-weekly',
              name: 'Weekly Limit Remaining',
              disabled: false,
            }),
            { id: 'credits', name: 'AI Credits', remaining_amount: 500 },
            b('bonus', null, null, { remaining_amount: 100 }),
            b('5h', 0, '2026-11-08T10:00:00Z', { disabled: true }),
            { remaining_amount: 250, window: '' },
            b('5h', 0.943389356136322, '2026-11-22T07:56:41Z', {
              id: null,
              name: null,
            }),
          ],
        },
      ],
      { status: 'SUCCESS', response: '' },
    ),
  )
  deq(
    mixed.map((w) => [
      w.id,
      w.label,
      w.shortLabel,
      w.usedPct,
      w.tone,
      w.resetsAt,
    ]),
    [
      [
        'gemini_models:five_hour',
        'Gemini · 5-hour',
        'Gemini 5h',
        6,
        'ok',
        '2026-11-22T07:56:41Z',
      ],
      ['gemini_models:weekly', 'Gemini · Weekly', 'Gemini wk', 5, 'ok', null],
      [
        'gemini_models:credits',
        'Gemini · AI Credits',
        'Gemini credits',
        null,
        'default',
        null,
      ],
      [
        'gemini_models:bonus',
        'Gemini · bonus',
        'Gemini bonus',
        null,
        'default',
        null,
      ],
    ],
  )

  const emptyCmd = { data: { groups: [] } }
  badStatus(
    {
      status: 'ERROR',
      response: '  Quota backend unavailable  ',
      command: emptyCmd,
    },
    /ERROR.*Quota backend unavailable/,
  )
  badStatus(
    { status: 'ERROR', response: 'Auth token expired' },
    /ERROR.*Auth token expired/,
  )
  badStatus({ status: 'FAILED', response: null, command: null }, /FAILED/)
  badStatus({ status: 'FAILED', response: '   ', command: emptyCmd }, /FAILED/)
})

test('usage discovery resolves USERPROFILE and bounded/EOF/symlink email logs cleanly', async (t) => {
  const root = await tmpDir(t, 'agy-email-')
  const winHome = join(root, 'win-home')
  const winDir = dDir(winHome)
  await mkD(winDir)
  await writeFile(join(winDir, 'cli.log'), authL('win@example.test'))

  const prof = src({ USERPROFILE: winHome })
  await chkDisc(prof, { kind: 'global' }, winDir, 'win@example.test')
  eq(prof.remember(undefined, {}, root), winDir)

  const emp = src({ HOME: '', USERPROFILE: winHome })
  await chkDisc(emp, { kind: 'global' }, winDir, 'win@example.test')
  eq(emp.remember(undefined, { HOME: '' }, root), winDir)

  const [dir, out] = [join(root, 'data'), join(root, 'outside')]
  const [cli, logs] = [join(dir, 'cli.log'), join(dir, 'log')]
  const sub = (n: string) => join(logs, n)
  await mkD(logs)
  eq(await readLoggedEmail(dir), undefined)

  const pad = (c: string, n: number) => c.repeat(n)
  const start = `${pad('x', 11_000)}\n${authL('startup@example.test')}${pad('y', 140_000)}`
  const trunc = 'applyAuthResult: email=truncated@example.test, token=omitted\n'
  const em = (f: string, c: string, e?: string) => chkEmail(dir, f, c, e)
  const emT = (f: string, c: string, m: number, e?: string) =>
    chkTimedEmail(dir, f, c, m, e)
  await em(
    cli,
    `${pad('x', 70_000)}\n${authL('outside@example.test')}${pad('x', 70_000)}`,
  )
  await em(cli, `${pad('x', 65_505)}\n${trunc}${pad('y', 80_000)}`)
  await em(
    cli,
    `${pad('x', 10_000)}\n${authL('complete@example.test')}${pad('z', 55_460)}\n${trunc}${pad('y', 80_000)}`,
    'complete@example.test',
  )
  await em(cli, start, 'startup@example.test')
  await emT(
    cli,
    `${start}\n${oauthL('relogin@example.test')}`,
    10,
    'relogin@example.test',
  )
  await emT(
    sub('cli-old.log'),
    'applyAuthResult: email=old@example.test, token=omitted\n',
    5,
    'relogin@example.test',
  )
  await emT(
    sub('cli-new.log'),
    `${authL('first@example.test')}${oauthL('latest@example.test')}`,
    20,
    'latest@example.test',
  )

  await rm(cli)
  await symlink(sub('cli-new.log'), cli)
  await emT(sub('cli-new.log'), 'no auth banner here\n', 25, 'old@example.test')
  await emT(
    sub('acp-server-1234.log'),
    'applyAuthResult: email=acp@example.test, token=omitted\n',
    30,
    'acp@example.test',
  )

  await rm(cli)
  await writeTimedLog(cli, authL('retained-cli@example.test'), 5)
  await rm(logs, { recursive: true, force: true })
  await mkD(logs)
  await Promise.all(
    Array.from({ length: 12 }, (_, i) =>
      writeTimedLog(sub(`acp-server-${i}.log`), 'no auth\n', 100 + i),
    ),
  )
  await mkdir(sub('cli-ignored-dir.log'))
  eq(await readLoggedEmail(dir), 'retained-cli@example.test')

  await mkD(out)
  await writeFile(join(out, 'secret.log'), authL('leaked@example.test'))
  await rm(logs, { recursive: true, force: true })
  await mkD(logs)
  await rm(cli)
  await symlink(join(out, 'secret.log'), cli)
  await symlink(join(out, 'secret.log'), sub('cli-escape.log'))
  eq(await readLoggedEmail(dir), undefined)

  await rm(cli)
  await writeFile(cli, authL('real@example.test'))
  await symlink(dir, join(root, 'linked-data'))
  eq(await readLoggedEmail(join(root, 'linked-data')), undefined)

  const eof = async (n: string, c: string, e: string) => {
    const d = join(root, n)
    await mkD(d)
    await chkEmail(d, join(d, 'cli.log'), c, e)
  }
  await eof(
    'eof-a',
    'applyAuthResult: email=eof@example.test',
    'eof@example.test',
  )
  await eof(
    'eof-b',
    'OAuth: authenticated successfully as oauth-eof@example.test',
    'oauth-eof@example.test',
  )
})

test('keychain logins without a token file support cold global discovery, account isolation and fast auth abort', async (t) => {
  const home = await tmpDir(t, 'agy-keychain-')
  const [sessH, linkH, custH, binDir] = ['sess', 'link', 'cust', 'bin'].map(
    (s) => join(home, s),
  )
  const [dir, sDir, fix, log, pidF] = [
    dDir(home),
    dDir(sessH),
    join(home, 'q.json'),
    join(home, 'a.json'),
    join(home, 'h.pid'),
  ]
  await Promise.all([mkD(dir), mkD(sDir), mkD(dDir(linkH)), wrMockBin(binDir)])
  await writeFile(
    join(dir, 'cli.log'),
    `${'x'.repeat(11_000)}\n${authL('keychain@example.test')}${'y'.repeat(100_000)}`,
  )
  await writeFile(fix, envOf(groups))
  await symlink(fix, join(dDir(linkH), 'antigravity-oauth-token'))

  const baseEnv = isolatedEnv(home, {
    PATH: binDir,
    AGY_USAGE_FIXTURE: fix,
    AGY_USAGE_ARGS: log,
  })
  const u = src(baseEnv)
  deq(await u.discover(sScope(linkH)), [])

  const acct = await chkDisc(
    u,
    { kind: 'global' },
    dir,
    'keychain@example.test',
  )
  await okFetch(u, acct.input)
  deq(await readArgs(log), STD)

  await u.discover({
    kind: 'session',
    provider: 'agy',
    env: { PATH: '/nonexistent-broken-path' },
  })
  await u.discover({ kind: 'global' })
  await okFetch(u, { dataDir: dir })

  await rm(join(dir, 'cli.log'))
  deq(await u.discover({ kind: 'global' }), [])

  await writeFile(join(sDir, 'cli.log'), authL('session@example.test'))
  const sc = {
    kind: 'session' as const,
    provider: 'agy',
    env: isolatedEnv(sessH, {
      PATH: binDir,
      AGY_USAGE_FIXTURE: fix,
      AGY_USAGE_ARGS: log,
    }),
  }
  const sAcct = await chkDisc(u, sc, sDir, 'session@example.test')
  await okFetch(u, sAcct.input)
  await rm(join(sDir, 'cli.log'))
  deq(await u.discover(sc), [])
  deq(await u.discover({ kind: 'global' }), [])

  const custU = src(baseEnv)
  const custDir = custU.remember(
    {
      command: process.execPath,
      args: [mockScript, 'acp'],
      env: { ...baseEnv, HOME: custH },
    },
    {},
    custH,
  )
  await mkD(custDir)
  await discoverMany(custU, home, baseEnv, 105)
  eq(
    (await custU.discover({ kind: 'global' })).some(
      (a) => a.key === hashAccountKey(custDir),
    ),
    true,
  )
  await okFetch(custU, { dataDir: custDir })

  await rm(log, { force: true })
  await chkFetchErr(
    u,
    { dataDir: dDir(join(home, 'unrem')) },
    /Account launch context is not available/,
  )
  eq(await stat(log).catch(() => null), null)

  await writeFile(join(dir, 'cli.log'), authL('keychain@example.test'))
  const hungU = src({
    ...baseEnv,
    AGY_USAGE_AUTH_HANG: '1',
    AGY_USAGE_PID_FILE: pidF,
  })
  const [hungAcct] = await hungU.discover({ kind: 'global' })
  deq(await hungU.fetch(hungAcct.input), {
    status: 'error',
    error: 'Authentication required; run agy to sign in',
  })
  const pid = Number(await readFile(pidF, 'utf8'))
  assert.ok(Number.isInteger(pid) && pid > 0)
  await waitForPidExit(pid)
})

test('usage discovers account scopes and maps windows, tier and failures through the CLI', async (t) => {
  const root = await realpath(await tmpDir(t, 'agy-usage-'))
  const [home, fix, log] = [
    join(root, 'home'),
    join(root, 'q.json'),
    join(root, 'a.json'),
  ]
  const dir = dDir(home)
  const baseEnv = isolatedEnv(home)
  const u = new AgyUsageSource({ env: baseEnv })
  const launch = mkL(home, { AGY_USAGE_FIXTURE: fix, AGY_USAGE_ARGS: log }, [
    '--stdio',
    '--gemini-dir',
    '.gemini',
    '--app-data-dir=antigravity-cli',
  ])

  await mkdir(dir, { recursive: true })
  const scope = sScope(home)
  deq(await u.discover(scope), [])
  await writeFile(join(dir, 'antigravity-oauth-token'), '')
  deq(await u.discover(scope), [])
  await writeFile(join(dir, 'antigravity-oauth-token'), 'fixture-token')
  const [before] = await u.discover(scope)
  eq(before.key, hashAccountKey(dir))
  deq(before.input, { dataDir: dir })

  await writeFile(join(dir, 'cli.log'), authL('example@example.test'))
  eq(u.remember(launch, {}, home), dir)
  u.rememberTier(dir, 'Google AI Ultra')
  deq(await u.discover(sScope(home, 'codex')), [])

  const acct = await chkDisc(u, scope, dir, 'example@example.test')
  eq((await u.discover(sScope(home, 'antigravity')))[0]?.key, acct.key)
  eq(acct.harness, 'Antigravity')
  deq(await u.discover({ kind: 'global' }), [acct])

  await writeFile(
    fix,
    envOf(groups.map((g) => ({ ...g, buckets: [...g.buckets].reverse() }))),
  )
  const rep = await u.fetch(acct.input)
  assert.ok(rep.status === 'available')
  eq(rep.planLabel, 'Ultra')
  deq(
    rep.windows.map((w) => [w.id, w.usedPct, w.tone, w.label, w.shortLabel]),
    [
      ['gemini_models:five_hour', 20, 'ok', 'Gemini · 5-hour', 'Gemini 5h'],
      ['gemini_models:weekly', 95, 'danger', 'Gemini · Weekly', 'Gemini wk'],
      [
        'claude_and_gpt_models:five_hour',
        20,
        'ok',
        'Claude / GPT · 5-hour',
        'Claude / GPT 5h',
      ],
      [
        'claude_and_gpt_models:weekly',
        95,
        'danger',
        'Claude / GPT · Weekly',
        'Claude / GPT wk',
      ],
    ],
  )
  assert.ok(rep.windows.every((w) => w.summary))
  eq(rep.windows[0].resetsAt, groups[0].buckets[0].reset_time)
  deq(await readArgs(log), [
    '--gemini-dir',
    '.gemini',
    '--app-data-dir=antigravity-cli',
    ...STD,
  ])

  const extra = [
    {
      name: 'Extra',
      buckets: [
        b('daily'),
        b('5h', -1),
        b('weekly', 2),
        b('future', undefined, undefined, {
          id: 'future',
          name: 'Future allowance',
        }),
      ],
    },
  ]
  await writeFile(fix, envOf(extra))
  const cl = await u.fetch(acct.input)
  assert.ok(cl.status === 'available')
  deq(
    cl.windows.map((w) => [w.id, w.usedPct]),
    [
      ['extra:five_hour', 100],
      ['extra:weekly', 0],
      ['extra:daily', null],
      ['extra:future', null],
    ],
  )
  eq(cl.windows[2].label, 'Extra · daily')
  eq(cl.windows[3].label, 'Extra · Future allowance')
  eq(cl.windows[3].shortLabel, 'Extra future')

  const tOk = (tier?: string, exp = tier) =>
    chkTier(u, dir, acct.input, tier, exp)
  await tOk('Google AI Pro', 'Pro')
  await tOk('Google AI Ultra', 'Ultra')
  await tOk('Google AI Ultra Business')
  await tOk('Google AI Future')
  await tOk('Other Pro')
  await tOk(undefined)

  await writeFile(fix, envOf([]))
  deq(await u.fetch(acct.input), noQuota('No usage quota reported'))
  await writeFile(fix, 'invalid JSON')
  eq((await u.fetch(acct.input)).status, 'error')

  u.remember(launch, { AGY_USAGE_FAIL: '1' }, home)
  await chkFetchErr(u, acct.input, /Authentication required/)
  await assert.rejects(u.fetch({ dataDir: '' }))

  u.remember(launch, {}, home)
  await writeFile(fix, envOf(groups))
  await okFetch(u, {
    dataDir: dir,
    command: '/nonexistent/legacy-binary',
    args: ['--legacy'],
  })

  await rm(join(dir, 'antigravity-oauth-token'))
  await okFetch(u, acct.input)
  const fresh = new AgyUsageSource({ env: baseEnv })
  fresh.remember(launch, {}, home)
  const [known] = await fresh.discover(scope)
  await okFetch(fresh, known.input)
})

test('default usage launch, flag-like directory values, deleted workspaces, and discover/remember race behave safely', async (t) => {
  const root = await tmpDir(t, 'agy-usage-args-')
  const [dir, delR, fix, log] = [
    dDir(root),
    join(root, 'del'),
    join(root, 'q.json'),
    join(root, 'a.json'),
  ]
  const ws = join(delR, 'worktree')
  const baseF = { AGY_USAGE_FIXTURE: fix, AGY_USAGE_ARGS: log }
  await Promise.all([mkD(dir), mkD(delR)])
  await writeFile(join(dir, 'antigravity-oauth-token'), 'fixture-token')
  await writeFile(fix, envOf(groups))

  const u = src(isolatedEnv(root))
  u.remember(mkL(root, baseF))
  const [acct] = await u.discover(sScope(root))
  await okFetch(u, acct.input)
  deq(await readArgs(log), STD)

  const flagDir = u.remember(
    {
      command: process.execPath,
      args: [mockScript, '--gemini-dir', '--stdio', 'acp'],
      env: isolatedEnv(root, baseF),
    },
    {},
    root,
  )
  await okFetch(u, { dataDir: flagDir })
  deq(await readArgs(log), ['--gemini-dir', ...STD])

  const fetchDel = async (args: string[]) => {
    await mkD(ws)
    const du = src(isolatedEnv(delR))
    const d = du.remember(mkL(delR, baseF, args), {}, ws)
    await rm(ws, { recursive: true, force: true })
    const accts = await du.discover({ kind: 'global' })
    eq(accts.length, 1)
    eq(accts[0].key, hashAccountKey(d))
    return du.fetch(accts[0].input)
  }

  eq((await fetchDel([])).status, 'available')
  eq((await fetchDel(['--gemini-dir', delR])).status, 'available')
  const rel = await fetchDel(['--gemini-dir', '.gemini'])
  assert.ok(rel.status === 'error')
  assert.match(rel.error, /workspace is missing/)

  const raceU = src(isolatedEnv(root))
  const [raceA, raceB] = [join(root, 'race-a'), join(root, 'race-b')]
  await Promise.all([mkD(dDir(raceA)), mkD(dDir(raceB))])
  await writeFile(join(dDir(raceA), 'cli.log'), authL('a@example.test'))
  await chkRace(raceU, raceA, '--flag-a', fix, log)
  await rm(join(dDir(raceA), 'cli.log'))
  eq((await raceU.discover(sScope(raceA))).length, 1)

  await writeFile(join(dDir(raceB), 'cli.log'), authL('b@example.test'))
  await raceU.discover(sScope(raceB))
  await rm(join(dDir(raceB), 'cli.log'))
  await chkRace(raceU, raceB, '--flag-b', fix, log)
})

test('remember() with launch.env undefined, exit code 2 no_quota vs flag errors, and registration/scope.launch', async (t) => {
  const home = await tmpDir(t, 'agy-usage-edge-')
  const [binDir, fix, log] = [
    join(home, 'bin'),
    join(home, 'q.json'),
    join(home, 'a.json'),
  ]
  await wrMockBin(binDir)
  await writeFile(fix, envOf(groups))

  const envU = src(
    isolatedEnv(home, {
      PATH: binDir,
      AGY_USAGE_FIXTURE: fix,
      AGY_USAGE_ARGS: log,
    }),
  )
  const noEnv = {
    command: 'agy',
    args: ['acp'],
    env: undefined,
  } as unknown as ProviderLaunch
  const dir = envU.remember(noEnv, {}, home)
  eq(dir, dDir(home))
  await okFetch(envU, { dataDir: dir })
  deq(await readArgs(log), STD)

  await writeFile(
    fix,
    envOf([], { status: 'ERROR', response: 'Quota service unavailable' }),
  )
  await chkFetchErr(envU, { dataDir: dir }, /ERROR.*Quota service unavailable/)

  const apiMsg =
    "/usage failed: not available with a Gemini API key; see https://aistudio.google.com/usage for the key's usage"
  const errFix = join(home, 'err.json')
  await writeFile(
    errFix,
    JSON.stringify({
      conversation_id: '',
      status: 'ERROR',
      response: '',
      error: apiMsg,
      finished_reason: 'error',
    }),
  )
  const exitU = src(isolatedEnv(home))
  const runExit = (
    code: string,
    stderr: string,
    extra: Record<string, string> = {},
  ) => {
    const ex = {
      AGY_USAGE_ARGS: log,
      AGY_USAGE_EXIT_CODE: code,
      AGY_USAGE_STDERR: stderr,
      ...extra,
    }
    return exitU.fetch({ dataDir: exitU.remember(mkL(home, ex), {}, home) })
  }
  const fxOpt = { AGY_USAGE_FIXTURE: errFix }

  deq(await runExit('2', `error: ${apiMsg}\n`, fxOpt), noQuota(apiMsg))
  const noSum = '/usage failed: no quota summary is available for this account'
  deq(await runExit('2', `error: ${noSum}\n`), noQuota(noSum))
  const flagErr = await runExit('2', 'unknown flag: --gemini-dir\n')
  assert.ok(flagErr.status === 'error')
  assert.match(flagErr.error, /code 2.*unknown flag: --gemini-dir/)
  const exit1 = await runExit('1', `error: ${apiMsg}\n`, fxOpt)
  assert.ok(exit1.status === 'error')
  assert.match(exit1.error, /code 1/)

  const regU = src(isolatedEnv(home))
  const reg = regU.registration()
  deq(
    [reg.provider, reg.providers, reg.refresh],
    ['agy', ['agy', 'antigravity'], 'manual'],
  )

  const ep = usageWindows(
    envOf([
      {
        name: 'Gemini Models',
        buckets: [
          b('5h', 1, '1970-01-01T00:00:00Z'),
          b('weekly', 0.5, '2026-12-10T00:00:00Z'),
        ],
      },
    ]),
  )
  deq(
    ep.map((w) => [w.resetsAt, w.durationSeconds]),
    [
      [null, 5 * 3600],
      ['2026-12-10T00:00:00Z', 7 * 86_400],
    ],
  )

  await writeFile(fix, envOf(groups))
  const [gH, sH] = [join(home, 'g-home'), join(home, 's-home')]
  const shared = mkL(gH, { AGY_USAGE_ARGS: log, AGY_USAGE_FIXTURE: fix })
  const gAccts = await regU.discover({ kind: 'global', launch: shared })
  deq([gAccts.length, gAccts[0].provider], [1, 'agy'])
  await okFetch(regU, gAccts[0].input)

  const sAccts = await regU.discover({ ...sScope(sH), launch: shared })
  deq([sAccts.length, sAccts[0].key], [1, hashAccountKey(dDir(sH))])
  await okFetch(regU, sAccts[0].input)
})
