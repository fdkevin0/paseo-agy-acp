/** Subscription quota obtained through agy's local /usage command, without a model turn. */
import * as fs from 'node:fs/promises'
import { join } from 'node:path'
import { z } from 'zod'
import { spawnProcess, terminateProcess } from '@getpaseo/plugin/server'
import type { ProviderLaunch } from '@getpaseo/plugin/server/provider'
import * as u from '@getpaseo/plugin/server/usage'
import * as c from './common.ts'
import * as pre from './preflight.ts'

const LOG_CHUNK = 64 * 1024
const AUTH_RE =
  /(?:applyAuthResult:\s*email=|OAuth:\s*authenticated successfully as\s+)([^\s,]+)(?=[,\s])/g
const NO_QUOTA_RE =
  /not available with a Gemini API key|no quota summary is available/i
const STRIP_RE =
  /^--(?:stdio|worker|process-per-session|dangerously-skip-permissions)$/
const DUR: Record<string, number> = { '5h': 18_000, weekly: 604_800 }
const SCOPE_LBL: Record<string, string> = {
  'Gemini Models': 'Gemini',
  'Claude and GPT models': 'Claude / GPT',
}
const AGY_IDS = ['agy', 'antigravity']
const S = z.string().nullish()
const usageInputSchema = z.object({ dataDir: z.string().min(1) })
const bucket = z.object({
  id: S,
  name: S,
  window: S,
  disabled: z.boolean().nullish(),
  remaining_fraction: z.number().finite().nullish(),
  reset_time: S,
})
const grp = z.object({ name: z.string().min(1), buckets: z.array(bucket) })
const groupsSchema = z.object({
  status: S,
  response: S,
  command: z.object({ data: z.object({ groups: z.array(grp) }) }).nullish(),
})
const BAD_JSON = 'Unexpected /usage JSON output from agy'
export function parseUsage(stdout: string) {
  let p: z.infer<typeof groupsSchema>
  try {
    p = groupsSchema.parse(JSON.parse(stdout))
  } catch (cause) {
    throw new Error(BAD_JSON, { cause })
  }
  if (p.status != null && p.status !== 'SUCCESS') {
    const d = p.response?.trim()
    throw new Error(
      `agy /usage returned status ${p.status}${d ? `: ${d}` : ''}`,
    )
  }
  if (!p.command) throw new Error(BAD_JSON)
  return p.command.data.groups.map(({ name, buckets }) => ({
    name,
    buckets: buckets.flatMap((b) => {
      const w = b.window?.trim() ?? ''
      const id = b.id?.trim() || w
      if (b.disabled === true || !id) return []
      return [
        {
          id,
          name: b.name?.trim() || w || id,
          window: w,
          remainingFraction: b.remaining_fraction ?? undefined,
          resetTime: b.reset_time?.trim() ?? '',
        },
      ]
    }),
  }))
}
const clampPct = (r?: number) =>
  r === undefined ? null : Math.round(Math.max(0, Math.min(1, 1 - r)) * 100)
const ORD: Record<string, number> = { '5h': 0, weekly: 1 }
export function usageWindows(stdout: string) {
  return parseUsage(stdout).flatMap(({ name, buckets }) => {
    const id = name
      .toLowerCase()
      .replace(/[^a-z0-9]+/g, '_')
      .replace(/^_|_$/g, '')
    const scope = { id, label: SCOPE_LBL[name] ?? name }
    return buckets
      .toSorted((a, b) => (ORD[a.window] ?? 2) - (ORD[b.window] ?? 2))
      .map((b) => {
        const pct = clampPct(b.remainingFraction)
        const resetsAt =
          !b.resetTime || Date.parse(b.resetTime) <= 0 ? null : b.resetTime
        return u.windowFromReportedDuration({
          durationSeconds: DUR[b.window] ?? null,
          scope,
          unknown: { id: b.id, label: b.name, shortLabel: b.window || b.id },
          utilizationPct: pct,
          resetsAt,
          summary: true,
          tone: u.toneFromUsedPct(pct),
        })
      })
  })
}
const lstat = (p: string) => fs.lstat(p).catch(() => undefined)
const real = (p: string) => fs.realpath(p).catch(() => undefined)
const realDir = async (d: string) =>
  (await lstat(d))?.isDirectory() ? real(d) : undefined
export async function readLoggedEmail(dataDir: string) {
  const base = await realDir(dataDir)
  if (!base) return
  const logDir = join(base, 'log')
  const list: [string, number][] = []
  if ((await lstat(logDir))?.isDirectory())
    for (const n of await fs.readdir(logDir))
      if (/^(?:cli|acp-server)-.*\.log$/.test(n)) {
        const p = join(logDir, n)
        const s = await lstat(p)
        if (s?.isFile()) list.push([p, s.mtimeMs])
      }
  list.sort((a, b) => b[1] - a[1]).splice(10)
  const cli = join(base, 'cli.log')
  const ms = await fs.stat(cli).catch(() => undefined)
  if (ms?.isFile()) list.push([cli, ms.mtimeMs])
  const seen = new Map<string, number>()
  for (const [p, mt] of list) {
    const r = await real(p)
    if (r && c.isContainedIn(r, base) && mt > (seen.get(r) ?? 0))
      seen.set(r, mt)
  }
  for (const [path] of [...seen].sort((a, b) => b[1] - a[1])) {
    const f = await fs.open(path, 'r').catch(() => undefined)
    if (!f) continue
    try {
      const st = await f.stat()
      if (!st.isFile() || st.size <= 0) continue
      for (const off of st.size > LOG_CHUNK ? [st.size - LOG_CHUNK, 0] : [0]) {
        const buf = Buffer.alloc(Math.min(st.size - off, LOG_CHUNK))
        const { bytesRead: n } = await f.read(buf, 0, buf.length, off)
        const s = `${buf.toString('utf8', 0, n)}${off + n >= st.size ? '\n' : ''}`
        const hit = [...s.matchAll(AUTH_RE)].at(-1)?.[1]
        if (hit) return c.detachString(hit)
      }
    } catch {
    } finally {
      await f.close().catch(() => {})
    }
  }
}
const hasToken = async (dir: string) => {
  const b = await realDir(dir)
  const s = b && (await lstat(join(b, 'antigravity-oauth-token')))
  return Boolean(s && s.isFile() && s.size > 0)
}
function usageArgs(args: readonly string[]) {
  const out: string[] = []
  let droppedAcp = false
  for (let i = 0; i < args.length; i++) {
    const a = args[i]
    if (pre.DATA_DIR_FLAGS.has(a)) {
      out.push(a)
      if (args[i + 1] && !args[i + 1].startsWith('-')) out.push(args[++i])
    } else if (!droppedAcp && a === 'acp') droppedAcp = true
    else if (!STRIP_RE.test(a)) out.push(a)
  }
  return [...out, '-p', '/usage', '--output-format', 'json']
}
function extractNoQuota(stdout: string, stderr: string) {
  let d: string | undefined
  try {
    const p = c.record(JSON.parse(stdout.trim()))
    d = c.text(p.error) ?? c.text(p.response)
  } catch {}
  d ??= c.text(stderr)?.replace(/^error:\s*/i, '')
  return d && NO_QUOTA_RE.test(d) ? d : undefined
}
type RunRes =
  { ok: true; stdout: string } | { ok: false; error: string; noQuota?: string }
function runUsageCommand(cmd: string, args: string[], env: Env, cwd?: string) {
  const child = spawnProcess(cmd, args, {
    cwd,
    env: { ...env },
    stdio: ['ignore', 'pipe', 'pipe'],
    detached: process.platform !== 'win32',
  })
  return new Promise<RunRes>((resolve) => {
    let [done, stdout, stderr] = [false, '', '']
    const pipes = [child.stdout, child.stderr]
    const closePipes = () => pipes.forEach((s) => s?.destroy())
    pipes.forEach((s) => s?.setEncoding('utf8').on('error', () => {}))
    const exited = new Promise((r) =>
      child.exitCode !== null || child.signalCode !== null
        ? r(0)
        : child.once('exit', r).once('error', r),
    )
    const claim = () => (done ? false : ((done = true), clearTimeout(t), true))
    const finish = (r: RunRes) => claim() && resolve(r)
    const abort = async (error: string) => {
      if (!claim()) return
      if (process.platform === 'win32' || !child.pid)
        await terminateProcess(child).catch(() => {})
      else
        try {
          process.kill(-child.pid, 'SIGKILL')
        } catch {
          try {
            child.kill('SIGKILL')
          } catch {}
        }
      closePipes()
      await Promise.race([
        exited,
        new Promise((r) => setTimeout(r, 250).unref()),
      ])
      resolve({ ok: false, error })
    }
    const t = setTimeout(
      () => void abort(`${cmd} /usage timed out after 15000ms`),
      15_000,
    )
    child.stdout?.on('data', (s: string) => {
      if (!done && (stdout += s).length > 1024 * 1024)
        void abort('Unexpectedly large /usage output from agy')
    })
    child.stderr?.on('data', (s: string) => {
      if (done) return
      const next = stderr + s
      stderr = c.detachString(next.slice(-4096))
      if (/Authentication required\b/i.test(next))
        void abort('Authentication required; run agy to sign in')
    })
    child.once('error', (e) => {
      closePipes()
      finish({ ok: false, error: c.formatErrorMessage(e) })
    })
    child.once('close', (code, sig) => {
      if (code === 0 && !sig) return finish({ ok: true, stdout })
      const st = code !== null ? `code ${code}` : `signal ${sig ?? 'unknown'}`
      const d = stderr.trim()
      const noQuota =
        code === 2 && !sig ? extractNoQuota(stdout, stderr) : undefined
      const error = `${cmd} exited (${st})${d ? `: ${d}` : ''}`
      finish({ ok: false, error, noQuota })
    })
  })
}
type Env = Readonly<Record<string, string>>
type Entry = { launch?: ProviderLaunch; env?: Env; cwd?: string }
export class AgyUsageSource {
  private tiers = new Map<string, string>()
  private remembered = new Map<string, Entry>()
  private discovered = new Map<string, Entry>()
  private envOverride?: Env
  constructor(opts?: { env?: Env }) {
    this.envOverride = opts?.env
  }
  private baseEnv = () =>
    this.envOverride ? { ...this.envOverride } : c.definedProcessEnv()
  tier = (dir: string) => this.tiers.get(dir)
  rememberTier = (dir: string, tier?: string) =>
    void (tier === undefined
      ? this.tiers.delete(dir)
      : c.setBounded(this.tiers, dir, tier, 100))
  remember(launch?: ProviderLaunch, env: Env = {}, cwd?: string) {
    const home = pre.resolveHome(this.baseEnv())
    const dir = pre.dataDirectory(launch, env, cwd, home)
    this.discovered.delete(dir)
    c.setBounded(this.remembered, dir, { launch, env: { ...env }, cwd }, 100)
    return dir
  }
  async discover(scope: u.UsageScope): Promise<u.UsageAccount[]> {
    if (scope.kind === 'session' && !AGY_IDS.includes(scope.provider)) return []
    const sEnv = scope.kind === 'session' ? scope.env : undefined
    const home = pre.resolveHome(this.baseEnv())
    const dirOf = (l?: ProviderLaunch, e: c.EnvMap = {}, cwd?: string) =>
      pre.dataDirectory(l, e, cwd, home)
    const sDir = scope.launch ? dirOf(scope.launch, sEnv) : undefined
    const remHit = () =>
      [...this.remembered]
        .reverse()
        .find(([d, v]) => dirOf(v.launch, sEnv, v.cwd) === d)?.[0]
    const dirs = sEnv
      ? [sDir ?? remHit() ?? dirOf(undefined, sEnv)]
      : [...this.remembered.keys(), ...(sDir ? [sDir] : []), dirOf()]
    const out: u.UsageAccount[] = []
    for (const dir of new Set(dirs)) {
      const email = await readLoggedEmail(dir)
      const rem = this.remembered.has(dir)
      const inScope = scope.launch !== undefined && dir === sDir
      if (!email && !rem && !inScope && !(await hasToken(dir))) {
        this.discovered.delete(dir)
        continue
      }
      if (!rem) {
        const launch = inScope ? scope.launch : this.discovered.get(dir)?.launch
        const env = sEnv ? { ...sEnv } : undefined
        launch || env
          ? c.setBounded(this.discovered, dir, { launch, env }, 100)
          : this.discovered.delete(dir)
      }
      out.push({
        key: u.hashAccountKey(dir),
        label: email ?? 'Antigravity',
        harness: 'Antigravity',
        provider: 'agy',
        input: { dataDir: dir },
      })
    }
    return out
  }
  async fetch(raw: unknown): Promise<u.UsageReport> {
    const err = (error: string): u.UsageReport => ({ status: 'error', error })
    const noQ = (detail: string) => u.unavailable({ kind: 'no_quota', detail })
    const { dataDir: dir } = usageInputSchema.parse(raw)
    const base = this.baseEnv()
    const home = pre.resolveHome(base)
    const entry = this.remembered.get(dir) ?? this.discovered.get(dir)
    if (!entry && dir !== pre.dataDirectory(undefined, {}, undefined, home))
      return err(
        'Account launch context is not available; open a session or refresh discovery first',
      )
    const { launch, env: eEnv, cwd: eCwd } = entry ?? {}
    const [cmd, args0] = [launch?.command ?? 'agy', launch?.args ?? []]
    const env = c.mergeEnv(launch?.env ?? base, eEnv)
    try {
      let cwd = eCwd
      if (cwd && !(await pre.isExistingDir(cwd))) {
        const ctx = { command: cmd, args: args0, env }
        if (!pre.isCwdIndependentLaunch(cwd, home, ctx, {}, home))
          throw new Error(
            'Remembered workspace is missing and the usage launch depends on relative paths',
          )
        cwd = home
      }
      const run = await runUsageCommand(cmd, usageArgs(args0), env, cwd)
      if (!run.ok) return run.noQuota ? noQ(run.noQuota) : err(run.error)
      const windows = usageWindows(run.stdout)
      if (!windows.length) return noQ('No usage quota reported')
      const planLabel = this.tiers
        .get(dir)
        ?.replace(/^Google AI (Pro|Ultra)$/, '$1')
      return { status: 'available', planLabel, windows }
    } catch (e) {
      return err(c.formatErrorMessage(e))
    }
  }
  registration = (): u.UsageSourceRegistration => ({
    id: 'agy',
    label: 'Antigravity',
    icon: 'icon.svg',
    provider: 'agy',
    providers: AGY_IDS,
    refresh: 'manual',
    input: usageInputSchema,
    discover: (s) => this.discover(s),
    fetch: (i) => this.fetch(i),
  })
}
