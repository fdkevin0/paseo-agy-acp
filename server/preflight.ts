/** Executable discovery and narrowly scoped cleanup of disposable catalog sessions. */
import { createHash } from 'node:crypto'
import { constants, realpathSync } from 'node:fs'
import * as fs from 'node:fs/promises'
import { delimiter, isAbsolute, join, resolve } from 'node:path'
import { homedir } from 'node:os'
import { execCommand } from '@getpaseo/plugin/server'
import type * as p from '@getpaseo/plugin/server/provider'
import * as c from './common.ts'

type Launch = p.ProviderLaunch
type Env = c.EnvMap
const GEMINI_DIR_FLAGS = ['--gemini-dir', '--gemini_dir']
const APP_DATA_FLAGS = ['--app-data-dir', '--app_data_dir']
export const DATA_DIR_FLAGS = new Set([...GEMINI_DIR_FLAGS, ...APP_DATA_FLAGS])
const statusCache = new Map<string, number>()
const pending = new Map<string, Promise<p.ProviderStatus>>()
const verRe = /v?(\d+)\.(\d+)\.(\d+)(-[0-9A-Za-z.-]+)?(?:\+[0-9A-Za-z.-]+)?/
const verOutRe = new RegExp(`\\b${verRe.source}\\b`)
const parseVer = (o: { stdout: string; stderr: string }) =>
  `${o.stdout}\n${o.stderr}`.match(verOutRe)?.[0]

export function agyVersionDiagnostic(version?: string) {
  const m = version?.match(verRe)
  if (!m || m[0] !== version)
    return 'Could not determine agy version; requires >=1.5.16.'
  const ord = +m[1] - 1 || +m[2] - 5 || +m[3] - 16
  if (ord < 0 || (ord === 0 && m[4]))
    return `agy ${version} is too old; requires >=1.5.16. Run agy update.`
}
const readEnv = (e: Env | undefined, k: string) =>
  e?.[k] ||
  Object.entries(e ?? {}).find(
    ([n, v]) => v && n.toLowerCase() === k.toLowerCase(),
  )?.[1]
export const resolveHome = (env?: Env, lEnv?: Env, fb?: string) =>
  [env, lEnv]
    .flatMap((e) => [readEnv(e, 'HOME'), readEnv(e, 'USERPROFILE')])
    .find(Boolean) ??
  (fb || homedir())
type FpOpts = { platform?: NodeJS.Platform; fallbackHome?: string; env?: Env }
export async function binaryFingerprint(launch?: Launch, opts?: FpOpts) {
  const isWin = (opts?.platform ?? process.platform) === 'win32'
  const env = c.mergeEnv(launch?.env ?? process.env, opts?.env, isWin)
  const pe = `.exe;${readEnv(env, 'PATHEXT') ?? '.exe;.cmd;.bat;.com'}`
  const exts = isWin
    ? [
        ...new Set(
          pe
            .toLowerCase()
            .split(';')
            .flatMap((s) =>
              (s = s.trim()) ? [s[0] === '.' ? s : `.${s}`] : [],
            ),
        ),
      ]
    : []
  const first = async (xs: Iterable<string>) => {
    for (const f of xs)
      try {
        if (!isWin) await fs.access(f, constants.X_OK)
        const real = await fs.realpath(f)
        const st = await fs.stat(real, { bigint: true })
        if (st.isFile())
          return `${real}:${st.dev}:${st.ino}:${st.size}:${st.mtimeNs}`
      } catch {}
  }
  const probe = (b: string) =>
    first(
      !isWin || exts.some((e) => b.toLowerCase().endsWith(e))
        ? [b]
        : [...exts.map((e) => `${b}${e}`), b],
    )
  const cmd = launch?.command ?? 'agy'
  if (isAbsolute(cmd) || /[/\\]/.test(cmd)) return probe(cmd)
  const delim = opts?.platform ? (isWin ? ';' : ':') : delimiter
  for (const raw of (readEnv(env, 'PATH') ?? '').split(delim)) {
    const dir = (isWin ? raw.trim() : raw).replace(/^"|"$/g, '')
    const hit = dir && (await probe(join(dir, cmd)))
    if (hit) return hit
  }
  if (cmd !== 'agy' && !(isWin && /^agy(?:\.exe)?$/i.test(cmd))) return
  const home = resolveHome(env, undefined, opts?.fallbackHome)
  const local = readEnv(env, 'LOCALAPPDATA')
  const wb = join('agy', 'bin', 'agy.exe')
  const fbs = isWin
    ? [...(local ? [join(local, wb)] : []), join(home, 'AppData', 'Local', wb)]
    : [join(home, '.local', 'bin', 'agy')]
  return first(new Set(fbs))
}
export async function inspectInstallation(
  ctx: p.ProviderInstallationContext,
): Promise<p.ProviderInspection> {
  if (!ctx.launch?.resolved) return { status: 'not_installed' }
  const out = await execCommand(ctx.launch.command, ['--version'], {
    env: ctx.launch.env,
    timeout: 5000,
    maxBuffer: 8192,
    signal: ctx.signal,
  })
  const v = parseVer(out) ?? out.stdout.trim().split('\n')[0]?.trim()
  return v ? { status: 'installed', version: v } : { status: 'installed' }
}
export async function providerStatus(launch?: Launch) {
  const env = launch?.env ?? process.env
  const ssh = ['SSH_CONNECTION', 'SSH_CLIENT', 'SSH_TTY'].find((n) => env[n])
  const note =
    ssh &&
    `SSH session (${ssh}): agy sign-in can differ from local non-SSH sessions.`
  const withNote = (b: p.ProviderStatus): p.ProviderStatus =>
    note
      ? { ...b, diagnostic: b.diagnostic ? `${b.diagnostic}\n${note}` : note }
      : b
  const key = await resolveCatalogCacheKey(launch)
  if (Date.now() - (statusCache.get(key) ?? 0) < 60_000)
    return withNote({ available: true })
  if (pending.has(key)) return pending.get(key)!
  const cmd = launch?.command ?? 'agy'
  const fail = (diagnostic: string) => (
    statusCache.delete(key),
    withNote({ available: false, diagnostic })
  )
  const probe = execCommand(cmd, ['--version'], { env, timeout: 5000 }).then(
    (out) => {
      const d = agyVersionDiagnostic(parseVer(out))
      if (d) return fail(d)
      c.setBounded(statusCache, key, Date.now(), 100)
      return withNote({ available: true })
    },
    (e) =>
      fail(
        `Cannot run ${cmd === 'agy' ? 'agy --version' : `agy (${cmd} --version)`}: ${c.formatErrorMessage(e)}`,
      ),
  )
  c.setBounded(pending, key, probe, 100)
  void probe.finally(() => pending.get(key) === probe && pending.delete(key))
  return probe
}

function hashLaunchKey(launch?: Launch, env: Env = {}, fp?: string) {
  const sorted = Object.entries(
    c.mergeEnv(launch?.env ?? process.env, env),
  ).sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))
  const json = JSON.stringify([
    launch?.command ?? 'agy',
    launch?.args ?? ['acp'],
    sorted,
    ...(fp !== undefined ? [fp] : []),
  ])
  return createHash('sha256').update(json).digest('hex')
}
export const catalogCacheKey = (launch?: Launch, fp?: string) =>
  hashLaunchKey(launch, {}, fp || undefined)
export const resolveCatalogCacheKey = async (launch?: Launch, opts?: FpOpts) =>
  catalogCacheKey(launch, await binaryFingerprint(launch, opts))

function cliFlag(args: readonly string[], names: string[], def: string) {
  let val = def
  args.forEach((a, i) => {
    const eq = a.indexOf('=')
    if (eq > 0 && names.includes(a.slice(0, eq)) && eq + 1 < a.length)
      val = a.slice(eq + 1)
    else if (names.includes(a) && args[i + 1] && !args[i + 1].startsWith('-'))
      val = args[i + 1]
  })
  return val
}
const geminiDir = (l?: Launch, e: Env = {}, fb?: string) =>
  cliFlag(
    l?.args ?? [],
    GEMINI_DIR_FLAGS,
    join(resolveHome(e, l?.env, fb), '.gemini'),
  )
export const isExistingDir = (dir: string) =>
  fs.stat(dir).then(
    (s) => s.isDirectory(),
    () => false,
  )
export function dataDirectory(
  l?: Launch,
  e: Env = {},
  cwd = process.cwd(),
  fb?: string,
) {
  const g = geminiDir(l, e, fb)
  const app = cliFlag(l?.args ?? [], APP_DATA_FLAGS, 'antigravity-cli')
  if (isAbsolute(g)) return resolve(g, app)
  try {
    return resolve(realpathSync.native(cwd), g, app)
  } catch {
    return resolve(cwd, g, app)
  }
}
export function isCwdIndependentLaunch(
  cwd: string,
  fbCwd: string,
  l?: Launch,
  e: Env = {},
  fb?: string,
) {
  const cmd = l?.command ?? 'agy'
  return (
    (isAbsolute(cmd) || !/[/\\]/.test(cmd)) &&
    (cwd === fbCwd || isAbsolute(geminiDir(l, e, fb)))
  )
}
type CwdOpts = { env?: Env; fallbackHome?: string; allowMissingCwd?: boolean }
export async function resolveSpawnCwd(cwd?: string, l?: Launch, o?: CwdOpts) {
  const env = o?.env ?? {}
  const fb = resolveHome(env, l?.env, o?.fallbackHome)
  const target = cwd ?? fb
  if (await isExistingDir(target)) return target
  if (
    o?.allowMissingCwd &&
    cwd !== undefined &&
    (await isExistingDir(fb)) &&
    isCwdIndependentLaunch(cwd, fb, l, env, o.fallbackHome)
  )
    return fb
  throw new Error(`Working directory does not exist: ${target}`)
}
export async function removeSessionArtifacts(appData: string, id: string) {
  if (!c.sessionIdPattern.test(id)) throw new Error('Unsafe catalog session ID')
  const stat = (p: string) =>
    fs.lstat(p).catch((e) => (c.isMissing(e) ? undefined : Promise.reject(e)))
  if (!(await stat(appData))?.isDirectory()) return
  for (const [sub, ...names] of [
    ['conversations', `${id}.db`, `${id}.db-wal`, `${id}.db-shm`],
    ['brain', id],
  ]) {
    const dir = join(appData, sub)
    if (!(await stat(dir))?.isDirectory()) continue
    for (const name of names) {
      const path = join(dir, name)
      const info = await stat(path)
      if (!info) continue
      if (info.isSymbolicLink())
        throw new Error(`Refusing to remove symlink: ${path}`)
      await fs.rm(path, { recursive: info.isDirectory(), force: true })
    }
  }
}
