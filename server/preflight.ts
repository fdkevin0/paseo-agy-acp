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
export const DATA_DIR_FLAG_RE =
  /^--(?:gemini-dir|gemini_dir|app-data-dir|app_data_dir)$/
const statusCache = new Map<string, number>()
const pending = new Map<string, Promise<p.ProviderStatus>>()
const verRe = /v?(\d+)\.(\d+)\.(\d+)(-[0-9A-Za-z.-]+)?(?:\+[0-9A-Za-z.-]+)?/
const verOutRe = new RegExp(`\\b${verRe.source}\\b`)
const parseVer = (o: { stdout: string; stderr: string }) =>
  `${o.stdout}\n${o.stderr}`.match(verOutRe)?.[0]
const runVer = (cmd: string, env?: Env, signal?: AbortSignal) =>
  execCommand(cmd, ['--version'], {
    env: env ? { ...env } : undefined,
    timeout: 5000,
    maxBuffer: 8192,
    signal,
  })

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
export const resolveHome = (...envs: (Env | undefined)[]) =>
  envs
    .flatMap((e) => [readEnv(e, 'HOME'), readEnv(e, 'USERPROFILE')])
    .find(Boolean) ?? homedir()

async function binaryFingerprint(launch?: Launch, platform?: NodeJS.Platform) {
  const isWin = (platform ?? process.platform) === 'win32'
  const env = c.mergeEnv(launch?.env ?? process.env, undefined, isWin)
  const exts = isWin
    ? [
        ...new Set(
          `.exe;${readEnv(env, 'PATHEXT') ?? '.exe;.cmd;.bat;.com'}`
            .toLowerCase()
            .split(';')
            .map((s) => s.trim())
            .filter(Boolean)
            .map((s) => (s[0] === '.' ? s : `.${s}`)),
        ),
      ]
    : []
  const first = async (xs: Iterable<string>) => {
    for (const f of xs)
      try {
        if (!isWin) await fs.access(f, constants.X_OK)
        const r = await fs.realpath(f),
          st = await fs.stat(r, { bigint: true })
        if (st.isFile())
          return `${r}:${st.dev}:${st.ino}:${st.size}:${st.mtimeNs}`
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
  const delim = platform ? (isWin ? ';' : ':') : delimiter
  for (const raw of (readEnv(env, 'PATH') ?? '').split(delim)) {
    const dir = (isWin ? raw.trim() : raw).replace(/^"|"$/g, '')
    const hit = dir && (await probe(join(dir, cmd)))
    if (hit) return hit
  }
  if (cmd !== 'agy' && !(isWin && /^agy(?:\.exe)?$/i.test(cmd))) return
  const home = resolveHome(env),
    local = readEnv(env, 'LOCALAPPDATA'),
    wb = join('agy', 'bin', 'agy.exe')
  return first(
    new Set(
      isWin
        ? [
            ...(local ? [join(local, wb)] : []),
            join(home, 'AppData', 'Local', wb),
          ]
        : [join(home, '.local', 'bin', 'agy')],
    ),
  )
}
export async function inspectInstallation(
  ctx: p.ProviderInstallationContext,
): Promise<p.ProviderInspection> {
  if (!ctx.launch?.resolved) return { status: 'not_installed' }
  const out = await runVer(ctx.launch.command, ctx.launch.env, ctx.signal)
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
  const probe = runVer(cmd, env).then(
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
export async function resolveCatalogCacheKey(
  launch?: Launch,
  platform?: NodeJS.Platform,
) {
  const fp = await binaryFingerprint(launch, platform)
  const env = Object.entries(c.mergeEnv(launch?.env ?? process.env)).sort(
    ([a], [b]) => (a < b ? -1 : a > b ? 1 : 0),
  )
  return createHash('sha256')
    .update(
      JSON.stringify([
        launch?.command ?? 'agy',
        launch?.args ?? ['acp'],
        env,
        ...(fp ? [fp] : []),
      ]),
    )
    .digest('hex')
}
function cliFlag(args: readonly string[], re: RegExp, def: string) {
  let val = def
  args.forEach((a, i) => {
    const eq = a.indexOf('=')
    if (eq > 0 && re.test(a.slice(0, eq)) && eq + 1 < a.length)
      val = a.slice(eq + 1)
    else if (re.test(a) && args[i + 1] && !args[i + 1].startsWith('-'))
      val = args[i + 1]
  })
  return val
}
const geminiDir = (l?: Launch, e?: Env, base?: Env) =>
  cliFlag(
    l?.args ?? [],
    /^--gemini[-_]dir$/,
    join(resolveHome(e, l?.env, base), '.gemini'),
  )
const isDir = (d: string) =>
  fs.stat(d).then(
    (s) => s.isDirectory(),
    () => false,
  )
export function dataDirectory(
  l?: Launch,
  e?: Env,
  cwd = process.cwd(),
  base?: Env,
) {
  const g = geminiDir(l, e, base)
  const app = cliFlag(
    l?.args ?? [],
    /^--(?:app-data-dir|app_data_dir)$/,
    'antigravity-cli',
  )
  if (isAbsolute(g)) return resolve(g, app)
  try {
    return resolve(realpathSync.native(cwd), g, app)
  } catch {
    return resolve(cwd, g, app)
  }
}
type CwdOpts = { env?: Env; baseEnv?: Env; allowMissingCwd?: boolean }
export async function resolveSpawnCwd(cwd?: string, l?: Launch, o?: CwdOpts) {
  const fb = resolveHome(o?.env, l?.env, o?.baseEnv),
    target = cwd ?? fb
  if (await isDir(target)) return target
  const cmd = l?.command ?? 'agy'
  const indep =
    (isAbsolute(cmd) || !/[/\\]/.test(cmd)) &&
    (cwd === fb || isAbsolute(geminiDir(l, o?.env, o?.baseEnv)))
  if (o?.allowMissingCwd && cwd !== undefined && indep && (await isDir(fb)))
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
      const path = join(dir, name),
        info = await stat(path)
      if (!info) continue
      if (info.isSymbolicLink())
        throw new Error(`Refusing to remove symlink: ${path}`)
      await fs.rm(path, { recursive: info.isDirectory(), force: true })
    }
  }
}
