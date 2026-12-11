import { execFile } from 'node:child_process'
import { Readable, Writable } from 'node:stream'
import { TransformStream, WritableStream } from 'node:stream/web'
import { setTimeout as delay } from 'node:timers/promises'
import { promisify } from 'node:util'
import * as acp from '@agentclientprotocol/sdk/unstable'
import { spawnProcess, terminateProcess } from '@getpaseo/plugin/server'
import type { ProviderLaunch } from '@getpaseo/plugin/server/provider'
import {
  detachString,
  mergeEnv,
  PACKAGE_VERSION,
  record,
  text,
  type Rec,
} from './common.ts'
import { nativeModelsSchema, type SessionMetadata } from './mapping.ts'
import { RequestPermissionRequestSchema } from './permissions.ts'
import { agyVersionDiagnostic } from './preflight.ts'

const execFileAsync = promisify(execFile)
const isWin = process.platform === 'win32'
const CLOSED = 'Provider connection is closed'
const CANCELED = 'Request canceled'
const NOOP = () => {}
const CANCEL_PERM = { outcome: { outcome: 'cancelled' as const } }
const CANCEL_ELICIT = { action: 'cancel' }
const INIT_REQ = {
  protocolVersion: acp.PROTOCOL_VERSION,
  clientInfo: { name: 'paseo-agy-acp', version: PACKAGE_VERSION },
  clientCapabilities: {
    fs: { readTextFile: false, writeTextFile: false },
    terminal: false,
    elicitation: { form: {} },
  },
}
const sleep = (ms: number, signal?: AbortSignal) =>
  delay(ms, undefined, signal ? { signal } : { ref: false })

export type AcpClient = {
  sessionUpdate: (p: acp.SessionNotification) => Promise<void>
  requestPermission: (
    p: acp.RequestPermissionRequest,
  ) => Promise<acp.RequestPermissionResponse>
  requestElicitation?: (p: Rec) => Promise<Rec>
}
export type ControlTransport = ReturnType<typeof connectAcp>
export type InitializedAcp = Awaited<ReturnType<typeof initializeAcp>>
type ReqOpts = {
  timeoutMs?: number
  idleTimeoutMs?: number
  maxTimeoutMs?: number
  fatalOnTimeout?: boolean
}
type ConnectOpts = {
  requestTimeoutMs?: number
  wrap?: readonly [string, ...string[]]
}

export const abortError = (s: AbortSignal, m = CLOSED) =>
  s.reason instanceof Error ? s.reason : new Error(m)

export async function raceAbort<T>(p: Promise<T>, s?: AbortSignal, m?: string) {
  if (!s) return p
  if (s.aborted) throw (void p.catch(NOOP), abortError(s, m))
  let off!: () => void
  const ab = new Promise<never>((_, rej) => {
    const fn = () => rej(abortError(s, m))
    s.addEventListener('abort', fn, { once: true })
    off = () => s.removeEventListener('abort', fn)
  })
  const v = await Promise.race([p, ab]).finally(off)
  if (s.aborted) throw abortError(s, m)
  return v
}

export const closeDisposableSession = (t: ControlTransport, sid: string) =>
  t
    .request(t.rpc.closeSession({ sessionId: sid }), {
      timeoutMs: 1500,
      fatalOnTimeout: false,
    })
    .then(
      () => !t.closed,
      () => false,
    )

export class TransportTracker {
  private active = new Set<ControlTransport>()
  track(t: ControlTransport) {
    if (!this.active.has(t))
      (this.active.add(t), void t.stopped.finally(() => this.active.delete(t)))
  }
  async closeAll() {
    const all = [...this.active]
    this.active.clear()
    await Promise.all(all.map((t) => t.close().catch(NOOP)))
  }
}

export async function initializeAcp(t: ControlTransport, s?: AbortSignal) {
  if (s?.aborted) throw abortError(s)
  const init = await raceAbort(t.request(t.rpc.initialize(INIT_REQ)), s)
  const diag = agyVersionDiagnostic(init.agentInfo?.version)
  if (diag) throw new Error(diag)
  return init
}

export async function withAcp<T>(
  launch: ProviderLaunch | undefined,
  cwd: string,
  fn: (t: ControlTransport) => Promise<T>,
  o: { signal?: AbortSignal; connect?: typeof connectAcp } = {},
) {
  const { signal: s, connect = connectAcp } = o
  if (s?.aborted) throw abortError(s, CANCELED)
  const t = connect(
    launch,
    cwd,
    {},
    {
      sessionUpdate: async () => {},
      requestPermission: async () => CANCEL_PERM,
    },
    NOOP,
  )
  const close = () => void t.close().catch(NOOP)
  s?.addEventListener('abort', close, { once: true })
  try {
    await initializeAcp(t, s)
    return await raceAbort(fn(t), s, CANCELED)
  } finally {
    s?.removeEventListener('abort', close)
    await t.close().catch(NOOP)
  }
}

async function ownedGroups(
  pid: number,
  signal: AbortSignal,
  env: NodeJS.ProcessEnv,
) {
  const ps = (a: string[]) =>
    execFileAsync('ps', a, {
      encoding: 'utf8',
      timeout: 200,
      killSignal: 'SIGKILL',
      signal,
      env,
    })
  const { stdout } = await ps(['-A', '-o', 'pid=,ppid=,pgid=']).catch((e) => {
    if (
      signal.aborted ||
      e?.killed ||
      /AbortError|ENOENT|ETIMEDOUT/.test(`${e?.name}${e?.code}`)
    )
      throw e
    return ps(['-o', 'pid,ppid,pgid'])
  })
  const procs = stdout
    .split('\n')
    .map((l) => l.trim().split(/\s+/).map(Number))
    .filter((r) => r.length === 3 && r.every(Number.isInteger))
  const owned = new Set([pid]),
    groups = new Set<number>()
  for (let n = 0; n !== owned.size;) {
    n = owned.size
    for (const [id, ppid] of procs) if (owned.has(ppid)) owned.add(id)
  }
  for (const [id, , g] of procs)
    if (owned.has(id) && owned.has(g)) groups.add(g)
  return groups
}

/** Own one ACP process, bounded control requests, and shutdown of its tracked process groups. */
export function connectAcp(
  launch: ProviderLaunch | undefined,
  cwd: string,
  env: Readonly<Record<string, string>>,
  client: AcpClient,
  onExit: (error: Error) => void,
  options?: ConnectOpts,
) {
  const cmd = launch?.command ?? 'agy',
    defMs = options?.requestTimeoutMs ?? 30_000
  const env0 = mergeEnv(launch?.env ?? process.env, env)
  const psEnv = env0.PATH !== undefined ? env0 : mergeEnv(process.env, env0)
  const child = spawnProcess(cmd, launch?.args ?? ['acp'], {
    cwd,
    env: env0,
    stdio: 'pipe',
    detached: !isWin,
    wrap: options?.wrap,
  })
  const { stdin, stdout: out, stderr: err, pid } = child
  const st = {
    closed: false,
    tier: undefined as string | undefined,
    models: undefined as SessionMetadata['models'],
  }
  let stderr = '',
    exitSt = '',
    onExited!: () => void,
    onStopped!: () => void
  err.on('data', (c) => (stderr = detachString((stderr + c).slice(-4096))))
  const errDone = new Promise<void>((r) =>
    ['end', 'close', 'error'].forEach((e) => err.once(e, r)),
  )
  const exited = new Promise<void>((r) => (onExited = r))
  const stopped = new Promise<void>((r) => (onStopped = r))
  const exitErr = (fb: string) =>
    new Error(
      (exitSt ? `${cmd} exited (${exitSt})` : fb) +
        (stderr.trim() ? `: ${stderr.trim()}` : ''),
    )
  const fail = (e: Error) => !st.closed && (void close().catch(NOOP), onExit(e))
  child.on('error', fail)
  child.once('exit', (code, sig) => {
    exitSt = code !== null ? `code ${code}` : `signal ${sig ?? 'unknown'}`
    onExited()
    void Promise.race([errDone, sleep(200)]).then(
      () => (out.destroy(), err.destroy(), fail(exitErr('ACP process exited'))),
    )
  })
  const wire = new Set<() => void>()
  const stdout = Readable.toWeb(out).pipeThrough(
    new TransformStream<Uint8Array, Uint8Array>({
      transform: (c, q) => (
        c.byteLength && wire.forEach((f) => f()),
        q.enqueue(c)
      ),
    }),
  )
  const stream = acp.ndJsonStream(Writable.toWeb(stdin), stdout)
  const writer = stream.writable.getWriter()
  const reply = (id: string | number | null, result: unknown) =>
    writer.write({ jsonrpc: '2.0', id, result })
  const elicit = async (p: unknown) =>
    !st.closed && client.requestElicitation
      ? client.requestElicitation(record(p))
      : CANCEL_ELICIT
  const readable = stream.readable.pipeThrough(
    new TransformStream({
      async transform(msg, q) {
        if ('method' in msg && 'id' in msg) {
          if (msg.method === 'elicitation/create')
            return void elicit(msg.params)
              .catch(() => CANCEL_ELICIT)
              .then((r) => reply(msg.id, r))
              .catch(NOOP)
          if (
            msg.method === 'session/request_permission' &&
            !RequestPermissionRequestSchema.safeParse(msg.params).success
          )
            return void (await reply(msg.id, CANCEL_PERM).catch(NOOP))
        }
        if ('result' in msg) {
          const r = record(msg.result)
          st.models = nativeModelsSchema.safeParse(r.models).data ?? st.models
          st.tier =
            text(record(record(record(r._meta).antigravity).tier).name) ??
            st.tier
        }
        q.enqueue(msg)
      },
      async flush() {
        if (st.closed) return
        await Promise.race([Promise.all([exited, errDone]), sleep(200)])
        fail(exitErr('ACP connection closed'))
      },
    }),
  )
  const cm = acp.methods.client.session,
    { initialize, session: s } = acp.methods.agent
  const conn = acp
    .client()
    .onNotification(cm.update, ({ params }) =>
      st.closed ? Promise.resolve() : client.sessionUpdate(params),
    )
    .onRequest(cm.requestPermission, async ({ params }) =>
      st.closed ? CANCEL_PERM : client.requestPermission(params),
    )
    .connect({
      readable,
      writable: new WritableStream({ write: (m) => writer.write(m) }),
    })
  const { agent: a } = conn
  const rpc = {
    closed: conn.closed,
    initialize: (p: acp.InitializeRequest) => a.request(initialize, p),
    newSession: (p: acp.NewSessionRequest) => a.request(s.new, p),
    loadSession: (p: acp.LoadSessionRequest) => a.request(s.load, p),
    resumeSession: (p: acp.ResumeSessionRequest) => a.request(s.resume, p),
    listSessions: (p: acp.ListSessionsRequest) => a.request(s.list, p),
    closeSession: (p: acp.CloseSessionRequest) => a.request(s.close, p),
    setSessionConfigOption: (p: acp.SetSessionConfigOptionRequest) =>
      a.request(s.setConfigOption, p),
    prompt: (p: acp.PromptRequest) => a.request(s.prompt, p),
    cancel: (p: acp.CancelNotification) => a.notify(s.cancel, p),
  }
  void rpc.closed.then(() => fail(exitErr('ACP connection closed')))
  let closing: Promise<void> | undefined
  async function runClose() {
    st.closed = true
    const groups = new Set<number>(!isWin && pid ? [pid] : [])
    const ac = new AbortController(),
      sig = ac.signal
    let psBroken = false
    const collect = () =>
      psBroken || isWin || !pid || sig.aborted
        ? Promise.resolve()
        : ownedGroups(pid, sig, psEnv).then(
            (gs) => gs.forEach((g) => groups.add(g)),
            () => void (psBroken = true),
          )
    const kill = () => {
      for (const g of groups)
        try {
          process.kill(-g, 'SIGKILL')
        } catch {}
    }
    const at = (ms: number, fn: () => unknown) =>
      void sleep(ms, sig).then(fn, NOOP).catch(NOOP)
    try {
      await Promise.race([
        (async () => {
          const snap = collect()
          await Promise.race([snap, exited])
          if (exitSt) return void (await Promise.race([snap, sleep(50)]))
          stdin.end()
          at(300, () =>
            isWin ? terminateProcess(child) : collect().then(kill),
          )
          at(650, () => child.kill('SIGKILL'))
          await exited
        })(),
        sleep(1100, sig).then(() =>
          Promise.reject(new Error('agy did not exit after termination')),
        ),
      ])
    } finally {
      ac.abort()
      for (const io of [stdin, out, err]) io.destroy()
      if (!isWin) kill()
      onStopped()
    }
  }
  const close = () => (closing ??= runClose())
  function request<T>(op: Promise<T>, o: ReqOpts = {}): Promise<T> {
    let t: NodeJS.Timeout | undefined,
      max: NodeJS.Timeout | undefined,
      onWire: (() => void) | undefined,
      done = false
    const timeout = new Promise<never>((_, rej) => {
      const exp = () => {
        if (done) return
        done = true
        const e = new Error('ACP request timed out')
        if (o.fatalOnTimeout ?? true) fail(e)
        rej(e)
      }
      if (o.idleTimeoutMs === undefined)
        return void (t = setTimeout(exp, o.timeoutMs ?? defMs))
      wire.add(
        (onWire = () => (
          clearTimeout(t),
          (t = setTimeout(exp, o.idleTimeoutMs!))
        )),
      )
      onWire()
      max = setTimeout(exp, o.maxTimeoutMs ?? 300_000)
    })
    return Promise.race([op, timeout]).finally(
      () => (
        (done = true),
        clearTimeout(t),
        clearTimeout(max),
        onWire && wire.delete(onWire)
      ),
    )
  }
  return Object.assign(st, { rpc, exited, stopped, close, request })
}
