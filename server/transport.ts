import { execFile } from 'node:child_process'
import { Readable, Writable } from 'node:stream'
import { TransformStream, WritableStream } from 'node:stream/web'
import { setTimeout as delay } from 'node:timers/promises'
import { promisify } from 'node:util'
import * as acp from '@agentclientprotocol/sdk/unstable'
import { spawnProcess, terminateProcess } from '@getpaseo/plugin/server'
import type { ProviderLaunch } from '@getpaseo/plugin/server/provider'
import { z } from 'zod'
import { detachString, mergeEnv, record, type Rec } from './common.ts'
import { nativeModelsSchema, type SessionMetadata } from './mapping.ts'
import { RequestPermissionRequestSchema } from './permissions.ts'

const execFileAsync = promisify(execFile)
const optStr = z.string().optional()
const tierSchema = z.object({ id: optStr, name: optStr })
const isWin = process.platform === 'win32'
const NOOP = () => {}
const CANCEL_PERM = { outcome: { outcome: 'cancelled' as const } }
const CANCEL_ELICIT = { action: 'cancel' }
const sleep = (ms: number, signal?: AbortSignal) =>
  delay(ms, undefined, signal ? { signal } : { ref: false })
export type AcpClient = {
  sessionUpdate: (p: acp.SessionNotification) => Promise<void>
  requestPermission: (
    p: acp.RequestPermissionRequest,
  ) => Promise<acp.RequestPermissionResponse>
  requestElicitation?: (p: Rec) => Promise<Rec>
}
type ReqOpts = {
  timeoutMs?: number
  idleTimeoutMs?: number
  maxTimeoutMs?: number
  fatalOnTimeout?: boolean
}
type Timer = NodeJS.Timeout | undefined

async function ownedGroups(
  pid: number,
  s: AbortSignal,
  env: NodeJS.ProcessEnv,
) {
  const ps = (a: string[]) =>
    execFileAsync('ps', a, {
      encoding: 'utf8',
      timeout: 200,
      killSignal: 'SIGKILL',
      signal: s,
      env,
    })
  const { stdout } = await ps(['-A', '-o', 'pid=,ppid=,pgid=']).catch((e) => {
    if (
      s.aborted ||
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
  options?: { requestTimeoutMs?: number },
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
  })
  const { stdin, stdout: out, stderr: err, pid } = child
  const st = {
    closed: false,
    tier: undefined as z.infer<typeof tierSchema> | undefined,
    models: undefined as SessionMetadata['models'],
  }
  let stderr = '',
    exitSt = ''
  err.on('data', (c) => (stderr = detachString((stderr + c).slice(-4096))))
  const errDone = new Promise<void>((r) =>
    ['end', 'close', 'error'].forEach((e) => err.once(e, r)),
  )
  let onExited!: () => void, onStopped!: () => void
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
      transform: (c, ctrl) => (
        c.byteLength && wire.forEach((f) => f()),
        ctrl.enqueue(c)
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
      async transform(msg, ctrl) {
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
          const t = record(record(r._meta).antigravity).tier
          st.models = nativeModelsSchema.safeParse(r.models).data ?? st.models
          st.tier = tierSchema.safeParse(t).data ?? st.tier
        }
        ctrl.enqueue(msg)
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
  async function runClose(): Promise<void> {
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
    let t: Timer,
      max: Timer,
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
