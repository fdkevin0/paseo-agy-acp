import assert from 'node:assert/strict'
import { randomUUID } from 'node:crypto'
import {
  copyFileSync,
  existsSync,
  mkdirSync,
  readFileSync,
  renameSync,
  utimesSync,
} from 'node:fs'
import { mkdir, mkdtemp, rename, rm, utimes, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { basename, dirname, join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import type { TestContext } from 'node:test'
import { setTimeout as delay } from 'node:timers/promises'
import type * as acp from '@agentclientprotocol/sdk/unstable'
import {
  PROVIDER_CAPABILITIES,
  ProviderEventSchema,
  type ProviderConfigChanges,
  type ProviderConnection,
  type ProviderEvent as PEv,
  type ProviderInput,
  type ProviderLaunch,
  type ProviderSessionConfig,
  type ProviderTimelineItem as PItem,
} from '@getpaseo/plugin/server/provider'
import { TranscriptReader } from '../server/brain-store.ts'
import type { SessionMetadata } from '../server/mapping.ts'
import { createProvider } from '../server/provider.ts'
import { SessionManager } from '../server/session.ts'
import {
  connectAcp,
  type AcpClient,
  type ControlTransport,
} from '../server/transport.ts'
import { AgyUsageSource } from '../server/usage.ts'

export const eq = (a: unknown, b: unknown, m?: string) => assert.equal(a, b, m)
export const deq = (a: unknown, b: unknown) => assert.deepEqual(a, b)
export const allEq = <T>(a: readonly T[], e: T) =>
  deq(
    a,
    a.map(() => e),
  )
export const END = { stopReason: 'end_turn' as const }
export const CAN = { stopReason: 'cancelled' as const }
const txtUpd =
  (u: 'agent_message_chunk' | 'user_message_chunk') =>
  (text: string): acp.SessionUpdate => ({
    sessionUpdate: u,
    content: { type: 'text', text },
  })
export const acpMsg = txtUpd('agent_message_chunk')
export const acpUser = txtUpd('user_message_chunk')
export async function tmpDir(t: TestContext, pfx: string) {
  const dir = await mkdtemp(join(tmpdir(), pfx))
  t.after(() => rm(dir, { recursive: true, force: true }))
  return dir
}

export function deferred<T = void>() {
  let resolve!: (v: T) => void
  let reject!: (e: unknown) => void
  const promise = new Promise<T>((y, n) => ((resolve = y), (reject = n)))
  return { promise, resolve, reject }
}

function isProcessStopped(pid: number): boolean {
  try {
    process.kill(pid, 0)
  } catch (e) {
    return (e as NodeJS.ErrnoException).code === 'ESRCH'
  }
  if (process.platform !== 'linux') return false
  try {
    return /^\d+ \([^)]*\) Z /.test(readFileSync(`/proc/${pid}/stat`, 'utf8'))
  } catch {
    return true
  }
}

export function killProcessGroupIgnoreMissing(
  pid: number,
  sig: NodeJS.Signals = 'SIGKILL',
): void {
  try {
    process.kill(-pid, sig)
  } catch (e) {
    if ((e as NodeJS.ErrnoException).code !== 'ESRCH') throw e
  }
}

export async function waitForPidExit(pid: number, ms = 5000): Promise<void> {
  for (let i = 0; i < Math.max(1, Math.ceil(ms / 10)); i++) {
    if (isProcessStopped(pid)) return
    await delay(10)
  }
  assert.fail(`Timed out waiting for process ${pid} to exit`)
}

export function createEventCollector(onEvent?: (e: PEv) => void) {
  const events: PEv[] = []
  const ls = new Set<() => void>()
  const emit = (ev: PEv) => {
    const c = structuredClone(ev)
    events.push(c)
    onEvent?.(c)
    for (const fn of [...ls]) fn()
  }
  async function waitCondition(
    pred: () => boolean,
    ms = 5000,
    ok?: () => void,
  ) {
    ok?.()
    if (pred()) return
    let check!: () => void
    let t!: ReturnType<typeof setTimeout>
    const p = new Promise<void>((res, rej) => {
      const run = (fn: () => void) => {
        try {
          ok?.()
          fn()
        } catch (e) {
          rej(e)
        }
      }
      check = () => run(() => pred() && res())
      t = setTimeout(
        () => run(() => assert.fail(`Timeout: ${JSON.stringify(events)}`)),
        ms,
      )
      ls.add(check)
      check()
    })
    return p.finally(() => (clearTimeout(t), ls.delete(check)))
  }
  const wait = async (
    pred: (e: PEv) => boolean,
    ms = 5000,
    ok?: () => void,
  ) => {
    let hit: PEv | undefined
    await waitCondition(() => (hit = events.find(pred)) !== undefined, ms, ok)
    return hit!
  }
  return { events, emit, wait, waitCondition }
}

function collectProviderEvents(
  provider: ProviderConnection,
  onEvent?: (e: PEv) => void,
) {
  const opened = new Map<string, readonly string[]>()
  const protocolErrors: string[] = []
  const col = createEventCollector((ev) => {
    ProviderEventSchema.parse(ev)
    if (ev.type === 'session.opened') {
      if (
        ev.parentSessionId &&
        !opened.get(ev.parentSessionId)?.includes('session.subsession')
      )
        protocolErrors.push(
          `Parent lacks session.subsession: ${ev.parentSessionId}`,
        )
      opened.set(ev.sessionId, ev.capabilities)
    } else if (ev.type === 'session.closed') opened.delete(ev.sessionId)
    onEvent?.(ev)
  })
  provider.onEvent(col.emit)
  const wait = (pred: (e: PEv) => boolean, ms = 5000) =>
    col.wait(pred, ms, () => assert.deepEqual(protocolErrors, []))
  return { events: col.events, protocolErrors, wait }
}

export const isolatedEnv = (home: string, ex: Record<string, string> = {}) => ({
  HOME: home,
  XDG_CONFIG_HOME: join(home, '.config'),
  XDG_CACHE_HOME: join(home, '.cache'),
  PATH: '',
  ...ex,
})

export function sequenceDouble<A extends unknown[], R>(
  fns: readonly ((...a: A) => R)[],
) {
  let i = 0
  return (...a: A): R => (
    assert.ok(
      i < fns.length,
      `Unexpected call #${i + 1} (scripted ${fns.length})`,
    ),
    fns[i++](...a)
  )
}

export const flushObs = async (obs: { poll(): Promise<void> }) => (
  await obs.poll(),
  await obs.poll()
)

export async function writeFileAtomic(
  path: string,
  content: string,
  mtime?: Date,
) {
  const dir = dirname(path)
  await mkdir(dir, { recursive: true })
  const tmp = join(dir, `.${basename(path)}.${randomUUID()}.tmp`)
  await writeFile(tmp, content)
  if (mtime) await utimes(tmp, mtime, mtime)
  await rename(tmp, path)
}

export const writeTimedLog = (path: string, content: string, sec: number) =>
  writeFileAtomic(path, content, new Date(sec * 1000))

export function writeTimedDb(
  dbPath: string,
  populate: (db: DatabaseSync) => void,
  sec: number,
) {
  const dir = dirname(dbPath)
  mkdirSync(dir, { recursive: true })
  const tmp = join(dir, `.${basename(dbPath)}.${randomUUID()}.tmp`)
  if (existsSync(dbPath)) copyFileSync(dbPath, tmp)
  const db = new DatabaseSync(tmp)
  try {
    populate(db)
  } finally {
    db.close()
  }
  utimesSync(tmp, sec, sec)
  renameSync(tmp, dbPath)
}

type BrainRead = Awaited<ReturnType<TranscriptReader['read']>>
type ReadIn = Partial<BrainRead> & Pick<BrainRead, 'rows' | 'reset'>
const norm = (s: ReadIn): BrainRead => ({
  snapshotStepIndices: undefined,
  mtimeMs: 0,
  ...s,
})

export class ScriptedTranscriptReader extends TranscriptReader {
  reads = 0
  private readonly next: () => Promise<BrainRead>
  constructor(steps: readonly (ReadIn | (() => Promise<ReadIn>))[]) {
    super()
    this.next = sequenceDouble(
      steps.map((s) =>
        typeof s === 'function'
          ? async () => norm(await s())
          : async () => norm(s),
      ),
    )
  }
  override async read() {
    this.reads++
    return this.next()
  }
}

export type ToolCallTimelineItem = Extract<PItem, { type: 'tool_call' }>
type TimelineEv = Extract<PEv, { type: 'timeline.item' }>

export const toolCalls = (evs: readonly PEv[]): ToolCallTimelineItem[] =>
  evs.flatMap((e) =>
    e.type === 'timeline.item' && e.item.type === 'tool_call' ? [e.item] : [],
  )

export const compactionEvents = (evs: readonly PEv[]) =>
  evs.filter(
    (e): e is TimelineEv & { item: Extract<PItem, { type: 'compaction' }> } =>
      e.type === 'timeline.item' && e.item.type === 'compaction',
  )

export const eventsOf = <T extends PEv['type']>(
  evs: readonly PEv[],
  type: T,
  sid?: string,
) =>
  evs.filter(
    (e): e is Extract<PEv, { type: T }> =>
      e.type === type &&
      (sid === undefined || ('sessionId' in e && e.sessionId === sid)),
  )

const turnStates = (evs: readonly PEv[], sid?: string, inc = false) =>
  eventsOf(evs, 'session.turn', sid)
    .filter((e) => inc || e.state !== 'started')
    .map((e) => e.state)

const assistantTexts = (evs: readonly PEv[], sid?: string) =>
  eventsOf(evs, 'timeline.item', sid).flatMap((e) =>
    e.item.type === 'assistant_message' ? [e.item.text] : [],
  )

function latestUsage(evs: readonly PEv[], sid?: string) {
  const ev = eventsOf(evs, 'session.usage', sid).at(-1)
  assert.ok(ev, 'Expected at least one session.usage event')
  return ev.usage
}

export const assertTurnStates = (
  evs: readonly PEv[],
  exp: readonly string[],
  sid?: string,
  inc = false,
) => assert.deepEqual(turnStates(evs, sid, inc), exp)

export function expectEventOrder(
  evs: readonly PEv[],
  preds: readonly ((e: PEv) => boolean)[],
) {
  let cur = -1
  for (const [i, pred] of preds.entries()) {
    const idx = evs.findIndex((e, j) => j > cur && pred(e))
    assert.ok(
      idx > cur,
      `Event order predicate #${i} not matched after index ${cur}`,
    )
    cur = idx
  }
}

export const promptText = (p: acp.PromptRequest) =>
  p.prompt.flatMap((b) => (b.type === 'text' ? [b.text] : [])).join('')

const sel = (
  id: string,
  name: string,
  cur: string,
  opts: readonly [string, string][],
  cat?: string,
): acp.SessionConfigOption => ({
  id,
  name,
  type: 'select',
  ...(cat ? { category: cat } : {}),
  currentValue: cur,
  options: opts.map(([value, label]) => ({ value, name: label })),
})

type CfgOverrides = Partial<{
  model: string
  models: readonly [string, string][]
  thoughtLevel: string
  thoughtLevels: readonly string[]
  mode: string
  modes: readonly [string, string][]
}>

export function defaultConfigOptions(
  o?: CfgOverrides,
): acp.SessionConfigOption[] {
  const models = o?.models ?? [
    ['test', 'Test'],
    ['gpt-oss-120b-medium', 'GPT-OSS 120B'],
  ]
  const thoughts = o?.thoughtLevels ?? ['low', 'high']
  const modes = o?.modes ?? [
    ['default', 'Default'],
    ['accept-edits', 'Accept edits'],
    ['plan', 'Plan'],
  ]
  return [
    sel('model', 'Model', o?.model ?? models[0][0], models),
    sel(
      'thought_level',
      'Thinking',
      o?.thoughtLevel ?? thoughts[0],
      thoughts.map((v) => [v, v]),
    ),
    sel('mode', 'Mode', o?.mode ?? modes[0][0], modes, 'mode'),
  ]
}

export interface FakeAcpRuntime {
  readonly id: number
  readonly launch: ProviderLaunch | undefined
  readonly cwd: string
  readonly env: Readonly<Record<string, string>>
  readonly options: Parameters<typeof connectAcp>[5]
  readonly fullAccess: boolean
  readonly client: AcpClient
  readonly transport: ControlTransport
  sessionId: string
  configOptions: acp.SessionConfigOption[]
  models: SessionMetadata['models']
  tier: string | undefined
  closed: boolean
  closeCount: number
  emitUpdate(update: acp.SessionUpdate, sessionId?: string): Promise<void>
  emitCommands(
    commands?: readonly acp.AvailableCommand[],
    sessionId?: string,
  ): void
  requestPermission(
    req: Omit<acp.RequestPermissionRequest, 'sessionId'> & {
      sessionId?: string
    },
  ): Promise<acp.RequestPermissionResponse>
  requestElicitation(
    req: Record<string, unknown>,
  ): Promise<Record<string, unknown>>
  crash(error?: Error | string): void
}

type HFn<P, R> = (params: P, rt: FakeAcpRuntime) => R | Promise<R>
type Val<T> = T | ((rt: FakeAcpRuntime) => T)

export interface FakeAcpHandlers {
  version?: Val<string | null>
  loadSession?: boolean
  resume?: boolean
  list?: boolean
  configOptions?: Val<acp.SessionConfigOption[]>
  models?: Val<SessionMetadata['models']>
  tier?: Val<string | undefined>
  availableCommands?: readonly acp.AvailableCommand[] | false
  nativeId?: Val<string>
  onConnect?: (rt: FakeAcpRuntime) => void
  initialize?: HFn<acp.InitializeRequest, acp.InitializeResponse>
  newSession?: HFn<acp.NewSessionRequest, acp.NewSessionResponse>
  loadSessionHandler?: HFn<acp.LoadSessionRequest, acp.LoadSessionResponse>
  resumeSession?: HFn<acp.ResumeSessionRequest, acp.ResumeSessionResponse>
  listSessions?: HFn<acp.ListSessionsRequest, acp.ListSessionsResponse>
  closeSession?: HFn<acp.CloseSessionRequest, acp.CloseSessionResponse>
  setConfigOption?: HFn<
    acp.SetSessionConfigOptionRequest,
    acp.SetSessionConfigOptionResponse
  >
  prompt?: HFn<acp.PromptRequest, acp.PromptResponse>
  cancel?: HFn<acp.CancelNotification, void>
}

export type FakeAcpHarness = ReturnType<typeof createFakeAcp>

const CANCEL_ELICIT: Record<string, unknown> = { action: 'cancel' }
const CANCEL_PERM: acp.RequestPermissionResponse = {
  outcome: { outcome: 'cancelled' },
}
const valOf = <T>(v: Val<T> | undefined, rt: FakeAcpRuntime, fb: () => T): T =>
  typeof v === 'function'
    ? (v as (r: FakeAcpRuntime) => T)(rt)
    : v === undefined
      ? fb()
      : v

export function createFakeAcp(initial: FakeAcpHandlers = {}) {
  const handlers: FakeAcpHandlers = { ...initial }
  const runtimes: FakeAcpRuntime[] = []
  const calls: Array<{ runtimeId: number; method: string; params: unknown }> =
    []

  const connect: typeof connectAcp = (
    launch,
    cwd,
    env,
    client,
    onExit,
    options,
  ) => {
    const id = runtimes.length + 1
    const [exited, stopped, rpcClosed] = [deferred(), deferred(), deferred()]
    const finishAll = () => (
      exited.resolve(),
      rpcClosed.resolve(),
      stopped.resolve()
    )
    const rt: FakeAcpRuntime = {
      id,
      launch,
      cwd,
      env,
      options,
      fullAccess: Boolean(
        launch?.args.includes('--dangerously-skip-permissions'),
      ),
      client,
      transport: null as unknown as ControlTransport,
      sessionId: '',
      configOptions: [],
      models: undefined,
      tier: undefined,
      closed: false,
      closeCount: 0,
      emitUpdate: (update, sid) =>
        rt.closed
          ? Promise.resolve()
          : client.sessionUpdate({ sessionId: sid ?? rt.sessionId, update }),
      emitCommands: (cmds, sid) => {
        if (cmds === undefined && handlers.availableCommands === false) return
        const list =
          cmds ??
          (handlers.availableCommands || [
            { name: 'compact', description: 'Compact context' },
          ])
        const target = sid ?? rt.sessionId
        setImmediate(() => {
          void rt.emitUpdate(
            {
              sessionUpdate: 'available_commands_update',
              availableCommands: [...list],
            },
            target,
          )
        })
      },
      requestPermission: (req) =>
        rt.closed
          ? Promise.resolve(CANCEL_PERM)
          : client.requestPermission({
              ...req,
              sessionId: req.sessionId ?? rt.sessionId,
            }),
      requestElicitation: async (req) =>
        rt.closed || !client.requestElicitation
          ? CANCEL_ELICIT
          : client.requestElicitation(req).catch(() => CANCEL_ELICIT),
      crash: (err) => {
        if (rt.closed) return
        rt.closed = true
        finishAll()
        onExit(
          err instanceof Error ? err : new Error(err ?? 'ACP process exited'),
        )
      },
    }
    rt.configOptions = structuredClone(
      valOf(handlers.configOptions, rt, defaultConfigOptions),
    )
    rt.models = valOf(handlers.models, rt, () => ({
      availableModels: [{ modelId: 'test-low' }],
    }))
    rt.tier = valOf(handlers.tier, rt, () => 'Google AI Ultra')

    const rec = (method: string, params: unknown) =>
      calls.push({ runtimeId: id, method, params })
    const reload =
      (
        m: 'loadSession' | 'resumeSession',
        k: 'loadSessionHandler' | 'resumeSession',
      ) =>
      async (p: acp.LoadSessionRequest) => {
        rec(m, p)
        rt.sessionId = p.sessionId
        if (handlers[k]) return handlers[k](p, rt)
        rt.emitCommands(undefined, p.sessionId)
        return { configOptions: structuredClone(rt.configOptions) }
      }
    const rpc = {
      closed: rpcClosed.promise,
      initialize: async (p: acp.InitializeRequest) => {
        rec('initialize', p)
        if (handlers.initialize) return handlers.initialize(p, rt)
        const v = valOf(handlers.version, rt, () => '1.5.16')
        const sessionCapabilities = {
          ...(handlers.list === false ? {} : { list: {} }),
          ...(handlers.resume ? { resume: {} } : {}),
        }
        return {
          protocolVersion: 1,
          ...(v === null
            ? {}
            : { agentInfo: { name: 'Antigravity ACP Server', version: v } }),
          agentCapabilities: {
            loadSession: handlers.loadSession ?? true,
            sessionCapabilities,
          },
        }
      },
      newSession: async (p: acp.NewSessionRequest) => {
        rec('newSession', p)
        if (handlers.newSession) {
          const res = await handlers.newSession(p, rt)
          rt.sessionId = res.sessionId
          return res
        }
        rt.sessionId = valOf(handlers.nativeId, rt, randomUUID)
        rt.emitCommands(undefined, rt.sessionId)
        return {
          sessionId: rt.sessionId,
          configOptions: structuredClone(rt.configOptions),
        }
      },
      loadSession: reload('loadSession', 'loadSessionHandler'),
      resumeSession: reload('resumeSession', 'resumeSession'),
      listSessions: async (p: acp.ListSessionsRequest) => (
        rec('listSessions', p),
        handlers.listSessions
          ? handlers.listSessions(p, rt)
          : {
              sessions: [
                {
                  sessionId: 'native-test',
                  cwd: p.cwd ?? cwd,
                  title: 'Test session',
                  _meta: { description: 'Last prompt preview' },
                },
              ],
            }
      ),
      closeSession: async (p: acp.CloseSessionRequest) => (
        rec('closeSession', p),
        handlers.closeSession ? handlers.closeSession(p, rt) : {}
      ),
      setSessionConfigOption: async (p: acp.SetSessionConfigOptionRequest) => {
        rec('setSessionConfigOption', p)
        if (handlers.setConfigOption) return handlers.setConfigOption(p, rt)
        const opt = rt.configOptions.find((o) => o.id === p.configId)
        if (opt?.type === 'select' && typeof p.value === 'string')
          opt.currentValue = p.value
        return { configOptions: structuredClone(rt.configOptions) }
      },
      prompt: async (p: acp.PromptRequest) => {
        rec('prompt', p)
        if (handlers.prompt) return handlers.prompt(p, rt)
        const content = { type: 'text' as const, text: promptText(p) }
        await rt.emitUpdate(
          { sessionUpdate: 'user_message_chunk', content },
          p.sessionId,
        )
        return { stopReason: 'end_turn' as const }
      },
      cancel: async (p: acp.CancelNotification) => (
        rec('cancel', p),
        await handlers.cancel?.(p, rt)
      ),
    } as unknown as ControlTransport['rpc']

    const transport = {
      rpc,
      exited: exited.promise,
      stopped: stopped.promise,
      close: async () => {
        if (rt.closed) return
        rt.closed = true
        rt.closeCount += 1
        finishAll()
      },
      request: async <T>(op: Promise<T>, reqOpts?: { timeoutMs?: number }) => {
        if (reqOpts?.timeoutMs === undefined) return op
        let t: NodeJS.Timeout | undefined
        const to = new Promise<never>((_, rej) => {
          t = setTimeout(
            () => rej(new Error('ACP request timed out')),
            reqOpts.timeoutMs,
          )
        })
        return Promise.race([op, to]).finally(() => clearTimeout(t))
      },
    } as unknown as ControlTransport
    for (const k of ['closed', 'tier', 'models'] as const)
      Object.defineProperty(transport, k, {
        enumerable: true,
        get: () => rt[k],
        set: (v) => void ((rt as unknown as Record<string, unknown>)[k] = v),
      })
    ;(rt as { transport: ControlTransport }).transport = transport
    runtimes.push(rt)
    handlers.onConnect?.(rt)
    return transport
  }

  return {
    connectAcp: connect,
    runtimes,
    calls,
    handlers,
    get current() {
      const rt = runtimes.at(-1)
      assert.ok(rt, 'No FakeAcpRuntime has been spawned yet')
      return rt
    },
  }
}

type OpenIn = Extract<ProviderInput, { type: 'session.open' }>
type OpenOpts = {
  sessionId?: string
  requestId?: string
  history?: 'replay' | 'skip'
  persistence?: OpenIn['persistence']
  config?: Partial<ProviderSessionConfig>
}
type PromptOpts = {
  sessionId?: string
  clientMessageId?: string
  delivery?: 'auto' | 'steer'
}
type PromptPayload =
  string | Extract<ProviderInput, { type: 'session.prompt' }>['prompt']['input']
type PermRes = Extract<
  ProviderInput,
  { type: 'session.permission' }
>['response']
type SessionIn = Parameters<SessionManager['handle']>[0]

const openInput = (cwd: string, o: OpenOpts = {}): OpenIn => ({
  type: 'session.open',
  requestId: o.requestId ?? 'open',
  sessionId: o.sessionId ?? 's',
  history: o.history ?? 'skip',
  ...(o.persistence ? { persistence: o.persistence } : {}),
  config: {
    cwd,
    env: {},
    mcpServers: {},
    settings: {},
    persist: true,
    ...o.config,
  },
})

const promptInput = (
  val: PromptPayload,
  seq: number,
  o: PromptOpts = {},
): Extract<ProviderInput, { type: 'session.prompt' }> => ({
  type: 'session.prompt',
  sessionId: o.sessionId ?? 's',
  prompt: {
    clientMessageId: o.clientMessageId ?? `p${seq}`,
    delivery: o.delivery ?? 'auto',
    input:
      typeof val === 'string'
        ? { type: 'message', content: [{ type: 'text', text: val }] }
        : val,
  },
})

type SidReq = { sessionId?: string; requestId?: string }

function createControls(
  dispatch: (input: SessionIn) => Promise<void>,
  events: PEv[],
) {
  let seq = 0
  const next = (p: string) => `${p}-${++seq}`
  const openedInfo = (sessionId: string) => {
    const opened = eventsOf(events, 'session.opened', sessionId).at(-1)
    const d = opened?.persistence?.data as { sessionId?: string } | undefined
    return { sessionId, nativeId: d?.sessionId ?? '', opened }
  }
  return {
    next,
    openedInfo,
    events,
    eventsOf: <T extends PEv['type']>(type: T, sid?: string) =>
      eventsOf(events, type, sid),
    turns: (sid?: string, inc = false) => turnStates(events, sid, inc),
    tools: (sid?: string) => toolCalls(eventsOf(events, 'timeline.item', sid)),
    assistantTexts: (sid?: string) => assistantTexts(events, sid),
    latestUsage: (sid?: string) => latestUsage(events, sid),
    prompt: (val: PromptPayload, o?: PromptOpts) =>
      dispatch(promptInput(val, ++seq, o)),
    configure: (changes: ProviderConfigChanges, o: SidReq = {}) =>
      dispatch({
        type: 'session.configure',
        requestId: o.requestId ?? next('cfg'),
        sessionId: o.sessionId ?? 's',
        changes,
      }),
    interrupt: (o: SidReq = {}) =>
      dispatch({
        type: 'session.interrupt',
        requestId: o.requestId ?? next('int'),
        sessionId: o.sessionId ?? 's',
      }),
    respondPermission: (
      permissionId: string,
      response: PermRes,
      sessionId = 's',
    ) =>
      dispatch({
        type: 'session.permission',
        sessionId,
        permissionId,
        response,
      }),
    closeSession: (sessionId = 's', requestId?: string) =>
      dispatch({
        type: 'session.close',
        requestId: requestId ?? next('close'),
        sessionId,
      }),
  }
}

type CommonOpts = {
  prefix?: string
  cwd?: string
  env?: Record<string, string>
  launch?: ProviderLaunch
  capabilities?: readonly string[]
  onEvent?: (e: PEv) => void
}
type MgrExtra = Partial<
  Omit<
    ConstructorParameters<typeof SessionManager>[0],
    'launch' | 'usage' | 'capabilities' | 'emit' | 'connectAcp'
  >
>

async function initHarness(
  t: TestContext,
  defPrefix: string,
  o: CommonOpts & { acp?: FakeAcpHarness | FakeAcpHandlers | null },
) {
  const home = await mkdtemp(join(tmpdir(), o.prefix ?? defPrefix))
  const env = isolatedEnv(home, o.env)
  const appDataDir = join(home, '.gemini/antigravity-cli')
  const acp =
    o.acp === null
      ? undefined
      : o.acp && 'connectAcp' in o.acp
        ? o.acp
        : createFakeAcp(o.acp)
  const usage = new AgyUsageSource({ env })
  const launch = o.launch ?? { command: 'agy', args: ['acp'], env }
  const capabilities = o.capabilities ?? PROVIDER_CAPABILITIES
  const dirs = {
    home,
    cwd: o.cwd ?? home,
    env,
    appDataDir,
    brainRoot: join(appDataDir, 'brain'),
    conversationsDir: join(appDataDir, 'conversations'),
  }
  const cleanup = (close: () => Promise<void>) =>
    t.after(
      async () => (
        await close(),
        await rm(home, { recursive: true, force: true })
      ),
    )
  return { dirs, acp, usage, launch, capabilities, cleanup }
}

export async function createSessionHarness(
  t: TestContext,
  opts: CommonOpts & {
    acp?: FakeAcpHarness | FakeAcpHandlers
    managerOptions?: MgrExtra
  } = {},
) {
  const b = await initHarness(t, 'agy-session-', opts)
  const col = createEventCollector(opts.onEvent)
  const manager = new SessionManager({
    launch: b.launch,
    usage: b.usage,
    capabilities: b.capabilities,
    emit: col.emit,
    connectAcp: opts.launch && !opts.acp ? undefined : b.acp!.connectAcp,
    ...opts.managerOptions,
  })
  b.cleanup(() => manager.close())
  const {
    next: _n,
    openedInfo,
    ...controls
  } = createControls((i) => manager.handle(i), col.events)
  return {
    ...b.dirs,
    acp: b.acp!,
    usage: b.usage,
    manager,
    ...controls,
    waitForEvent: col.wait,
    waitCondition: col.waitCondition,
    open: async (o: OpenOpts = {}) => (
      await manager.handle(openInput(b.dirs.cwd, o)),
      openedInfo(o.sessionId ?? 's')
    ),
    close: () => manager.close(),
  }
}

export async function createProviderHarness(
  t: TestContext,
  opts: CommonOpts & { acp?: FakeAcpHarness | FakeAcpHandlers | null } = {},
) {
  const b = await initHarness(t, 'agy-provider-', opts)
  const provider = await createProvider(
    b.usage,
    b.acp ? { connectAcp: b.acp.connectAcp } : undefined,
  ).connect({ versions: [1], capabilities: b.capabilities, launch: b.launch })
  const { events, protocolErrors, wait } = collectProviderEvents(
    provider,
    opts.onEvent,
  )
  b.cleanup(() => provider.close())
  const send = (i: ProviderInput) => provider.send(i)
  const { next, openedInfo, ...controls } = createControls(send, events)
  const { cwd } = b.dirs
  return {
    ...b.dirs,
    acp: b.acp,
    usage: b.usage,
    provider,
    protocolErrors,
    ...controls,
    waitForEvent: wait,
    send,
    open: (o: OpenOpts = {}) => send(openInput(cwd, o)),
    async openReady(o: OpenOpts = {}, ms = 5000) {
      const sid = o.sessionId ?? 's'
      await send(openInput(cwd, o))
      await wait((e) => e.type === 'session.ready' && e.sessionId === sid, ms)
      return openedInfo(sid)
    },
    catalog: (o: { requestId?: string; cwd?: string } = {}) =>
      send({
        type: 'catalog',
        requestId: o.requestId ?? next('cat'),
        cwd: o.cwd ?? cwd,
      }),
    sessions: (
      o: {
        requestId?: string
        cwd?: string
        cursor?: string
        limit?: number
      } = {},
    ) =>
      send({
        type: 'sessions',
        requestId: o.requestId ?? next('list'),
        cwd: o.cwd ?? cwd,
        ...(o.cursor ? { cursor: o.cursor } : {}),
        ...(o.limit !== undefined ? { limit: o.limit } : {}),
      }),
    cancelRequest: (requestId: string) =>
      send({ type: 'request.cancel', requestId }),
    close: () => provider.close(),
  }
}
