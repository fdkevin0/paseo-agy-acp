import assert from 'node:assert/strict'
import { EventEmitter } from 'node:events'
import { mkdir, readFile, rm, symlink, writeFile } from 'node:fs/promises'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { test, type TestContext } from 'node:test'
import type * as acp from '@agentclientprotocol/sdk/unstable'
import type {
  ProviderConfigChanges,
  ProviderEvent,
} from '@getpaseo/plugin/server/provider'
import { readSubagents, TranscriptReader } from '../server/brain-store.ts'
import { extractSilentExecutorError } from '../server/session.ts'
import { SubagentRegistry } from '../server/subagents.ts'
import {
  appendTranscript as app,
  errorStep as errS,
  genericStep as gen,
  plannerStep as pln,
  systemStep as sys,
  userStep as usr,
  writeConversationDb as wrDb,
  writeInbox as wrInbox,
  writeSubagent as wrSub,
  writeTranscript as wr,
} from './brain-fixtures.ts'
import {
  acpMsg as msg,
  assertTurnStates as turnStates,
  CAN,
  compactionEvents,
  createFakeAcp,
  createProviderHarness,
  createSessionHarness,
  defaultConfigOptions,
  deferred,
  deq,
  END,
  eq,
  eventsOf,
  expectEventOrder as inOrder,
  sequenceDouble,
  tmpDir,
  type FakeAcpHarness,
  type FakeAcpRuntime,
} from './helpers.ts'

const NATIVE = '11111111-1111-4111-8111-111111111111'
const CHILD = '22222222-2222-4222-8222-222222222222'
const GRAND = '33333333-3333-4333-8333-333333333333'
const CHILD_A = 'aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa'
const CHILD_B = 'bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb'
const ORCH = 'gemini-pro-orchestrator'
const H2 = 'gemini-4-hydrogen'
const CARB = 'gemini-4-carbon'
const PERS = { version: 1 as const, data: { sessionId: NATIVE } }
const YES_NO: acp.PermissionOption[] = [
  { optionId: 'allow_once', name: 'Allow', kind: 'allow_once' },
  { optionId: 'reject_once', name: 'Deny', kind: 'reject_once' },
]

type H = Awaited<ReturnType<typeof createSessionHarness>>
type PH = Awaited<ReturnType<typeof createProviderHarness>>
type SOpts = NonNullable<Parameters<typeof createSessionHarness>[1]>
type PFn = (
  p: acp.PromptRequest,
  rt: FakeAcpRuntime,
) => Promise<acp.PromptResponse>
type Step = Record<string, unknown>
type PermEv = Extract<ProviderEvent, { type: 'session.permission' }>
type CfgEv = Extract<ProviderEvent, { type: 'session.config' }>
type Opt = acp.SessionConfigOption
type Upd = acp.SessionUpdate

const tc = (
  id: string,
  title: string,
  rawInput: Step,
  kind?: acp.ToolKind,
  extra?: Partial<Extract<Upd, { sessionUpdate: 'tool_call' }>>,
): Upd => ({
  sessionUpdate: 'tool_call',
  toolCallId: id,
  title,
  status: 'in_progress',
  rawInput,
  ...(kind ? { kind } : {}),
  ...extra,
})
const tcu = (
  id: string,
  status: 'completed' | 'failed',
  rawOutput?: unknown,
): Upd => ({
  sessionUpdate: 'tool_call_update',
  toolCallId: id,
  status,
  ...(rawOutput !== undefined ? { rawOutput } : {}),
})
const cmdTc = (
  id: string,
  CommandLine: string,
  ex?: Partial<Extract<Upd, { sessionUpdate: 'tool_call' }>>,
) => tc(id, 'Run run_command', { CommandLine }, 'execute', ex)
const readTc = (
  id: string,
  Path: string,
  ex?: Partial<Extract<Upd, { sessionUpdate: 'tool_call' }>>,
) => tc(id, 'Run read_file', { Path }, 'read', ex)
const emit = async (rt: FakeAcpRuntime, ...xs: Upd[]) => {
  for (const x of xs) await rt.emitUpdate(x)
}
const cmdC = (CommandLine: string, id?: string, ex?: Step) => ({
  ...(id ? { id } : {}),
  name: 'run_command',
  args: { CommandLine, ...ex },
})
const subC = (id: string, Role: string) => ({
  id,
  name: 'invoke_subagent',
  args: { Role },
})
const msgC = (id: string, Recipient: string, Message: string) => ({
  id,
  name: 'send_message',
  args: { Recipient, Message },
})
const pStep = (
  i: number,
  toolCalls: readonly { id?: string; name: string; args?: unknown }[],
  ex?: Step,
) => pln(i, { toolCalls, ...ex })
const subG = (i: number, id: string) =>
  gen(i, JSON.stringify({ conversationId: id }))
const bgS = (i: number, tid: string) =>
  gen(
    i,
    `Tool is running as a background task with task id: ${tid}\n`,
    'RUNNING',
  )
const wrN = (h: H, rows: Step[], opts?: { partial?: string }) =>
  wr(h.brainRoot, NATIVE, rows, opts)
const appN = (h: H, rows: Step[]) => app(h.brainRoot, NATIVE, rows)
const uRes = (
  i: number,
  o: number,
  c?: number,
  stopReason: acp.PromptResponse['stopReason'] = 'end_turn',
): acp.PromptResponse => ({
  stopReason,
  usage: {
    inputTokens: i,
    outputTokens: o,
    ...(c !== undefined ? { cachedReadTokens: c } : {}),
    totalTokens: i + o + (c ?? 0),
  },
})
const permReq = (
  rt: FakeAcpRuntime,
  id: string,
  title: string,
  rawInput: Step,
  opts = YES_NO,
) =>
  rt.requestPermission({
    toolCall: { toolCallId: id, title, rawInput },
    options: opts,
  })
const seqP = (fns: readonly PFn[]) =>
  sequenceDouble<
    [acp.PromptRequest, FakeAcpRuntime],
    Promise<acp.PromptResponse>
  >(fns)
const hasC = (a: FakeAcpHarness, m: string) =>
  a.calls.some((c) => c.method === m)
const lastT = (h: H, id: string) => h.tools().findLast((x) => x.callId === id)!
const lastCfg = (h: { events: ProviderEvent[] }, sid = 's') =>
  eventsOf(h.events, 'session.config', sid).at(-1)?.config
const turnKeys = (evs: readonly ProviderEvent[], sid: string) =>
  eventsOf(evs, 'session.turn', sid).map((e) => `${e.turnId}:${e.state}`)
const lastFail = (evs: readonly ProviderEvent[], sid?: string) =>
  eventsOf(evs, 'session.turn', sid).findLast((e) => e.state === 'failed')
const selOpt = (
  id: string,
  name: string,
  val: string,
  opts: readonly [string, string][],
  cat?: string,
): Opt => ({
  id,
  name,
  type: 'select',
  ...(cat ? { category: cat } : {}),
  currentValue: val,
  options: opts.map(([value, label]) => ({ value, name: label })),
})
const askEl = (
  rt: FakeAcpRuntime,
  id: string,
  q: string,
  ch: readonly string[],
) =>
  rt.requestElicitation({
    sessionId: NATIVE,
    toolCallId: id,
    message: q,
    requestedSchema: {
      type: 'object',
      properties: { q1: { type: 'string', title: q, enum: [...ch] } },
    },
  })
const waitT = (h: H, id: string, st?: string) =>
  h.waitForEvent(
    (e) =>
      e.type === 'timeline.item' &&
      e.item.type === 'tool_call' &&
      e.item.callId === id &&
      (!st || e.item.status === st),
  )
const answerP = async (
  h: H,
  pred: (e: PermEv) => boolean,
  res: Parameters<H['respondPermission']>[1],
) => {
  const ev = (await h.waitForEvent(
    (e) => e.type === 'session.permission' && pred(e),
  )) as PermEv
  await h.respondPermission(ev.request.id, res)
  return ev
}
const mk = (t: TestContext, opts: SOpts = {}) =>
  createSessionHarness(t, {
    ...opts,
    managerOptions: { commandWaitTimeoutMs: 50, ...opts.managerOptions },
    acp:
      opts.acp && 'runtimes' in opts.acp
        ? opts.acp
        : { nativeId: NATIVE, availableCommands: [], ...opts.acp },
  })
const mkP = (t: TestContext, prompt: PFn, opts: SOpts = {}) =>
  mk(t, {
    ...opts,
    acp: { ...(opts.acp && !('runtimes' in opts.acp) ? opts.acp : {}), prompt },
  })

function setOpt(rt: FakeAcpRuntime, p: acp.SetSessionConfigOptionRequest) {
  const opt = rt.configOptions.find((o) => o.id === p.configId)
  if (opt?.type === 'select' && typeof p.value === 'string')
    opt.currentValue = p.value
  return { configOptions: structuredClone(rt.configOptions) }
}

function onceEv(pred: (e: ProviderEvent) => boolean, fn: () => void) {
  let fired = false
  return (e: ProviderEvent) => {
    if (!fired && pred(e)) {
      fired = true
      fn()
    }
  }
}

function throwOnce(message: string) {
  let armed = false
  return {
    arm: () => (armed = true),
    onEvent: () => {
      if (armed) {
        armed = false
        throw new Error(message)
      }
    },
  }
}

async function seedKid(
  h: H,
  kid: string,
  step: number,
  id: string,
  rows: Step[],
  init?: string,
) {
  await wrSub(h.brainRoot, NATIVE, kid, {
    spawnStepIndex: step,
    spawnCallId: id,
    ...(init ? { initContent: init } : {}),
  })
  await wr(h.brainRoot, kid, rows)
}

class GateOnRead extends TranscriptReader {
  private n = 0
  private readonly cfg: [number, () => void, Promise<void>, boolean]
  constructor(
    target: number,
    onEnter: () => void,
    rel: Promise<void>,
    needRows = false,
  ) {
    super()
    this.cfg = [target, onEnter, rel, needRows]
  }
  override async read(root: string, id: string) {
    const res = await super.read(root, id)
    if (!this.cfg[3] || res.rows.length > 0) this.n += 1
    if (this.n === this.cfg[0]) (this.cfg[1](), await this.cfg[2])
    return res
  }
}

async function replayText(root: string, sid: string, rt: FakeAcpRuntime) {
  const path = join(root, sid, '.system_generated/logs/transcript_full.jsonl')
  for (const line of (await readFile(path, 'utf8')).split('\n')) {
    if (!line.trim()) continue
    const r = JSON.parse(line) as { type?: string; content?: unknown }
    if (
      (r.type === 'USER_INPUT' || r.type === 'PLANNER_RESPONSE') &&
      typeof r.content === 'string' &&
      r.content
    )
      await emit(rt, {
        sessionUpdate:
          r.type === 'USER_INPUT'
            ? 'user_message_chunk'
            : 'agent_message_chunk',
        content: { type: 'text', text: r.content },
      })
  }
}

function buildOrchAcp() {
  const st = new Map<number, { model: string; thought: string; mode: string }>()
  const of = (rt: FakeAcpRuntime) =>
    st.get(rt.id) ??
    (st.set(rt.id, { model: ORCH, thought: 'medium', mode: 'default' }),
    st.get(rt.id)!)
  const lvls: [string, string][] = [
    ['low', 'L'],
    ['medium', 'M'],
    ['high', 'H'],
  ]
  const availableModels = [
    ...['low', 'medium', 'high'].map((l) => `${CARB}-${l}`),
    ...['high', 'xhigh', 'medium', 'low'].map((l) => `${H2}-${l}`),
    ORCH,
  ].map((modelId) => ({ modelId }))
  const optsOf = (rt: FakeAcpRuntime): Opt[] => {
    const s = of(rt)
    const o: Opt[] = [
      selOpt('model', 'Model', s.model, [
        [CARB, 'C'],
        [H2, 'H'],
        [ORCH, 'O'],
      ]),
    ]
    if (s.model === H2)
      o.push(selOpt('thought_level', 'T', s.thought, [...lvls, ['xhigh', 'X']]))
    else if (s.model === CARB)
      o.push(
        selOpt(
          'thought_level',
          'T',
          s.thought === 'xhigh' ? (s.thought = 'high') : s.thought,
          lvls,
        ),
      )
    o.push(
      selOpt(
        'mode',
        'Mode',
        s.mode,
        [
          ['default', 'D'],
          ['accept-edits', 'A'],
          ['plan', 'P'],
        ],
        'mode',
      ),
    )
    return o
  }
  return createFakeAcp({
    nativeId: NATIVE,
    availableCommands: [],
    configOptions: optsOf,
    models: () => ({ availableModels }),
    newSession: async (_p, rt) => (
      (rt.models = { availableModels }),
      rt.emitCommands([]),
      { sessionId: NATIVE, configOptions: optsOf(rt) }
    ),
    loadSessionHandler: async (_p, rt) => (
      (rt.models = undefined),
      rt.emitCommands([]),
      { configOptions: optsOf(rt) }
    ),
    setConfigOption: async ({ configId, value }, rt) => {
      const t = optsOf(rt).find((o) => o.id === configId)
      if (!t || t.type !== 'select') throw new Error(`unadvertised ${configId}`)
      if (!t.options.some((o) => 'value' in o && o.value === value))
        throw new Error(`invalid ${configId}=${value}`)
      const s = of(rt)
      if (configId === 'model') s.model = String(value)
      else if (configId === 'thought_level') s.thought = String(value)
      else if (configId === 'mode') s.mode = String(value)
      return { configOptions: optsOf(rt) }
    },
  })
}

async function cfgOk(
  h: PH,
  ch: ProviderConfigChanges,
  rid: string,
  exp: readonly [string, string, string | undefined],
  pred?: (e: CfgEv) => boolean,
) {
  h.events.length = 0
  await h.configure(ch, { sessionId: 's1', requestId: rid })
  const ev = (await h.waitForEvent(
    (e) =>
      e.type === 'session.config' && e.sessionId === 's1' && (!pred || pred(e)),
  )) as CfgEv
  deq([ev.config.model, ev.config.mode, ev.config.thinkingOption], exp)
}

async function cfgErr(h: PH, ch: ProviderConfigChanges, rid: string) {
  await h.configure(ch, { sessionId: 's1', requestId: rid })
  const ev = await h.waitForEvent(
    (e) => e.type === 'request.failed' && e.requestId === rid,
  )
  assert.ok(ev.type === 'request.failed')
  return ev.error.message
}

async function assertRefreshStrips(
  t: TestContext,
  st: 'canceled' | 'failed',
  trigger: (h: H) => Promise<void>,
) {
  const [ent, rel] = [deferred(), deferred()]
  t.after(() => rel.resolve())
  const readSub = sequenceDouble([
    async () => [],
    async () => (ent.resolve(), await rel.promise, []),
  ])
  const h = await mkP(
    t,
    async (_p, rt) => (
      await emit(
        rt,
        tc('mr', 'send_message', { Recipient: CHILD, Message: 'go' }),
      ),
      END
    ),
    {
      capabilities: ['prompt.message', 'session.subsession'],
      managerOptions: { readSubagents: readSub },
    },
  )
  await h.open()
  const run = h.prompt('refresh')
  await ent.promise
  await trigger(h)
  rel.resolve()
  await run
  eq(
    eventsOf(h.events, 'session.opened').some((e) => e.parentSessionId),
    false,
  )
  const items = h.tools().filter((x) => x.callId === 'mr')
  eq(items.length, 1)
  assert.ok(items[0].detail.type === 'sub_agent')
  deq([items[0].detail.childSessionId, items[0].status], [undefined, st])
}

async function verifyGrandchildKill(
  t: TestContext,
  beforeLink?: (root: string) => Promise<void>,
) {
  const home = await tmpDir(t, 'agy-gk-')
  const root = join(home, '.gemini/antigravity-cli/brain')
  const events: ProviderEvent[] = []
  const no = () => false
  const reg = new SubagentRegistry({
    sessionId: 's',
    cwd: home,
    brainRoot: root,
    capabilities: ['session.subsession'],
    emit: (e) => events.push(structuredClone(e)),
    getNativeId: () => NATIVE,
    isParentTurnActive: no,
    isLoading: no,
    isUnavailable: no,
  })
  t.after(() => reg.closeAll())
  await wr(root, CHILD, [
    pStep(0, [{ id: 'sg', name: 'invoke_subagent', args: { Prompt: 'w' } }]),
    subG(1, GRAND),
  ])
  await beforeLink?.(root)
  await wr(root, GRAND, [
    pln(0, 'Grandchild before kill'),
    pStep(1, [cmdC('work', 'p')]),
  ])
  reg.linkSubsession('s', NATIVE, {
    type: 'tool_call',
    id: 'sc',
    callId: 'sc',
    name: 'invoke_subagent',
    status: 'completed',
    error: null,
    detail: { type: 'sub_agent', log: '', childSessionId: CHILD },
  })
  await reg.waitNestedReady()
  eq(reg.hasChild(GRAND), true)
  reg.rememberSubagents(
    [
      {
        conversationId: GRAND,
        state: 'SUBAGENT_STATE_KILLED',
        spawnStepIndex: 1,
      },
    ],
    CHILD,
  )
  await reg.syncKilledChildren([])
  const gSid = `s:child:${GRAND}`
  inOrder(events, [
    (e) =>
      e.type === 'timeline.item' &&
      e.sessionId === gSid &&
      e.item.type === 'assistant_message' &&
      e.item.text === 'Grandchild before kill',
    (e) =>
      e.type === 'session.turn' &&
      e.sessionId === gSid &&
      e.state === 'canceled',
  ])
  eq(reg.isChildResumable(GRAND), false)
}

function kidTurnKeys(
  evs: readonly ProviderEvent[],
  kid: string,
  pairs: readonly [number, string][],
) {
  const sid = `s:child:${kid}`
  deq(
    turnKeys(evs, sid),
    pairs.map(([n, st]) => `${sid}:turn:${n}:${st}`),
  )
}

async function waitCmds(
  t: TestContext,
  opts: {
    resume?: boolean
    persisted?: boolean
    history?: 'replay' | 'skip'
    init: readonly acp.AvailableCommand[]
  },
) {
  const h = await createSessionHarness(t, {
    capabilities: ['prompt.message', 'prompt.command', 'session.persistence'],
    managerOptions: { commandWaitTimeoutMs: 60_000 },
    acp: {
      nativeId: CHILD,
      resume: opts.resume ?? false,
      availableCommands: false,
      configOptions: [],
    },
  })
  const pers = opts.persisted
    ? { version: 1 as const, data: { sessionId: CHILD } }
    : undefined
  const opening = h.open({ history: opts.history ?? 'skip', persistence: pers })
  await h.waitForEvent((e) => e.type === 'session.opened')
  eq(eventsOf(h.events, 'session.ready').length, 0)
  await emit(h.acp.current, {
    sessionUpdate: 'available_commands_update',
    availableCommands: [...opts.init],
  })
  await opening
  inOrder(h.events, [
    (e) => e.type === 'session.commands',
    (e) => e.type === 'session.ready',
  ])
  return h
}

test('stall failure interrupts native session and rejects between-turn permissions, while ERROR_MESSAGE does not', async (t) => {
  let lateOut: unknown
  const allow = [{ optionId: 'a', name: 'Allow', kind: 'allow_once' as const }]
  const onCfg = sequenceDouble<
    [acp.SetSessionConfigOptionRequest, FakeAcpRuntime],
    Promise<{ configOptions: Opt[] }>
  >([
    async (p, rt) => setOpt(rt, p),
    async (p, rt) => {
      const res = setOpt(rt, p)
      lateOut = (await permReq(rt, 'lp', 'probe', {}, allow)).outcome
      return res
    },
  ])
  const h = await mkP(
    t,
    seqP([
      async () => (await wrN(h, [usr(0, 'e'), errS(1, 'Quota exceeded')]), END),
      async () => (
        await appN(h, [usr(4, 's'), pln(5, { status: 'RUNNING' })]),
        END
      ),
    ]),
    {
      capabilities: ['prompt.message', 'permission', 'session.configure'],
      managerOptions: { stallTimeoutMs: 30, backgroundProbeTimeoutMs: 2000 },
      acp: { setConfigOption: onCfg },
    },
  )
  await h.open({ config: { mode: 'full-access' } })
  await h.prompt('error-step')
  turnStates(h.events, ['failed'])
  eq(hasC(h.acp, 'cancel'), false)
  h.events.length = 0
  await h.prompt('stall')
  turnStates(h.events, ['failed'])
  await h.configure({ thinkingOption: 'high' })
  eq(hasC(h.acp, 'cancel'), true)
  deq(lateOut, { outcome: 'cancelled' })
})

test('ownership refresh strips native IDs on close/crash and syncKilledChildren cancels grandchildren', async (t) => {
  await assertRefreshStrips(t, 'canceled', (h) => h.closeSession('s', 'close'))
  await assertRefreshStrips(t, 'failed', async (h) => {
    h.acp.current.crash('SIGKILL')
    await h.waitForEvent((e) => e.type === 'session.runtime_failed')
  })
  await verifyGrandchildKill(t)
  await verifyGrandchildKill(t, (root) =>
    wrSub(root, CHILD, GRAND, {
      state: 'SUBAGENT_STATE_KILLED',
      skipInit: true,
    }),
  )
})

test('turn teardown rejects re-entrant prompt on permission_resolved, allows immediate follow-up, and survives close during terminalize', async (t) => {
  let reent: Promise<unknown> | undefined
  let follow: Promise<unknown> | undefined
  let nextP!: (id: string) => Promise<unknown>
  const bus = new EventEmitter()
  const onTurn = sequenceDouble([
    () => {},
    () => (follow = nextP('f')),
    () => {},
    () => {},
  ])
  bus.once('session.permission_resolved', () => (reent = nextP('r')))
  bus.on('session.turn', () => onTurn())
  const h = await mkP(
    t,
    seqP([
      async (_p, rt) => (
        void permReq(rt, 'dt', 'run_command', { CommandLine: 'echo d' }),
        END
      ),
      async () => CAN,
    ]),
    {
      capabilities: ['prompt.message', 'permission'],
      onEvent: (e) => bus.emit(e.type, e),
    },
  )
  nextP = (id) =>
    h.prompt('c', { clientMessageId: id }).then(
      () => 'ok',
      (e: unknown) => e,
    )
  await h.open()
  await h.prompt('dangling', { clientMessageId: 'd' })
  const err = await reent
  assert.ok(err instanceof Error)
  assert.match(err.message, /Session already has an active turn/)
  eq(await follow, 'ok')
  turnStates(
    h.events,
    ['started', 'completed', 'started', 'canceled'],
    undefined,
    true,
  )

  let closing: Promise<void> | undefined
  let doClose!: () => void
  const b2 = new EventEmitter()
  const onItem = sequenceDouble([() => {}, () => {}, () => doClose()])
  b2.on('timeline.item', () => onItem())
  const h2 = await mkP(
    t,
    async (_p, rt) => (
      await wrN(h2, [usr(1, 'd'), pln(2)]),
      await emit(rt, tc('dt', 'run_command', { CommandLine: 'x' })),
      END
    ),
    { capabilities: ['prompt.message'], onEvent: (e) => b2.emit(e.type, e) },
  )
  doClose = () => (closing = h2.closeSession('s', 'close'))
  await h2.open()
  await h2.prompt('d')
  await closing
  turnStates(h2.events, ['started', 'completed'], undefined, true)
  inOrder(h2.events, [
    (e) => e.type === 'session.turn' && e.state === 'completed',
    (e) => e.type === 'session.closed',
  ])
})

test('ownership read failures do not poison subsequent ACP notifications', async (t) => {
  const h = await mkP(
    t,
    async (_p, rt) => (
      await emit(
        rt,
        tc('mr', 'send_message', { Recipient: CHILD, Message: 'go' }),
      ),
      END
    ),
    { capabilities: ['prompt.message', 'session.subsession'] },
  )
  const sysDir = join(h.brainRoot, NATIVE, '.system_generated')
  const out = join(h.home, 'outside')
  const meta = JSON.stringify({ conversationId: CHILD })
  await mkdir(sysDir, { recursive: true })
  await mkdir(out)
  await writeFile(join(out, `${CHILD}.json`), meta)
  await symlink(out, join(sysDir, 'subagents'))
  await assert.rejects(
    readSubagents(h.brainRoot, NATIVE),
    /Brain artifact escapes its directory/,
  )
  await h.open({ persistence: PERS })
  await h.prompt('m1', { clientMessageId: 'm1' })
  const first = h.tools().at(-1)!
  assert.ok(first.detail.type === 'sub_agent')
  eq(first.detail.childSessionId, undefined)
  eq(eventsOf(h.events, 'session.opened').length, 1)

  await rm(join(sysDir, 'subagents'))
  await mkdir(join(sysDir, 'subagents'))
  await writeFile(join(sysDir, 'subagents', `${CHILD}.json`), meta)
  await h.prompt('m2', { clientMessageId: 'm2' })
  const second = h.tools().at(-1)!
  assert.ok(second.detail.type === 'sub_agent')
  eq(second.detail.childSessionId, `s:child:${CHILD}`)
  eq(h.tools().filter((x) => x.status === 'running').length, 2)
  eq(eventsOf(h.events, 'session.opened', `s:child:${CHILD}`).length, 1)
})

test('history:skip coalesces restored context usage before ready', async (t) => {
  const h = await mk(t, {
    capabilities: [],
    acp: {
      loadSessionHandler: async (_p, rt) => {
        await emit(
          rt,
          { sessionUpdate: 'usage_update', used: 300, size: 256_000 },
          { sessionUpdate: 'usage_update', used: 900, size: 256_000 },
        )
        rt.emitCommands([])
        return { configOptions: structuredClone(rt.configOptions) }
      },
    },
  })
  await h.open({ requestId: 'skip', persistence: PERS })
  eq(eventsOf(h.events, 'timeline.item').length, 0)
  const u = eventsOf(h.events, 'session.usage')
  eq(u.length, 1)
  eq(u[0].usage.contextWindowUsedTokens, 900)
  inOrder(h.events, [
    (e) => e.type === 'session.opened',
    (e) => e.type === 'session.usage',
    (e) => e.type === 'session.ready',
  ])
})

test('runtime crash fails active turn, rejects interrupt/configure without replacement, and relaunch crash surfaces diagnostics', async (t) => {
  const h = await mkP(
    t,
    async (_p, rt) => (
      rt.crash('agy exited (code 3): fatal crash'),
      await new Promise<never>(() => {})
    ),
    { capabilities: ['prompt.message', 'session.configure'] },
  )
  await h.open()
  await wrInbox(h.brainRoot, NATIVE, {
    id: 'm1',
    sender: CHILD,
    content: 'wake',
    read: false,
  })
  await h.prompt('crash')
  const f1 = eventsOf(h.events, 'session.runtime_failed', 's')
  eq(f1.length, 1)
  assert.match(f1[0].error.message, /code 3.*fatal crash/)
  turnStates(h.events, ['failed'], 's')
  await assert.rejects(
    h.interrupt(),
    /ACP runtime has exited; reopen the session/,
  )
  eq(h.acp.runtimes.length, 1)
  eq(eventsOf(h.events, 'session.runtime_failed').length, 1)
  await assert.rejects(
    h.configure({ mode: 'full-access' }),
    /ACP runtime has exited; reopen the session/,
  )
  await h.close()
  eq(h.acp.current.closed, true)

  const onCfg = sequenceDouble<
    [acp.SetSessionConfigOptionRequest, FakeAcpRuntime],
    Promise<{ configOptions: Opt[] }>
  >([
    async (p, rt) => setOpt(rt, p),
    async (_p, rt) => {
      rt.crash('agy exited (code 4): relaunch tail crash')
      throw new Error('ACP connection closed')
    },
  ])
  const h2 = await mk(t, {
    capabilities: ['session.configure'],
    acp: {
      configOptions: () =>
        defaultConfigOptions({
          model: 'fast',
          models: [
            ['fast', 'F'],
            ['pro', 'P'],
          ],
        }),
      setConfigOption: onCfg,
    },
  })
  await h2.open({ config: { model: 'pro' } })
  const before = eventsOf(h2.events, 'session.config').length
  await assert.rejects(h2.configure({ mode: 'full-access' }))
  const f2 = eventsOf(h2.events, 'session.runtime_failed')
  eq(f2.length, 1)
  assert.match(f2[0].error.message, /code 4.*relaunch tail crash/)
  eq(eventsOf(h2.events, 'session.config').length, before)
  await assert.rejects(
    h2.interrupt(),
    /ACP runtime has exited; reopen the session/,
  )
})

test('retry exhaustion with retained background work stops owner, while active foreground RPC ignores retry timeout', async (t) => {
  const old = {
    source: 'SYSTEM',
    status: 'DONE',
    createdAt: '2020-01-01T00:00:00Z',
  }
  const h = await mkP(
    t,
    async () => (
      await wrN(h, [
        usr(0, 'rb'),
        pStep(1, [cmdC('bg work')]),
        bgS(2, 'task-1'),
        pln(3, 'WAITING'),
        errS(
          4,
          'API error (attempt 8): request failed: synthetic timeout',
          old,
        ),
      ]),
      END
    ),
    {
      capabilities: ['prompt.message'],
      managerOptions: { stallTimeoutMs: 30, retryTimeoutMs: 50 },
    },
  )
  await h.open()
  await h.prompt('rb')
  assert.match(
    lastFail(h.events)?.error?.message ?? '',
    /attempt 8.*synthetic timeout/,
  )
  await h.configure({})
  eq(h.acp.runtimes.length, 2)
  eq(h.acp.runtimes[0].closed, true)
  eq(hasC(h.acp, 'cancel'), true)

  const polled = deferred<void>()
  const rel = deferred<void>()
  t.after(() => rel.resolve())
  const readers = sequenceDouble<[], TranscriptReader>([
    () => new GateOnRead(1, polled.resolve, Promise.resolve(), true),
    () => new TranscriptReader(),
    () => new TranscriptReader(),
    () => new TranscriptReader(),
  ])
  const h2 = await mkP(
    t,
    seqP([
      async () => {
        await wrN(h2, [
          usr(0, 'fg'),
          errS(
            1,
            'API error (attempt 1): request failed: synthetic timeout',
            old,
          ),
        ])
        await polled.promise
        await rel.promise
        await appN(h2, [pln(2, { thinking: 'Recovered' })])
        return END
      },
      async () => (await appN(h2, [usr(4, 'next'), pln(5, 'NEW')]), END),
    ]),
    {
      capabilities: ['prompt.message'],
      managerOptions: {
        stallTimeoutMs: 10,
        retryTimeoutMs: 20,
        observationPollIntervalMs: 1,
        createTranscriptReader: readers,
      },
    },
  )
  await h2.open()
  const first = h2.prompt('fg')
  await polled.promise
  rel.resolve()
  await first
  await h2.prompt('next')
  turnStates(h2.events, ['completed', 'completed'])
  eq(hasC(h2.acp, 'cancel'), false)
  eq(h2.acp.runtimes.length, 1)
})

test('zero-token turns preserve billing, stalled wakeup relaunch retains usage, and settlement failure publishes prompt usage', async (t) => {
  const h = await mkP(
    t,
    seqP([
      async () => uRes(200, 20, 500),
      async () => uRes(0, 0, 0),
      async () => uRes(0, 0, 0, 'cancelled'),
      async () => uRes(120, 15, 650),
    ]),
    { capabilities: ['prompt.message', 'prompt.command', 'session.configure'] },
  )
  await h.open()
  await h.prompt('seed')
  await h.prompt({ type: 'command', name: 'status', arguments: '' })
  eq(h.latestUsage().inputTokens, 200)
  eq(h.latestUsage().cachedInputTokens, 500)
  await h.prompt('cz')
  eq(h.latestUsage().inputTokens, 200)
  await h.prompt('bn')
  const u1 = h.latestUsage()
  deq([u1.inputTokens, u1.outputTokens, u1.cachedInputTokens], [120, 15, 650])

  const sender = 'cccccccc-cccc-4ccc-8ccc-cccccccccccc'
  const errOpt = {
    status: 'DONE',
    createdAt: '2020-01-01T00:00:00Z',
    field: 'content' as const,
  }
  const h2 = await mkP(
    t,
    async () => (
      await wrN(h2, [
        usr(1, 'r'),
        pStep(2, [cmdC('sleep 30', 'bg')], {
          inputTokens: 100,
          outputTokens: 10,
          cacheReadTokens: 20,
        }),
        bgS(3, 'bg-1'),
        pln(4, {
          content: 'W',
          inputTokens: 100,
          outputTokens: 10,
          cacheReadTokens: 20,
        }),
        sys(5, sender, 'ping'),
        pln(6, {
          content: 'Woken',
          inputTokens: 40,
          outputTokens: 4,
          cacheReadTokens: 5,
        }),
        errS(
          7,
          'Error: The stream was interrupted. Please continue the task you were working on.',
          errOpt,
        ),
      ]),
      uRes(180, 18, 30)
    ),
    { capabilities: ['prompt.message', 'session.configure'] },
  )
  await h2.open()
  await h2.prompt('woken-stall')
  await h2.configure({})
  const u2 = h2.latestUsage()
  eq(h2.acp.runtimes.length, 2)
  deq([u2.inputTokens, u2.outputTokens, u2.cachedInputTokens], [220, 22, 35])

  const h3 = await mkP(
    t,
    seqP([
      async () => (await wrN(h3, [], { partial: '{corrupt\n' }), uRes(120, 12)),
      async () => (
        await wrN(h3, [
          usr(10, 'c'),
          pln(11, { content: 'Ok', inputTokens: 50, outputTokens: 5 }),
        ]),
        uRes(50, 5)
      ),
    ]),
    { capabilities: ['prompt.message'] },
  )
  await h3.open()
  await h3.prompt('corrupt')
  turnStates(h3.events, ['failed'])
  deq([h3.latestUsage().inputTokens, h3.latestUsage().outputTokens], [120, 12])
  await h3.prompt('clean')
  turnStates(h3.events, ['failed', 'completed'])
  deq([h3.latestUsage().inputTokens, h3.latestUsage().outputTokens], [50, 5])
})

test('native compaction has stable live/history identity, command-only visibility and no invented canceled completion or usage', async (t) => {
  const cp = JSON.parse(
    await readFile(
      new URL('./fixtures/checkpoint.sanitized.jsonl', import.meta.url),
      'utf8',
    ),
  ) as Step
  const h = await mkP(
    t,
    seqP([
      async () => (
        await appN(h, [
          usr(10, 'cp-t'),
          { ...cp, step_index: 11 },
          pln(12, { content: 'After', inputTokens: 10, outputTokens: 2 }),
        ]),
        uRes(500, 50)
      ),
      async () => (await appN(h, [{ ...cp, step_index: 21 }]), uRes(500, 50)),
      async () => (
        await appN(h, [
          usr(30, 'cp-c'),
          { ...cp, step_index: 31, status: 'RUNNING' },
        ]),
        uRes(500, 50, undefined, 'cancelled')
      ),
    ]),
    {
      capabilities: ['prompt.message', 'prompt.command'],
      acp: {
        loadSessionHandler: async ({ sessionId }, rt) => {
          await replayText(h.brainRoot, sessionId, rt)
          rt.emitCommands([])
          return { configOptions: structuredClone(rt.configOptions) }
        },
      },
    },
  )
  const { opened } = await h.open()
  const persistence = opened!.persistence!
  await h.prompt('cp-t')
  eq(compactionEvents(h.events).length, 1)
  eq(h.latestUsage().contextWindowUsedTokens, 12)
  eq(h.latestUsage().inputTokens, 500)
  await h.prompt({ type: 'command', name: 'compact', arguments: '' })
  eq(compactionEvents(h.events).length, 2)
  eq(h.latestUsage().contextWindowUsedTokens, 12)
  await h.prompt('cp-c')
  const liveIds = compactionEvents(h.events).map((e) => e.item.id)
  eq(liveIds.length, 2)
  assert.ok(h.turns().includes('canceled'))
  await h.closeSession('s')

  const chkReopen = async (
    history: 'replay' | 'skip',
    exp: readonly string[],
  ) => {
    h.events.length = 0
    await h.open({ requestId: `o:${history}`, history, persistence })
    const got = compactionEvents(h.events).map((e) => ({
      sessionId: e.sessionId,
      timestamp: e.timestamp,
      item: e.item,
    }))
    const want = exp.map((id) => ({
      sessionId: 's',
      timestamp: '2026-01-01T00:00:00Z',
      item: { type: 'compaction', id, status: 'completed', preTokens: 268_740 },
    }))
    deq(got, want)
    eq(h.latestUsage().contextWindowUsedTokens, 12)
    await h.closeSession('s')
  }
  await chkReopen('replay', liveIds)
  await chkReopen('skip', [])
  await chkReopen('replay', liveIds)
})

test('Orchestrator catalog probe, session.open, bidirectional configure, relaunch models preservation and standalone thinking validation', async (t) => {
  const acp = buildOrchAcp()
  const h = await createProviderHarness(t, { acp })

  await h.catalog({ requestId: 'cat-1' })
  const cat = await h.waitForEvent(
    (e) => e.type === 'catalog' && e.requestId === 'cat-1',
  )
  assert.ok(cat.type === 'catalog')
  eq(cat.catalog.defaultModel, ORCH)
  deq(cat.catalog.thinkingOptions, [])
  eq(cat.catalog.defaultThinkingOption, undefined)
  const h2 = cat.catalog.models.find((m) => m.id === H2)
  deq(
    h2?.thinkingOptions?.map((o) => o.id),
    ['low', 'medium', 'high', 'xhigh'],
  )
  eq(h2?.defaultThinkingOptionId, 'medium')
  deq(cat.catalog.models.find((m) => m.id === ORCH)?.thinkingOptions, [])

  h.events.length = 0
  await h.openReady({
    sessionId: 's1',
    config: { model: ORCH, thinkingOption: 'medium' },
  })
  eq(lastCfg(h, 's1')?.thinkingOption, undefined)
  await cfgOk(
    h,
    { model: ORCH, mode: 'plan', thinkingOption: 'medium' },
    'c1',
    [ORCH, 'plan', undefined],
  )
  await cfgOk(
    h,
    { model: H2, thinkingOption: 'xhigh', mode: 'full-access' },
    'c2',
    [H2, 'full-access', 'xhigh'],
    (e) => e.config.mode === 'full-access',
  )
  await cfgOk(
    h,
    { model: ORCH, thinkingOption: 'medium', mode: 'default' },
    'c3',
    [ORCH, 'default', undefined],
    (e) => e.config.mode === 'default',
  )

  await h.openReady({
    sessionId: 's-c',
    config: { model: CARB, thinkingOption: 'xhigh' },
  })
  eq(lastCfg(h, 's-c')?.model, CARB)
  eq(lastCfg(h, 's-c')?.thinkingOption, 'medium')
  await h.closeSession('s-c')
  await h.waitForEvent(
    (e) => e.type === 'session.closed' && e.sessionId === 's-c',
  )

  const spawns = acp.runtimes.length
  assert.match(
    await cfgErr(h, { mode: 'full-access', thinkingOption: 'high' }, 'r1'),
    /does not advertise thought_level/,
  )
  eq(acp.runtimes.length, spawns)
  await cfgErr(
    h,
    { model: H2, thinkingOption: 'invalid', mode: 'full-access' },
    'r2',
  )
  eq(lastCfg(h, 's1')?.model, H2)
  eq(lastCfg(h, 's1')?.mode, 'default')
  eq(acp.runtimes.length, spawns)
})

test('child crash, re-woken child failure, child retry-timeout stall, and post-child parent failure', async (t) => {
  let doCrash = () => {}
  let crashW: Promise<unknown> | undefined
  t.after(() => crashW?.catch(() => undefined))
  const caps = ['prompt.message', 'session.subsession']
  const aSid = `s:child:${CHILD_A}`
  const bSid = `s:child:${CHILD_B}`
  const h = await mkP(
    t,
    async () => {
      await seedKid(h, CHILD_A, 2, 'sa', [
        sys(0, NATIVE, 'A'),
        pln(1, { status: 'RUNNING', thinking: 'w' }),
      ])
      await seedKid(h, CHILD_B, 3, 'sb', [
        sys(0, NATIVE, 'B'),
        pStep(1, [cmdC('sleep 60', 'lc')]),
      ])
      await wrN(h, [
        usr(0, 'par'),
        pStep(1, [subC('sa', 'A'), subC('sb', 'B')]),
        subG(2, CHILD_A),
        subG(3, CHILD_B),
        pln(4, 'W'),
      ])
      doCrash = () =>
        (crashW = wr(h.brainRoot, CHILD_A, [
          sys(0, NATIVE, 'A'),
          errS(1, 'Child A crashed fatally'),
        ]))
      return uRes(120, 12)
    },
    {
      capabilities: caps,
      managerOptions: { retryTimeoutMs: 40 },
      onEvent: onceEv(
        (e) =>
          e.type === 'session.turn' &&
          e.sessionId === aSid &&
          e.state === 'started',
        () => doCrash(),
      ),
    },
  )
  await h.open()
  await h.prompt('par')
  assert.match(
    lastFail(h.events, 's')?.error?.message ?? '',
    /Child A crashed fatally/,
  )
  turnStates(h.events, ['failed'], aSid)
  turnStates(h.events, ['canceled'], bSid)
  await h.configure({})
  eq(hasC(h.acp, 'cancel'), true)
  eq(hasC(h.acp, 'loadSession'), true)

  const opts = { capabilities: caps, managerOptions: { retryTimeoutMs: 40 } }
  const h2 = await mkP(
    t,
    seqP([
      async () => {
        await seedKid(h2, CHILD_A, 2, 'sa', [
          sys(0, NATIVE, 'A'),
          pln(1, 'Done'),
        ])
        await wrN(h2, [
          usr(0, 't1'),
          pStep(1, [subC('sa', 'A')]),
          subG(2, CHILD_A),
          pln(3, 'Done.'),
        ])
        return uRes(50, 5)
      },
      async () => {
        const tool = { stepIndex: 6, callId: 'wa', name: 'send_message' }
        await wrInbox(h2.brainRoot, CHILD_A, {
          id: 'w2',
          sender: NATIVE,
          content: 'wake',
          tool,
        })
        await app(h2.brainRoot, CHILD_A, [
          sys(2, NATIVE, 'wake'),
          errS(3, 'Re-woken childA crashed'),
        ])
        await appN(h2, [
          usr(4, 't2'),
          pStep(5, [msgC('wa', CHILD_A, 'wake')]),
          gen(6, 'Sent'),
          pln(7, 'Wait'),
        ])
        return uRes(100, 10)
      },
      async () => {
        const m =
          'Error: The stream was interrupted. Please continue the task you were working on.'
        await seedKid(h2, CHILD_B, 10, 'sb', [
          sys(0, NATIVE, 'B'),
          errS(1, m, { status: 'DONE', field: 'content' }),
        ])
        await wrN(h2, [
          usr(8, 't3'),
          pStep(9, [subC('sb', 'B')]),
          subG(10, CHILD_B),
          pln(11, 'Wait'),
        ])
        return uRes(150, 15)
      },
    ]),
    opts,
  )
  await h2.open()
  await h2.prompt('t1')
  await h2.prompt('t2')
  kidTurnKeys(h2.events, CHILD_A, [
    [1, 'started'],
    [1, 'completed'],
    [2, 'started'],
    [2, 'failed'],
  ])
  await h2.prompt('t3')
  kidTurnKeys(h2.events, CHILD_B, [
    [1, 'started'],
    [1, 'failed'],
  ])

  const doneId = 'eeeeeeee-1111-4111-8111-111111111111'
  const h3 = await mkP(
    t,
    async () => {
      await seedKid(
        h3,
        doneId,
        2,
        'cd',
        [sys(0, NATIVE, 'f'), pln(1, 'Done.')],
        'f',
      )
      await wrN(h3, [
        usr(0, 'go'),
        pStep(1, [subC('cd', 'Done')]),
        subG(2, doneId),
        errS(3, 'Parent fatal', {
          status: 'ERROR',
          source: 'MODEL',
          field: 'error',
        }),
      ])
      return uRes(80, 10)
    },
    opts,
  )
  await h3.open()
  await h3.prompt('go')
  kidTurnKeys(h3.events, doneId, [
    [1, 'started'],
    [1, 'completed'],
  ])
  eq(h3.acp.runtimes.length, 1)
  eq(hasC(h3.acp, 'cancel') || hasC(h3.acp, 'loadSession'), false)
})

test('session/load, session/resume, and session/new wait for available_commands_update before readiness and forward later updates', async (t) => {
  const loaded = await waitCmds(t, {
    persisted: true,
    history: 'replay',
    init: [{ name: 'plan', description: 'Plan' }],
  })
  await emit(loaded.acp.current, {
    sessionUpdate: 'available_commands_update',
    availableCommands: [
      { name: 'compact', description: 'Compact' },
      { name: 'my-skill', description: 'Run skill' },
    ],
  })
  deq(eventsOf(loaded.events, 'session.commands').at(-1), {
    type: 'session.commands',
    sessionId: 's',
    commands: [
      {
        name: 'compact',
        description: 'Compact',
        argumentHint: undefined,
        kind: 'command',
      },
      {
        name: 'my-skill',
        description: 'Run skill',
        argumentHint: undefined,
        kind: 'skill',
      },
    ],
  })
  await waitCmds(t, { persisted: true, resume: true, init: [] })
  await waitCmds(t, { init: [] })
})

test('promptSession failure cleanup forwards runtimeEpoch and options.hasActiveBackgroundWork without spurious interrupt', async (t) => {
  const probes: Array<{
    nativeId: string
    afterStepIndex: number | undefined
  }> = []
  const h = await mkP(
    t,
    async () => (
      await appN(h, [
        usr(3, 'fail'),
        errS(4, 'upstream terminal failure', { status: 'DONE' }),
      ]),
      END
    ),
    {
      managerOptions: {
        hasActiveBackgroundWork: async (_r, id, opts) => (
          probes.push({
            nativeId: id,
            afterStepIndex: opts?.runtimeEpoch?.afterStepIndex,
          }),
          false
        ),
      },
      acp: { resume: true },
    },
  )
  await wrN(h, [usr(1, 'old'), pln(2, 'done')])
  await h.open({ persistence: PERS })
  await h.prompt('fail')
  deq(probes, [{ nativeId: NATIVE, afterStepIndex: 2 }])
  eq(hasC(h.acp, 'cancel'), false)
  eq(lastFail(h.events)?.error?.message, 'upstream terminal failure')
})

test('notificationLane isolates single-notification failures and requestPermission formats MCP and interaction_* warnings', async (t) => {
  const boom = throwOnce('transient listener boom')
  const h = await mkP(
    t,
    async (_p, rt) => {
      boom.arm()
      await emit(rt, msg('poison'), msg(' recovered'))
      const p = permReq(rt, 'cm', 'Run default_api:mcp_docs_search', {
        q: 'paseo',
      })
      const ev = await answerP(h, () => true, {
        behavior: 'allow',
        selectedActionId: 'allow_once',
      })
      eq(ev.request.name, 'docs.search')
      deq(await p, { outcome: { outcome: 'selected', optionId: 'allow_once' } })
      return END
    },
    { onEvent: boom.onEvent },
  )
  await h.open({
    config: { mcpServers: { docs: { type: 'stdio', command: 'docs-mcp' } } },
  })
  await h.prompt('hi')
  eq(h.assistantTexts().at(-1), 'poison recovered')

  const full = await mkP(t, async (_p, rt) => {
    const warn = {
      title: 'Destructive action',
      message: 'Permanently deletes data.',
    }
    const opts: acp.PermissionOption[] = [
      {
        optionId: 'allow_once',
        name: 'Proceed',
        kind: 'allow_once',
        _meta: { 'agy.security.warning': warn },
      },
      { optionId: 'reject_once', name: 'Cancel', kind: 'reject_once' },
    ]
    const p = permReq(
      rt,
      'interaction_confirm_delete',
      'Delete prod?',
      { target: 'prod', toolSummary: 'Del' },
      opts,
    )
    const ev = await answerP(full, () => true, {
      behavior: 'deny',
      selectedActionId: 'reject_once',
    })
    eq(ev.request.kind, 'question')
    eq(ev.request.description, 'Destructive action: Permanently deletes data.')
    deq(ev.request.input, { target: 'prod' })
    deq(ev.request.actions, [
      {
        id: 'allow_once',
        label: 'Proceed',
        behavior: 'allow',
        variant: 'danger',
      },
      { id: 'reject_once', label: 'Cancel', behavior: 'deny' },
    ])
    deq(await p, { outcome: { outcome: 'selected', optionId: 'reject_once' } })
    return END
  })
  await full.open({ config: { mode: 'full-access' } })
  await full.prompt('delete')
})

test('fast-path interrupt maps SweepPendingToolCalls failed update to canceled, while activeTurn clears deniedToolCallIds between turns', async (t) => {
  const gate = deferred()
  const h = await mkP(
    t,
    seqP([
      async (_p, rt) => (
        await emit(rt, cmdTc('cs', 'long')),
        await gate.promise,
        CAN
      ),
      async (_p, rt) => (
        await emit(
          rt,
          cmdTc('cf', 'exit 1'),
          tcu('cf', 'failed', 'command failed'),
        ),
        END
      ),
    ]),
    {
      managerOptions: { hasActiveBackgroundWork: async () => false },
      acp: {
        resume: true,
        cancel: async (_p, rt) => (
          await emit(rt, tcu('cs', 'failed')),
          gate.resolve()
        ),
      },
    },
  )
  await h.open()
  const cp = h.prompt('cancel')
  await waitT(h, 'cs', 'running')
  await h.interrupt()
  await cp
  deq([lastT(h, 'cs').status, lastT(h, 'cs').error], ['canceled', null])
  await h.prompt('fail')
  deq(
    [lastT(h, 'cf').status, lastT(h, 'cf').error],
    ['failed', 'command failed'],
  )

  const h2 = await mkP(
    t,
    seqP([
      async (_p, rt) => (
        await emit(rt, msg('Working'), cmdTc('sc', 'echo 1')),
        await permReq(rt, 'sc', 'Run run_command', { CommandLine: 'echo 1' }),
        END
      ),
      async (_p, rt) => (
        await emit(rt, cmdTc('sc', 'echo 2'), tcu('sc', 'failed', 'failed')),
        END
      ),
    ]),
  )
  await h2.open()
  const t1 = h2.prompt('first')
  await answerP(h2, () => true, { behavior: 'deny' })
  await t1
  eq(lastT(h2, 'sc').status, 'canceled')
  await h2.manager.handle({
    type: 'session.can_stop_runtime',
    requestId: 'cs-idle',
    sessionId: 's',
  })
  eq(eventsOf(h2.events, 'session.can_stop_runtime').at(-1)?.canStop, true)
  await h2.prompt('second')
  eq(lastT(h2, 'sc').status, 'failed')
})

test('1.5.16+ intra-RPC wakeup with silent trailing PLANNER_RESPONSE preserves PromptResponse.usage without double-counting', async (t) => {
  const tid = `${NATIVE}/task-1`
  const h = await mkP(t, async (_p, rt) => {
    await emit(
      rt,
      tc(
        'c1',
        'run_command',
        { CommandLine: 'build', NotificationTimeoutSeconds: 30 },
        'execute',
      ),
      msg('Started.'),
      msg('Still running.'),
      tc('r1', 'read_file', { Path: '/tmp/r.txt' }, 'read', {
        status: 'completed',
      }),
      { sessionUpdate: 'usage_update', used: 450, size: 1_000_000 },
    )
    await wrN(h, [
      usr(1, 'run'),
      pStep(2, [cmdC('build', 'c1', { NotificationTimeoutSeconds: 30 })], {
        inputTokens: 100,
        outputTokens: 10,
      }),
      bgS(3, tid),
      pln(4, { content: 'Started.', inputTokens: 120, outputTokens: 5 }),
      sys(5, tid, 'Background command is still running after 30s: build'),
      pln(6, { content: 'Still running.', inputTokens: 140, outputTokens: 5 }),
      sys(7, tid, `Task id "${tid}" finished with result:\nok`),
      pStep(
        8,
        [{ id: 'r1', name: 'read_file', args: { Path: '/tmp/r.txt' } }],
        { inputTokens: 160, outputTokens: 8 },
      ),
      gen(9, 'report body'),
      pln(10, { inputTokens: 180, outputTokens: 2 }),
    ])
    return uRes(700, 30)
  })
  await h.open()
  await h.prompt('run')
  const u = h.latestUsage()
  deq(
    [u.inputTokens, u.outputTokens, u.contextWindowUsedTokens],
    [700, 30, 450],
  )
  const rec = lastT(h, 'r1')
  assert.ok(rec.detail.type === 'read')
  eq(rec.detail.content, 'report body')
})

test('child-prefixed tool_call updates are isolated on root across live turns and session/load attach without breaking Brain recovery or root-UUID calls', async (t) => {
  const rootSelf = `${NATIVE.toUpperCase()}:root-self`
  const live = await mkP(t, async (_p, rt) => {
    await emit(
      rt,
      cmdTc(`${CHILD}:c1`, 'echo c'),
      tcu(`${CHILD}:c1`, 'completed', 'child-out'),
      readTc('rr', '/repo/a.ts'),
      tcu('rr', 'completed'),
      cmdTc(rootSelf, 'pwd', { status: 'completed', rawOutput: '/repo' }),
      msg('All done'),
    )
    await wrN(live, [
      usr(1, 'go'),
      pStep(2, [
        { name: 'read_file', args: { Path: '/repo/a.ts' } },
        cmdC('pwd'),
      ]),
      gen(3, 'recovered'),
      gen(4, '/repo'),
      pln(5, 'All done'),
    ])
    return END
  })
  await live.open({ sessionId: 's-live' })
  await live.prompt('go', { sessionId: 's-live' })
  deq(
    live.tools().filter((x) => x.callId.startsWith(`${CHILD}:`)),
    [],
  )
  deq(lastT(live, 'rr').detail, {
    type: 'read',
    filePath: '/repo/a.ts',
    content: 'recovered',
    offset: undefined,
    limit: undefined,
  })
  eq(lastT(live, rootSelf).detail.type, 'shell')
  const msgIds = eventsOf(live.events, 'timeline.item')
    .filter((e) => e.item.type === 'assistant_message')
    .map((e) => e.item.id)
  eq(new Set(msgIds).size, 1)
  turnStates(live.events, ['completed'], 's-live')

  let aPerm: unknown
  let aElicit: unknown
  const attach = await mk(t, {
    acp: {
      loadSessionHandler: async (_p, rt) => {
        rt.emitCommands([])
        await emit(
          rt,
          cmdTc(`${CHILD}:ac1`, 'c'),
          tcu(`${CHILD}:ac1`, 'completed', 'done'),
          readTc('ar1', '/repo/a.ts', { status: 'completed', rawOutput: 'ok' }),
          msg('Attached'),
        )
        aPerm = await permReq(rt, `${CHILD}:ap1`, 'Run run_command', {
          CommandLine: 'b',
        })
        aElicit = await askEl(rt, `${CHILD}:aa1`, 'Attach question?', [
          'Yes',
          'No',
        ])
        return { configOptions: [] }
      },
    },
  })
  await attach.open({ sessionId: 's-a', history: 'replay', persistence: PERS })
  deq(
    attach.tools().filter((x) => x.callId.startsWith(`${CHILD}:`)),
    [],
  )
  assert.ok(attach.tools().some((x) => x.callId === 'ar1'))
  deq(
    [eventsOf(attach.events, 'session.permission'), aPerm, aElicit],
    [[], { outcome: { outcome: 'cancelled' } }, { action: 'cancel' }],
  )
})

test('child-prefixed permissions and elicitations forward cleanly without canceling parent wakeup or hijacking root handledElicitations', async (t) => {
  const askCall = {
    name: 'ask_question',
    args: {
      questions: [{ question: 'Proceed with deploy?', options: ['Yes', 'No'] }],
    },
  }
  const t1Init = [
    usr(1, 't1'),
    pStep(2, [cmdC('echo ready', 't1-ready'), askCall]),
    gen(3, 'ready'),
  ]
  const t1Final = [
    ...t1Init,
    gen(4, 'No, wait'),
    pStep(5, [cmdC('echo after', 't1-post')]),
    gen(6, 'after'),
    pln(7, 'Done'),
  ]
  const h = await mkP(
    t,
    seqP([
      async (_p, rt) => {
        const pP = permReq(rt, `${CHILD}:p1`, 'Run run_command', {
          CommandLine: 'rm -rf tmp',
        })
        await answerP(h, (e) => e.request.kind === 'tool', {
          behavior: 'deny',
          selectedActionId: 'reject_once',
        })
        deq(await pP, {
          outcome: { outcome: 'selected', optionId: 'reject_once' },
        })
        const aP = askEl(rt, `${CHILD}:a1`, 'Proceed with deploy?', [
          'Yes',
          'No',
        ])
        await answerP(h, (e) => e.request.kind === 'question', {
          behavior: 'allow',
          updatedInput: { answers: { 'Question 1': 'Yes' } },
        })
        deq(await aP, { action: 'accept', content: { q1: 'Yes' } })
        await wrN(h, t1Init)
        return END
      },
      async () => (
        await wrN(h, [
          ...t1Final,
          usr(8, 't2'),
          pStep(9, [cmdC('echo settle', 't2-s'), cmdC('echo wait', 'rw1')]),
          gen(10, 'settle'),
        ]),
        END
      ),
    ]),
  )
  await h.open()
  const turn1 = h.prompt('t1')
  await waitT(h, 't1-ready')
  await wrN(h, t1Final)
  await turn1
  eq(lastT(h, 't1-post').status, 'completed')

  const turn2 = h.prompt('t2')
  await waitT(h, 't2-s')
  const dP = askEl(
    h.acp.current,
    `${CHILD}:wa1`,
    'Child question during settle?',
    ['A', 'B'],
  )
  await answerP(h, (e) => e.request.title === 'Child question during settle?', {
    behavior: 'deny',
  })
  deq(await dP, { action: 'decline' })
  await appN(h, [gen(11, 'wait done'), pln(12, 'Turn 2 done')])
  await turn2
  eq(hasC(h.acp, 'cancel'), false)
  turnStates(h.events, ['completed', 'completed'])
})

test('configureSession enables full-access when mode is unadvertised, and concurrent close during open skips newSession', async (t) => {
  const mOpt = () => [
    selOpt(
      'model',
      'Model',
      'small',
      [
        ['small', 'S'],
        ['large', 'L'],
      ],
      'model',
    ),
  ]
  const h = await mk(t, { acp: { resume: true, configOptions: mOpt } })
  await h.open({ sessionId: 's1' })
  await h.configure(
    { model: 'large', mode: 'full-access' },
    { sessionId: 's1' },
  )
  deq([h.acp.runtimes.length, h.acp.runtimes[1].fullAccess], [2, true])
  const setCalls = h.acp.calls
    .filter((c) => c.method === 'setSessionConfigOption')
    .map((c) => c.params)
  const expSet = { sessionId: NATIVE, configId: 'model', value: 'large' }
  deq(setCalls, [expSet, expSet])
  deq(
    [lastCfg(h, 's1')?.model, lastCfg(h, 's1')?.mode],
    ['large', 'full-access'],
  )
  await h.open({
    sessionId: 's2',
    persistence: PERS,
    config: { mode: 'full-access' },
  })
  eq(lastCfg(h, 's2')?.mode, 'full-access')

  const [ent, rel] = [deferred(), deferred()]
  t.after(() => rel.resolve())
  const h2 = await mk(t, {
    acp: {
      initialize: async () => (
        ent.resolve(),
        await rel.promise,
        {
          protocolVersion: 1,
          agentInfo: { name: 'AGY', version: '1.5.16' },
          agentCapabilities: { loadSession: true },
        }
      ),
    },
  })
  const openP = h2.open({ requestId: 'open-race' })
  await ent.promise
  const closeP = h2.closeSession('s', 'close-early')
  rel.resolve()
  await closeP
  await assert.rejects(openP, /Session closed before open/)
  deq(
    [hasC(h2.acp, 'newSession'), h2.acp.runtimes[0].closeCount >= 1],
    [false, true],
  )
  assert.ok(
    h2.events.some(
      (e) => e.type === 'request.completed' && e.requestId === 'close-early',
    ),
  )
  await assert.rejects(h2.prompt('hi'), /Session is not open/)
})

test('SQLite step_type 17 errors classify refusal/API/protobuf failures without stalling or false-failing retries', async (t) => {
  let ins!: ReturnType<DatabaseSync['prepare']>
  const quota =
    'reason:QUOTA_EXHAUSTED quotaResetDelay=2m30s quotaResetTimeStamp=2026-11-23T05:00:00Z'
  const sig = 'messages.4.content.0.thinking.signature: Field required'
  const h = await mkP(
    t,
    seqP([
      async () => (
        ins.run(1, 17, Buffer.from(quota)),
        { stopReason: 'refusal' }
      ),
      async () => (ins.run(2, 17, Buffer.from(sig)), END),
    ]),
  )
  await mkdir(h.conversationsDir, { recursive: true })
  const db = new DatabaseSync(join(h.conversationsDir, `${NATIVE}.db`))
  t.after(() => db.close())
  db.exec(
    'CREATE TABLE steps (idx INTEGER PRIMARY KEY, step_type INTEGER NOT NULL, step_payload BLOB)',
  )
  ins = db.prepare(
    'INSERT INTO steps (idx, step_type, step_payload) VALUES (?, ?, ?)',
  )
  await h.open()
  await h.prompt('one')
  const f1 = lastFail(h.events)!
  assert.match(f1.error?.message ?? '', /quota|rate/i)
  assert.match(f1.error?.message ?? '', /2026-11-23T05:00:00Z/)
  await h.prompt('two')
  const f2 = lastFail(h.events)!
  assert.notEqual(f2.turnId, f1.turnId)
  assert.match(f2.error?.message ?? '', /new session/i)

  const [read2, rel] = [deferred(), deferred()]
  t.after(() => rel.resolve())
  const readers = sequenceDouble<[], TranscriptReader>([
    () => new TranscriptReader(),
    () => new GateOnRead(2, read2.resolve, rel.promise),
  ])
  const h2 = await mkP(
    t,
    seqP([
      async () => {
        await wrN(h2, [usr(1, 'one', { status: 'DONE' })])
        const errorFields = {
          userError: 'Agent execution terminated due to error.',
          shortError: 'NOT_FOUND (code 404): Requested entity was not found.',
          terminalFlag: true,
        }
        wrDb(h2.conversationsDir, NATIVE, {
          steps: [
            { idx: 1, stepType: 14, payload: Buffer.from('one') },
            { idx: 2, stepType: 17, errorFields },
          ],
        })
        return END
      },
      async () => {
        await appN(h2, [usr(3, 'two', { status: 'DONE' })])
        const errorFields = {
          userError: 'Model produced invalid output.',
          shortError:
            'model output error: model output must contain either output text or tool calls, these cannot both be empty, please try again',
          fullError: `stack\n${'z'.repeat(20_000)}`,
        }
        wrDb(h2.conversationsDir, NATIVE, {
          steps: [
            { idx: 3, stepType: 14, payload: Buffer.from('two') },
            { idx: 4, stepType: 17, errorFields },
          ],
        })
        return END
      },
    ]),
    {
      managerOptions: {
        stallTimeoutMs: 120_000,
        observationPollIntervalMs: 5,
        createTranscriptReader: readers,
      },
      acp: { version: '1.5.18' },
    },
  )
  await h2.open()
  await h2.prompt('one')
  const t1 = eventsOf(h2.events, 'session.turn').findLast(
    (e) => e.state !== 'started',
  )!
  deq(
    [t1.state, t1.error?.message, hasC(h2.acp, 'cancel')],
    ['failed', 'NOT_FOUND (404): Requested entity was not found.', false],
  )

  const turn2 = h2.prompt('two')
  await read2.promise
  turnStates(h2.events, ['failed'])
  wrDb(h2.conversationsDir, NATIVE, {
    steps: [{ idx: 5, stepType: 15, payload: Buffer.from('recovered') }],
  })
  await appN(h2, [pln(5, 'recovered')])
  rel.resolve()
  await turn2
  turnStates(h2.events, ['failed', 'completed'])
  eq(hasC(h2.acp, 'cancel'), false)
})

test('extractSilentExecutorError detects framed and standalone executor failures without misclassifying quotes', () => {
  eq(
    extractSilentExecutorError(
      'Working...\n⚠ agent executor error: model failed\n',
    ),
    'agent executor error: model failed',
  )
  eq(
    extractSilentExecutorError(
      '⚠ failed to construct executor: missing credentials',
    ),
    'failed to construct executor: missing credentials',
  )
  eq(
    extractSilentExecutorError(
      'The log said "⚠ agent executor error: boom" earlier.',
    ),
    undefined,
  )
})
