import { test, type TestContext } from 'node:test'
import assert from 'node:assert/strict'
import { mkdir, readFile, stat, writeFile } from 'node:fs/promises'
import { join } from 'node:path'
import { fileURLToPath } from 'node:url'
import type * as acp from '@agentclientprotocol/sdk/unstable'
import {
  PROVIDER_CAPABILITIES,
  type ProviderEvent,
  type ProviderLaunch,
} from '@getpaseo/plugin/server/provider'
import { mergeEnv, record } from '../server/common.ts'
import { SessionManager } from '../server/session.ts'
import { AgyUsageSource } from '../server/usage.ts'
import {
  genericStep as gen,
  plannerStep as pln,
  systemStep as sys,
  writeTranscript,
} from './brain-fixtures.ts'
import {
  acpMsg as msg,
  acpUser as uMsg,
  allEq,
  CAN,
  createEventCollector,
  createFakeAcp,
  createProviderHarness as mkH,
  defaultConfigOptions as defCfg,
  deferred,
  deq,
  END,
  eq,
  isolatedEnv,
  promptText,
  sequenceDouble as seqD,
  tmpDir,
  type FakeAcpRuntime as Rt,
} from './helpers.ts'

type PH = Awaited<ReturnType<typeof mkH>>
type Upd = acp.SessionUpdate
type PFn = (p: acp.PromptRequest, rt: Rt) => Promise<acp.PromptResponse>

const transportAcp = fileURLToPath(
  new URL('./transport-acp.ts', import.meta.url),
)
const [U1, U2, U3, U4] = [1, 2, 3, 4].map((n) => {
  const s = String(n)
  return `${s.repeat(8)}-${s.repeat(4)}-4${s.repeat(3)}-8${s.repeat(3)}-${s.repeat(12)}`
})
const YES_NO: acp.PermissionOption[] = [
  { optionId: 'yes', name: 'Allow', kind: 'allow_once' },
  { optionId: 'no', name: 'Deny', kind: 'reject_once' },
]
const P1 = { version: 1 as const, data: { sessionId: U1 } }
const YN = {
  type: 'object',
  properties: {
    q1: { type: 'string', title: 'Question 1', enum: ['Yes', 'No'] },
  },
}
const FORM = {
  type: 'object',
  properties: {
    q1: {
      type: 'string',
      title: 'Question 1',
      oneOf: [{ const: '1', title: '(Recommended) Option 1' }],
    },
    q2: {
      type: 'array',
      title: 'Question 2',
      items: { oneOf: [{ const: '1', title: 'Linux, x86_64' }] },
    },
    q2_other: { type: 'string' },
  },
  required: ['q1'],
}
const tc = (
  id: string,
  title: string,
  rawInput?: unknown,
  ex?: Partial<Extract<Upd, { sessionUpdate: 'tool_call' }>>,
): Upd => ({
  sessionUpdate: 'tool_call',
  toolCallId: id,
  title,
  kind: 'execute',
  status: 'in_progress',
  ...(rawInput !== undefined ? { rawInput } : {}),
  ...ex,
})
const tcU = (
  id: string,
  status: 'completed' | 'failed',
  rawOutput?: unknown,
): Upd => ({
  sessionUpdate: 'tool_call_update',
  toolCallId: id,
  status,
  ...(rawOutput !== undefined ? { rawOutput } : {}),
})
const pReq = (
  id: string,
  title: string,
  rawInput?: unknown,
  options = YES_NO,
  ex?: Record<string, unknown>,
) => ({
  toolCall: {
    toolCallId: id,
    title,
    kind: 'execute' as const,
    ...(rawInput !== undefined ? { rawInput } : {}),
    ...ex,
  },
  options,
})
const out = (r: Awaited<ReturnType<Rt['requestPermission']>>) =>
  r.outcome.outcome === 'selected'
    ? `selected:${r.outcome.optionId}`
    : r.outcome.outcome
const ask = async (
  rt: Rt,
  id: string,
  title: string,
  rawInput?: unknown,
  o?: { ex?: Record<string, unknown>; sid?: string },
) =>
  out(
    await rt.requestPermission({
      ...pReq(id, title, rawInput, YES_NO, o?.ex),
      ...(o?.sid ? { sessionId: o.sid } : {}),
    }),
  )
const elicit = (rt: Rt, s: Record<string, unknown>, id?: string) =>
  rt.requestElicitation({
    sessionId: rt.sessionId,
    mode: 'form',
    requestedSchema: s,
    ...(id ? { toolCallId: id } : { message: 'Answer questions' }),
  })
const pSeq = (fns: PFn[]) =>
  seqD<[acp.PromptRequest, Rt], Promise<acp.PromptResponse>>(fns)
const emitAll = async (rt: Rt, list: readonly Upd[], sid?: string) => {
  for (const u of list) await rt.emitUpdate(u, sid)
}
const loadWith =
  (...list: Upd[]) =>
  async (p: acp.LoadSessionRequest, rt: Rt) => (
    await emitAll(rt, list, p.sessionId),
    rt.emitCommands(undefined, p.sessionId),
    { configOptions: defCfg() }
  )
const waitTurn = (
  h: PH,
  st: 'completed' | 'canceled' | 'failed',
  sid?: string,
) =>
  h.waitForEvent(
    (e) =>
      e.type === 'session.turn' &&
      e.state === st &&
      (sid === undefined || e.sessionId === sid),
  )
const waitPerm = async (h: PH, exId?: string, sid?: string) => {
  const e = await h.waitForEvent(
    (ev) =>
      ev.type === 'session.permission' &&
      ev.request.id !== exId &&
      (sid === undefined || ev.sessionId === sid),
  )
  assert.ok(e.type === 'session.permission')
  return e.request
}
const waitClosed = (h: PH, sid = 's') =>
  h.waitForEvent((e) => e.type === 'session.closed' && e.sessionId === sid)
const closeWait = async (h: PH, sid = 's', id = `close-${sid}`) => (
  await h.closeSession(sid, id),
  await waitClosed(h, sid)
)
const waitEv = async <T extends ProviderEvent['type']>(
  h: PH,
  type: T,
  id?: string,
) => {
  const e = await h.waitForEvent(
    (ev) =>
      ev.type === type &&
      (id === undefined || ('requestId' in ev && ev.requestId === id)),
  )
  eq(e.type, type)
  return e as Extract<ProviderEvent, { type: T }>
}
const expectCat = async (h: PH, requestId: string, cwd?: string) => {
  await h.catalog({ requestId, cwd })
  const c = (await waitEv(h, 'catalog', requestId)).catalog
  assert.ok(c.models.length > 0)
  return c
}
const callsOf = (h: PH, ...m: string[]) =>
  h.acp!.calls.filter((c) => m.includes(c.method)).map((c) => c.method)
const callParam = (h: PH, m: string) =>
  record(h.acp!.calls.find((c) => c.method === m)?.params)
const runTurn = async (
  h: PH,
  text: string,
  id: string,
  st: 'completed' | 'canceled' | 'failed' = 'completed',
  sid?: string,
) => {
  h.events.length = 0
  await h.prompt(text, { clientMessageId: id, sessionId: sid })
  await waitTurn(h, st, sid)
}
const replyQ = (
  h: PH,
  id: string,
  answers: Record<string, string>,
  sid?: string,
) =>
  h.respondPermission(id, { behavior: 'allow', updatedInput: { answers } }, sid)
const seqVal =
  <T>(...v: T[]) =>
  (rt: Rt) =>
    v[Math.min(rt.id - 1, v.length - 1)]
const sRow = (
  sessionId: string,
  title: string,
  p: acp.ListSessionsRequest,
  _meta?: Record<string, unknown>,
) => ({ sessionId, cwd: p.cwd ?? '/w', title, ...(_meta ? { _meta } : {}) })
const strictCfg = async (p: acp.SetSessionConfigOptionRequest, rt: Rt) => {
  const o = rt.configOptions.find((x) => x.id === p.configId)
  const ok =
    o?.type === 'select'
      ? o.options.flatMap((x) => ('value' in x ? [x.value] : []))
      : []
  if (
    p.configId === 'model' &&
    typeof p.value === 'string' &&
    !ok.includes(p.value)
  )
    throw new Error(`Unknown model ID: ${p.value}`)
  if (o?.type === 'select' && typeof p.value === 'string')
    o.currentValue = p.value
  return { configOptions: structuredClone(rt.configOptions) }
}
const intOnStart = (getH: () => PH, sid: string, id: string) => {
  let pending: Promise<void> | undefined
  return {
    onEvent: (e: ProviderEvent) => {
      if (
        e.type === 'session.turn' &&
        e.sessionId === sid &&
        e.state === 'started'
      )
        pending = getH().interrupt({ sessionId: sid, requestId: id })
    },
    wait: () => pending,
  }
}
function gatedNew(
  sid1: string,
  sid2: string,
  ex?: (rt: Rt) => acp.NewSessionResponse,
) {
  const [entered, gate] = [deferred<void>(), deferred<void>()]
  const fn = seqD<[unknown, Rt], Promise<acp.NewSessionResponse>>([
    async () => (
      entered.resolve(),
      await gate.promise,
      { sessionId: sid1, configOptions: defCfg() }
    ),
    async () => ({ sessionId: sid2, configOptions: defCfg() }),
    ...(ex ? [async (_p: unknown, rt: Rt) => ex(rt)] : []),
  ])
  return { entered, gate, newSession: (p: unknown, rt: Rt) => fn(p, rt) }
}
async function rejVer(t: TestContext, version: string | null, re: RegExp) {
  const h = await mkH(t, { acp: { version } })
  await h.open()
  const f = await h.waitForEvent(
    (e) => e.type === 'request.failed' || e.type === 'session.opened',
  )
  assert.ok(f.type === 'request.failed')
  assert.match(f.error.message, re)
  eq(h.eventsOf('session.opened').length, 0)
}
async function chkHist(
  h: PH,
  id: string,
  history: 'replay' | 'skip',
  items: number,
  subs: number,
) {
  h.events.length = 0
  await h.openReady({ sessionId: id, requestId: id, history, persistence: P1 })
  deq(
    [
      h.eventsOf('timeline.item').length,
      h.events.at(-1)?.type,
      h.eventsOf('session.opened').filter((e) => e.parentSessionId).length,
    ],
    [items, 'session.ready', subs],
  )
}
async function seedArts(dir: string, nativeId: string) {
  const files = ['.db', '.db-wal', '.db-shm'].map((x) =>
    join(dir, 'conversations', nativeId + x),
  )
  const brain = join(dir, 'brain', nativeId)
  await Promise.all([
    mkdir(join(dir, 'conversations'), { recursive: true }),
    mkdir(brain, { recursive: true }),
  ])
  await Promise.all(files.map((f) => writeFile(f, 'fixture')))
  const shared = join(dir, 'conversations', 'summary.db')
  await writeFile(shared, 'keep')
  return { paths: [...files, brain], shared }
}
function mkFullMgr(t: TestContext, root: string, launch?: ProviderLaunch) {
  const seen: Array<ProviderLaunch | undefined> = []
  const col = createEventCollector()
  const mgr = new SessionManager({
    ...(launch ? { launch } : {}),
    usage: new AgyUsageSource({ env: launch?.env ?? isolatedEnv(root) }),
    capabilities: PROVIDER_CAPABILITIES,
    emit: col.emit,
    connectAcp: createFakeAcp({ onConnect: (rt) => seen.push(rt.launch) })
      .connectAcp,
  })
  t.after(() => mgr.close())
  const base = {
    env: { HOME: root },
    mcpServers: {},
    settings: {},
    persist: false,
  }
  return { mgr, col, seen, base }
}
async function openFullCheck(
  m: ReturnType<typeof mkFullMgr>,
  root: string,
  sid: string,
  expEnv: Record<string, string>,
) {
  await m.mgr.handle({
    type: 'session.open',
    requestId: `o-${sid}`,
    sessionId: sid,
    history: 'skip',
    config: { ...m.base, cwd: root, mode: 'full-access' },
  })
  await m.col.wait((e) => e.type === 'session.ready' && e.sessionId === sid)
  deq(m.seen[0], {
    command: 'agy',
    args: ['acp', '--dangerously-skip-permissions'],
    env: expEnv,
  })
}

test('session.open and configure reject unsupported, prerelease, and missing ACP versions', async (t) => {
  await rejVer(t, '1.5.15', /agy 1\.5\.15 is too old; requires >=1\.5\.16/)
  await rejVer(t, '1.5.16-rc.1', /agy 1\.5\.16-rc\.1 is too old/)
  await rejVer(t, null, /Could not determine agy version; requires >=1\.5\.16/)

  const h = await mkH(t, { acp: { version: seqVal('1.5.16', '1.5.15') } })
  await h.openReady()
  await h.configure({ mode: 'full-access' }, { requestId: 'relaunch' })
  const f = await h.waitForEvent(
    (e) =>
      e.type === 'session.runtime_failed' ||
      (e.type === 'request.completed' && e.requestId === 'relaunch'),
  )
  assert.ok(f.type === 'session.runtime_failed')
  assert.match(f.error.message, /agy 1\.5\.15 is too old; requires >=1\.5\.16/)
  await waitEv(h, 'request.failed', 'relaunch')
})

test('open, permission, tool merge, duplicate prompt, cancel and runtime crash', async (t) => {
  const gate = deferred<void>()
  const onP = pSeq([
    async (p, rt) => {
      await emitAll(rt, [
        uMsg(promptText(p)),
        tc('shell', 'run_command', { CommandLine: 'echo test' }),
      ])
      const perm = await ask(rt, 'shell', 'run_command', {
        CommandLine: 'echo test',
      })
      await emitAll(rt, [
        tcU('shell', 'completed', 'test'),
        msg(perm),
        {
          sessionUpdate: 'usage_update',
          used: 10,
          size: 1000,
          cost: { amount: 0.01, currency: 'USD' },
        },
      ])
      return {
        ...END,
        usage: {
          inputTokens: 12,
          outputTokens: 3,
          cachedReadTokens: 4,
          totalTokens: 19,
        },
      }
    },
    async (_p, rt) => (
      await rt.emitUpdate(
        tc('unfinished', 'run_command', { CommandLine: 'sleep 10' }),
      ),
      await gate.promise,
      CAN
    ),
    async (_p, rt) => (
      await rt.emitUpdate(
        tc('unfinished', 'run_command', { CommandLine: 'crash' }),
      ),
      rt.crash('ACP process exited'),
      new Promise<never>(() => {})
    ),
  ])
  const h = await mkH(t, {
    acp: { prompt: (p, rt) => onP(p, rt), cancel: () => gate.resolve() },
  })
  await h.openReady({ history: 'replay' })
  await h.prompt('hello', { clientMessageId: 'p' })
  const perm = await waitPerm(h)
  deq(
    [perm.title, perm.input, perm.detail?.type],
    ['run_command', { CommandLine: 'echo test' }, 'shell'],
  )
  await h.respondPermission(perm.id, {
    behavior: 'deny',
    selectedActionId: 'yes',
  })
  await waitTurn(h, 'completed')
  eq(
    h.eventsOf('timeline.item').filter((e) => e.item.type === 'user_message')
      .length,
    1,
  )
  deq(h.latestUsage(), {
    contextWindowUsedTokens: 10,
    contextWindowMaxTokens: 1000,
    totalCostUsd: 0.01,
    inputTokens: 12,
    outputTokens: 3,
    cachedInputTokens: 4,
  })
  assert.ok(
    h.events.findLastIndex((e) => e.type === 'session.usage') <
      h.events.findIndex(
        (e) => e.type === 'session.turn' && e.state === 'completed',
      ),
  )
  deq(
    h.tools().find((i) => i.callId === 'shell' && i.status === 'completed')
      ?.detail,
    { type: 'shell', command: 'echo test', cwd: undefined, output: 'test' },
  )
  assert.ok(h.assistantTexts().includes('cancelled'))

  await h.prompt('hello', { clientMessageId: 'p' })
  eq(h.eventsOf('session.prompt_result').length, 1)

  h.events.length = 0
  await h.prompt('wait', { clientMessageId: 'wait' })
  await h.waitForEvent(
    (e) =>
      e.type === 'timeline.item' &&
      e.item.type === 'tool_call' &&
      e.item.callId === 'unfinished',
  )
  await h.interrupt({ requestId: 'stop' })
  await waitTurn(h, 'canceled')
  assert.ok(
    h.tools().some((i) => i.callId === 'unfinished' && i.status === 'canceled'),
  )
  deq(callsOf(h, 'newSession', 'loadSession', 'cancel'), [
    'newSession',
    'cancel',
  ])

  await runTurn(h, 'crash', 'crash', 'failed')
  assert.ok(
    h
      .tools()
      .some(
        (i) => i.callId === 'unfinished' && i.status === 'failed' && !!i.error,
      ),
  )
})

test('sessions query/pagination/cursor-cycle/limit and replay before ready vs skip', async (t) => {
  const listPage = seqD<
    [acp.ListSessionsRequest],
    Promise<acp.ListSessionsResponse>
  >([
    async (p) => ({
      sessions: [
        sRow('native-test', 'Test session', p, {
          description: 'Last prompt preview',
        }),
        sRow('other-1', 'Unmatched', p),
      ],
      nextCursor: 'p2',
    }),
    async (p) => ({
      sessions: [
        sRow('native-test-2', 'Test second', p, {
          lastPromptPreview: 'Second preview',
        }),
      ],
    }),
    async (p) => ({ sessions: [sRow('l1', 'L1', p)], nextCursor: 'dup' }),
    async (p) => ({ sessions: [sRow('l2', 'L2', p)], nextCursor: 'dup' }),
  ])
  const h = await mkH(t, {
    acp: {
      listSessions: (p) => listPage(p),
      loadSessionHandler: loadWith(
        uMsg('old prompt'),
        msg('old answer'),
        tc(
          'sub-1',
          'invoke_subagent',
          { Role: 'Helper', Prompt: 'assist' },
          { status: 'completed', rawOutput: { conversationId: U2 } },
        ),
      ),
    },
  })
  await h.send({
    type: 'sessions',
    requestId: 'list',
    query: 'test',
    cwd: h.cwd,
    limit: 2,
  })
  deq(
    (await waitEv(h, 'sessions', 'list')).sessions.map((s) => s.description),
    ['Last prompt preview', 'Second preview'],
  )
  await h.send({ type: 'sessions', requestId: 'cycle', cwd: h.cwd })
  assert.match(
    (await waitEv(h, 'request.failed', 'cycle')).error.message,
    /Repeated ACP session list cursor/,
  )
  await chkHist(h, 'replay', 'replay', 3, 1)
  await chkHist(h, 'skip', 'skip', 0, 0)
})

test('catalog dedupes in-flight probes, re-probes on refresh, survives close/failed probes, honors cancel, and rejects after close', async (t) => {
  const g1 = gatedNew(
    U1,
    U2,
    (rt) => (
      rt.emitCommands(undefined, U3),
      { sessionId: U3, configOptions: defCfg() }
    ),
  )
  const h = await mkH(t, { acp: { newSession: g1.newSession } })
  const [sA, sB] = [
    h.catalog({ requestId: 'a' }),
    h.catalog({ requestId: 'b' }),
  ]
  await g1.entered.promise
  g1.gate.resolve()
  await Promise.all([sA, sB])
  deq(
    (await waitEv(h, 'catalog', 'a')).catalog.models[0].thinkingOptions?.map(
      (o) => o.id,
    ),
    ['low'],
  )
  await waitEv(h, 'catalog', 'b')
  deq(callsOf(h, 'newSession', 'closeSession'), ['newSession', 'closeSession'])

  await expectCat(h, 'c')
  deq(callsOf(h, 'newSession', 'closeSession'), [
    'newSession',
    'closeSession',
    'newSession',
    'closeSession',
  ])

  await h.openReady({ config: { model: 'test' } })
  eq(callsOf(h, 'setSessionConfigOption').length, 0)
  assert.ok(h.eventsOf('session.config').some((e) => e.config.model === 'test'))

  const hCE = await mkH(t, {
    acp: {
      closeSession: async () => Promise.reject(new Error('close failed')),
    },
  })
  await expectCat(hCE, 'catalog')
  eq(hCE.eventsOf('request.failed').length, 0)
  await hCE.close()
  await assert.rejects(
    hCE.catalog({ requestId: 'closed' }),
    /connection is closed/,
  )

  const hF = await mkH(t, {
    acp: { newSession: async () => Promise.reject(new Error('probe failed')) },
  })
  await Promise.all([
    hF.catalog({ requestId: 'missing-a' }),
    hF.catalog({ requestId: 'missing-b' }),
  ])
  await waitEv(hF, 'request.failed', 'missing-a')
  await waitEv(hF, 'request.failed', 'missing-b')
  deq(
    await hF.usage.discover({
      kind: 'session',
      provider: 'agy',
      env: { HOME: hF.home },
    }),
    [],
  )
  hF.acp!.handlers.newSession = undefined
  await expectCat(hF, 'retry')

  const g2 = gatedNew(U1, U2)
  const hC = await mkH(t, { acp: { newSession: g2.newSession } })
  const first = hC.catalog({ requestId: 'cat-cancel-a' })
  await g2.entered.promise
  const cancel = hC.cancelRequest('cat-cancel-a')
  const second = hC.catalog({ requestId: 'cat-keep-b' })
  const keepEv = await hC.waitForEvent(
    (e) =>
      (e.type === 'catalog' || e.type === 'request.failed') &&
      e.requestId === 'cat-keep-b',
  )
  eq(keepEv.type, 'catalog')
  g2.gate.resolve()
  await Promise.all([first, cancel, second])
  deq(
    hC.events.filter((e) => 'requestId' in e && e.requestId === 'cat-cancel-a'),
    [],
  )
  deq([hC.acp!.runtimes.length, hC.acp!.runtimes[0].closed], [2, true])
})

test('clearPendingPermissions, malformed permissions, early interrupt, tier, and unprompted cleanup behave safely', async (t) => {
  const onP = pSeq([
    async (_p, rt) => (
      await rt.requestPermission(
        pReq('shell', 'run_command', { CommandLine: 'echo' }),
      ),
      END
    ),
    async (_p, rt) => (
      await rt.emitUpdate(
        msg(
          out(
            await rt.requestPermission({
              toolCall: { toolCallId: '' },
              options: [],
            }),
          ),
        ),
      ),
      { ...END, usage: { inputTokens: 10, outputTokens: 2, totalTokens: 12 } }
    ),
  ])
  const h = await mkH(t, {
    acp: { availableCommands: false, prompt: (p, rt) => onP(p, rt) },
  })
  await h.openReady()
  deq(
    [h.eventsOf('session.commands').length, h.usage.tier(h.appDataDir)],
    [0, 'Google AI Ultra'],
  )

  await h.prompt('hello', { clientMessageId: 'first' })
  await waitPerm(h)
  await h.send({
    type: 'session.prompt',
    sessionId: 's',
    prompt: {
      clientMessageId: 'second',
      delivery: 'auto',
      clearPendingPermissions: true,
      input: { type: 'message', content: [{ type: 'text', text: 'hello' }] },
    },
  })
  await h.waitForEvent((e) => e.type === 'session.permission_resolved')
  await waitTurn(h, 'completed')
  assert.ok(
    h
      .eventsOf('session.prompt_result')
      .some(
        (e) => e.clientMessageId === 'second' && e.result.type === 'failed',
      ),
  )

  await runTurn(h, 'hello', 'bad-permission')
  deq(
    [
      h.eventsOf('session.permission').length,
      h.assistantTexts().includes('cancelled'),
      h.latestUsage().contextWindowUsedTokens,
    ],
    [0, true, undefined],
  )
  await closeWait(h)
  eq(callsOf(h, 'closeSession').length, 0)

  let hi!: PH
  const trig = intOnStart(() => hi, 's', 'stop')
  hi = await mkH(t, { onEvent: trig.onEvent })
  await hi.openReady()
  await hi.prompt('must-not-run', { clientMessageId: 'p' })
  await waitTurn(hi, 'canceled', 's')
  await trig.wait()
  deq([callsOf(hi, 'prompt').length, hi.turns('s')], [0, ['canceled']])

  const hA = await mkH(t, {
    acp: {
      closeSession: async () => Promise.reject(new Error('close failed')),
    },
  })
  const { nativeId } = await hA.openReady()
  const newA = await seedArts(hA.appDataDir, nativeId)
  await closeWait(hA, 's', 'close')
  const statCode = (p: string) =>
    stat(p).then(
      () => 'ok',
      (e: NodeJS.ErrnoException) => e.code,
    )
  allEq(await Promise.all(newA.paths.map(statCode)), 'ENOENT')
  eq(await readFile(newA.shared, 'utf8'), 'keep')

  hA.events.length = 0
  await hA.openReady({ requestId: 'open-imported', persistence: P1 })
  const impA = await seedArts(hA.appDataDir, U1)
  await closeWait(hA, 's', 'close-imported')
  await Promise.all(impA.paths.map((p) => stat(p)))
  deq(callsOf(hA, 'newSession', 'closeSession'), ['newSession', 'closeSession'])
})

test('stale notifications cannot cross sessions; systemPrompt, persist:false, and depth-2 subagents behave cleanly', async (t) => {
  const stale: string[] = []
  const pickSid = seqVal(U1, U2)
  const hS = await mkH(t, {
    acp: {
      newSession: async (_p, rt) => {
        const sid = (rt.sessionId = pickSid(rt))
        await emitAll(
          rt,
          [
            msg('wrong'),
            { sessionUpdate: 'usage_update', used: 99, size: 100 },
          ],
          'foreign',
        )
        stale.push(
          await ask(rt, 's1', 'run_command', undefined, { sid: 'foreign' }),
          await ask(rt, 's2', 'run_command', undefined, { sid }),
        )
        rt.emitCommands(undefined, sid)
        return { sessionId: sid, configOptions: defCfg() }
      },
      closeSession: async (p, rt) => (
        stale.push(
          await ask(rt, 's3', 'run_command', undefined, { sid: p.sessionId }),
        ),
        {}
      ),
    },
  })
  await hS.openReady({ sessionId: 'one', requestId: 'one', history: 'replay' })
  await closeWait(hS, 'one', 'c1')
  await hS.openReady({ sessionId: 'two', requestId: 'two', history: 'replay' })
  await closeWait(hS, 'two', 'c2')
  deq(
    [
      hS.eventsOf('session.permission').length +
        hS.eventsOf('timeline.item').length +
        hS.eventsOf('session.usage').length,
      hS.eventsOf('session.commands').length,
      stale,
    ],
    [0, 2, Array(6).fill('cancelled')],
  )

  const sp = 'Follow Paseo peer protocol.'
  const h = await mkH(t, {
    acp: {
      resume: true,
      loadSessionHandler: loadWith(
        tc(
          'spawn-child',
          'invoke_subagent',
          { Role: 'Child', Prompt: 'spawn grandchild' },
          { status: 'completed', rawOutput: { conversationId: U2 } },
        ),
      ),
    },
  })
  await Promise.all([
    writeTranscript(h.brainRoot, U2, [
      sys(0, U1, 'spawn grandchild'),
      pln(1, {
        toolCalls: [
          {
            id: 'spawn-grand',
            name: 'invoke_subagent',
            args: { Role: 'Grandchild Auditor', Prompt: 'audit details' },
          },
        ],
      }),
      gen(2, JSON.stringify({ conversationId: U3 })),
      pln(3, 'Child waiting.'),
    ]),
    writeTranscript(h.brainRoot, U3, [
      sys(0, U2, 'audit details'),
      pln(1, 'Grandchild done.'),
    ]),
  ])
  await h.openReady({
    sessionId: 's-new',
    requestId: 'new-sys',
    config: { systemPrompt: sp },
  })
  await closeWait(h, 's-new', 'c1')
  h.events.length = 0
  await h.openReady({
    requestId: 'open-replay',
    history: 'replay',
    persistence: P1,
    config: { systemPrompt: sp },
  })
  const grand = h
    .eventsOf('session.opened')
    .find((e) => e.sessionId === `s:child:${U3}`)
  deq(
    [grand?.parentSessionId, grand?.title],
    [`s:child:${U2}`, 'Grandchild Auditor'],
  )
  await closeWait(h, 's', 'c-replay')
  eq(h.eventsOf('session.closed').length, 3)

  h.events.length = 0
  await h.openReady({
    sessionId: 's-resumed',
    requestId: 'open-resume',
    history: 'skip',
    config: { systemPrompt: sp },
    persistence: { version: 1, data: { sessionId: U4 } },
  })
  const meta = { antigravity: { systemPrompt: { append: sp } } }
  deq(
    [
      callParam(h, 'newSession')._meta,
      callParam(h, 'loadSession')._meta,
      callParam(h, 'resumeSession')._meta,
    ],
    [meta, meta, meta],
  )

  h.events.length = 0
  await h.openReady({
    sessionId: 's-ephemeral',
    requestId: 'open-ephemeral',
    history: 'skip',
    config: { persist: false, title: 'Ephemeral Task' },
  })
  const eph = h.eventsOf('session.opened', 's-ephemeral')[0]
  deq([eph.persistence, eph.title], [undefined, 'Ephemeral Task'])
})

test('full-access mode toggles relaunch, auto-approves tool permissions, and never auto-approves elicitations or ask_question', async (t) => {
  const askOpts: acp.PermissionOption[] = [
    { optionId: 'allow_once', name: 'Allow', kind: 'allow_once' },
    { optionId: 'reject_once', name: 'Deny', kind: 'reject_once' },
  ]
  const onP = pSeq([
    async (_p, rt) => (
      await rt.emitUpdate(
        msg(await ask(rt, 'shell', 'run_command', { CommandLine: 'echo ok' })),
      ),
      END
    ),
    async (_p, rt) => (
      await rt.emitUpdate(
        msg(`elicited:${JSON.stringify(await elicit(rt, FORM))}`),
      ),
      END
    ),
    async (_p, rt) => (
      await rt.emitUpdate(
        msg(
          `ask-bin:${JSON.stringify((await rt.requestPermission(pReq('ask-bin', 'ask_question', {}, askOpts))).outcome)}`,
        ),
      ),
      END
    ),
    async (_p, rt) => (
      await rt.emitUpdate(tc('ask-1', 'ask_question')),
      await elicit(rt, YN, 'ask-1'),
      await emitAll(rt, [
        tcU('ask-1', 'completed'),
        tc('ask-2', 'ask_question'),
      ]),
      await elicit(rt, YN, 'ask-2'),
      await rt.emitUpdate(tcU('ask-2', 'completed')),
      END
    ),
  ])
  const h = await mkH(t, { acp: { prompt: (p, rt) => onP(p, rt) } })
  await h.openReady({ config: { mode: 'full-access' } })
  deq(
    record(record(callParam(h, 'initialize').clientCapabilities).elicitation)
      .form,
    {},
  )
  const cfg = h.eventsOf('session.config').at(-1)!
  deq(
    [
      cfg.config.mode,
      cfg.config.modes.find((m) => m.id === 'full-access')?.isUnattended,
      h.acp!.runtimes[0].fullAccess,
    ],
    ['full-access', true, true],
  )
  deq(callParam(h, 'setSessionConfigOption'), {
    sessionId: h.acp!.runtimes[0].sessionId,
    configId: 'mode',
    value: 'accept-edits',
  })

  await runTurn(h, 'hello', 'p1')
  deq(
    [
      h.eventsOf('session.permission').length,
      h.assistantTexts().includes('selected:yes'),
    ],
    [0, true],
  )

  h.events.length = 0
  await h.prompt('elicitation', { clientMessageId: 'elicit-1' })
  const c1 = await waitPerm(h)
  deq([c1.kind, c1.name], ['question', 'ask_question'])
  await replyQ(h, c1.id, {
    'Question 1': '(Recommended) Option 1',
    'Question 2': 'Linux, x86_64, FreeBSD',
  })
  await waitTurn(h, 'completed')
  assert.ok(
    h
      .assistantTexts()
      .includes(
        'elicited:{"action":"accept","content":{"q1":"1","q2":["1"],"q2_other":"FreeBSD"}}',
      ),
  )

  h.events.length = 0
  await h.prompt('ask-permission-binary', { clientMessageId: 'ask-bin-1' })
  const c2 = await waitPerm(h)
  eq(c2.kind, 'question')
  await h.respondPermission(c2.id, {
    behavior: 'allow',
    selectedActionId: 'allow_once',
  })
  await waitTurn(h, 'completed')
  assert.ok(
    h
      .assistantTexts()
      .includes('ask-bin:{"outcome":"selected","optionId":"allow_once"}'),
  )

  h.events.length = 0
  await h.prompt('double-elicitation', { clientMessageId: 'double-1' })
  const q1 = await waitPerm(h)
  await replyQ(h, q1.id, { 'Question 1': 'Yes' })
  await replyQ(h, (await waitPerm(h, q1.id)).id, { 'Question 1': 'No' })
  await waitTurn(h, 'completed')
  deq(
    [
      h.eventsOf('session.permission').length,
      h
        .tools()
        .filter((i) => i.name === 'ask_question' && i.status === 'completed')
        .length,
    ],
    [2, 2],
  )

  h.events.length = 0
  await h.configure({ mode: 'default' }, { requestId: 'cfg-default' })
  await waitEv(h, 'request.completed', 'cfg-default')
  deq(
    [
      h.eventsOf('session.config').at(-1)?.config.mode,
      h.eventsOf('timeline.item').length,
      h.acp!.runtimes[1].fullAccess,
    ],
    ['default', 0, false],
  )

  h.events.length = 0
  await h.configure({ mode: 'full-access' }, { requestId: 'cfg-full' })
  await waitEv(h, 'request.completed', 'cfg-full')
  deq(
    [
      h.eventsOf('session.config').at(-1)?.config.mode,
      h.acp!.runtimes[2].fullAccess,
    ],
    ['full-access', true],
  )
})

test('toolPolicy MCP preapprovals, allow_once default, deny interrupt, and can_stop_runtime', async (t) => {
  const gate = deferred<void>()
  const onP = pSeq([
    async (_p, rt) => {
      const r1 = await ask(rt, 'mcp-1', 'Run mcp_rea_open_binary', {
        path: '/bin/ls',
      })
      const r2 = await ask(
        rt,
        'mcp-2',
        'Open binary',
        { path: '/bin/ls' },
        { ex: { name: 'mcp_rea_open_binary' } },
      )
      await rt.emitUpdate(msg(`mcp:${r1},${r2}`))
      return END
    },
    async (_p, rt) => (
      await rt.emitUpdate(
        msg(await ask(rt, 's1', 'run_command', { CommandLine: 'ls' })),
      ),
      END
    ),
    async (_p, rt) => (
      await ask(rt, 's2', 'run_command', { CommandLine: 'rm' }),
      await gate.promise,
      CAN
    ),
  ])
  const h = await mkH(t, {
    acp: { prompt: (p, rt) => onP(p, rt), cancel: () => gate.resolve() },
  })
  const canStop = async (requestId: string) => {
    await h.send({
      type: 'session.can_stop_runtime',
      requestId,
      sessionId: 's',
    })
    return (await waitEv(h, 'session.can_stop_runtime', requestId)).canStop
  }
  await h.openReady({
    config: {
      mcpServers: { rea: { type: 'stdio', command: 'fixture-mcp' } },
      toolPolicy: {
        preapproved: [{ kind: 'mcp', server: 'rea', tool: 'open_binary' }],
      },
    },
  })
  eq(await canStop('stop-idle'), true)

  await runTurn(h, 'mcp', 'mcp-1')
  deq(
    [
      h.eventsOf('session.permission').length,
      h.assistantTexts().includes('mcp:selected:yes,selected:yes'),
    ],
    [0, true],
  )

  h.events.length = 0
  await h.prompt('hello', { clientMessageId: 'perm-default-allow' })
  const perm = await waitPerm(h)
  deq([perm.kind, await canStop('stop-busy')], ['tool', false])
  await h.respondPermission(perm.id, { behavior: 'allow' })
  await waitTurn(h, 'completed')
  assert.ok(h.assistantTexts().includes('selected:yes'))

  h.events.length = 0
  await h.prompt('hello', { clientMessageId: 'perm-deny-interrupt' })
  await h.respondPermission((await waitPerm(h)).id, {
    behavior: 'deny',
    interrupt: true,
  })
  await waitTurn(h, 'canceled')
})

test('Full Access launch env, missing cwd fallbacks, retired persisted config, and session.launch_wrap', async (t) => {
  const root = await tmpDir(t, 'agy-default-launch-')
  const defM = mkFullMgr(t, root)
  await assert.rejects(
    defM.mgr.handle({
      type: 'session.open',
      requestId: 'o1',
      sessionId: 'missing',
      history: 'skip',
      config: { ...defM.base, cwd: join(root, 'nope') },
    }),
    /Working directory does not exist/,
  )
  eq(defM.seen.length, 0)
  await openFullCheck(
    defM,
    root,
    'full',
    mergeEnv(process.env, undefined, false),
  )
  const expEnv = isolatedEnv(root, { CUSTOM_KEY: 'explicit' })
  const expM = mkFullMgr(t, root, {
    command: 'agy',
    args: ['acp'],
    env: expEnv,
  })
  await openFullCheck(expM, root, 'full-exp', expEnv)

  const h = await mkH(t, {
    acp: {
      loadSessionHandler: loadWith(msg('old answer')),
      setConfigOption: strictCfg,
    },
  })
  const miss = join(h.home, 'deleted-worktree')
  await expectCat(h, 'cat-missing', miss)
  await h.sessions({ requestId: 'list-missing', cwd: miss })
  eq((await waitEv(h, 'sessions', 'list-missing')).sessions[0].cwd, miss)

  await h.openReady({
    requestId: 'open-archived',
    sessionId: 'archived',
    history: 'replay',
    config: {
      cwd: miss,
      model: 'gemini-pro-orchestrator-g1-pro',
      mode: 'legacy-removed-mode',
    },
    persistence: P1,
  })
  const pubCfg = h.eventsOf('session.config', 'archived').at(-1)
  deq(
    [
      h.eventsOf('session.opened', 'archived')[0]?.cwd,
      h.assistantTexts('archived').includes('old answer'),
      h.acp!.current.cwd,
      callParam(h, 'loadSession').cwd,
      pubCfg?.config.model,
      pubCfg?.config.mode,
    ],
    [miss, true, h.home, miss, 'test', 'default'],
  )

  await h.prompt('hello', {
    sessionId: 'archived',
    clientMessageId: 'prompt-missing-cwd',
  })
  const res = await h.waitForEvent(
    (e) =>
      e.type === 'session.prompt_result' &&
      e.clientMessageId === 'prompt-missing-cwd',
  )
  assert.ok(
    res.type === 'session.prompt_result' && res.result.type === 'failed',
  )
  assert.match(res.result.error.message, /Working directory does not exist/)

  h.events.length = 0
  await h.open({
    requestId: 'open-new-unknown',
    sessionId: 'new-unknown',
    config: { persist: false, model: 'gemini-pro-orchestrator-g1-pro' },
  })
  await waitClosed(h, 'new-unknown')
  const fIdx = h.events.findIndex(
    (e) => e.type === 'request.failed' && e.requestId === 'open-new-unknown',
  )
  const cIdx = h.events.findIndex(
    (e) => e.type === 'session.closed' && e.sessionId === 'new-unknown',
  )
  assert.ok(fIdx !== -1 && fIdx < cIdx)
  eq(
    h
      .eventsOf('request.failed')
      .filter((e) => e.requestId === 'open-new-unknown').length,
    1,
  )
  const fEv = h.events[fIdx]
  assert.ok(fEv.type === 'request.failed')
  assert.match(
    fEv.error.message,
    /Unknown model ID: gemini-pro-orchestrator-g1-pro/,
  )

  const [marker, wrapper] = [
    join(root, 'wrap-args.json'),
    join(root, 'wrapper.mjs'),
  ]
  await writeFile(
    wrapper,
    `import { appendFileSync } from 'node:fs'\nimport { spawn } from 'node:child_process'\nappendFileSync(${JSON.stringify(marker)}, JSON.stringify(process.argv.slice(2)) + '\\n')\nconst [c, ...a] = process.argv.slice(2)\nspawn(c, a, { stdio: 'inherit', env: process.env }).on('exit', (code, sig) => process.exit(code ?? (sig ? 1 : 0)))\n`,
  )
  const wEnv = isolatedEnv(root, { AGY_WIRE_TEST: '1' })
  const hw = await mkH(t, {
    acp: null,
    cwd: root,
    env: wEnv,
    launch: { command: process.execPath, args: [transportAcp], env: wEnv },
  })
  deq(
    [
      hw.provider.capabilities.includes('session.launch_wrap'),
      hw.provider.capabilities.includes('request.cancel'),
    ],
    [true, true],
  )
  await hw.cancelRequest('unknown-req')
  await hw.openReady({
    requestId: 'open-wrapped',
    sessionId: 'wrapped',
    config: { cwd: root, wrap: [process.execPath, wrapper] },
  })
  const lines = (await readFile(marker, 'utf8')).trim().split('\n')
  deq([lines.length, JSON.parse(lines[0])[0]], [1, process.execPath])
  assert.match(JSON.parse(lines[0])[1], /transport-acp\.ts$/)
  await hw.prompt('hello', { sessionId: 'wrapped', clientMessageId: 'w-p1' })
  await replyQ(
    hw,
    (await waitPerm(hw, undefined, 'wrapped')).id,
    { Question: 'a' },
    'wrapped',
  )
  await waitTurn(hw, 'completed', 'wrapped')
  eq((await readFile(marker, 'utf8')).trim().split('\n').length, 1)
})
