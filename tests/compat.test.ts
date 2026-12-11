import assert from 'node:assert/strict'
import { test, type TestContext } from 'node:test'
import {
  PROVIDER_CAPABILITIES,
  type ProviderEvent,
} from '@getpaseo/plugin/server/provider'
import {
  appendTranscript as app,
  genericStep as gen,
  plannerStep as pln,
  systemStep as sys,
  userStep as usr,
  writeInbox as wrInbox,
  writeSubagent as wrSub,
  writeTranscript as wr,
} from './brain-fixtures.ts'
import {
  acpUser,
  createFakeAcp,
  createProviderHarness,
  deferred,
  deq,
  END,
  eq,
  eventsOf,
  expectEventOrder as inOrder,
  toolCalls,
  type FakeAcpHandlers,
  type FakeAcpRuntime,
  type ToolCallTimelineItem,
} from './helpers.ts'

const NATIVE = '11111111-1111-4111-8111-111111111111'
const CHILD = '22222222-2222-4222-8222-222222222222'
const OTHER = '44444444-4444-4444-8444-444444444444'
const CSID = `s:child:${CHILD}`
const C_INV = 'call_234567890'
const C_MSG = 'call_345678901'
const C_KILL = 'call_456789012'
const META = { spawnStepIndex: 2, spawnCallId: C_INV }
const ALIVE = 'SUBAGENT_STATE_ALIVE'
const KILLED = 'SUBAGENT_STATE_KILLED'
const INV_IN = { Prompt: 'work', Role: 'Child' }
const MSG_IN = (Recipient: string) => ({ Recipient, Message: 'continue' })
type Obj = Record<string, unknown>

const cStep = (i: number, name: string, args: Obj) =>
  pln(i, { toolCalls: [{ name, args }] })
const shOut = (x?: ToolCallTimelineItem) =>
  x?.detail.type === 'shell' ? x.detail.output : null
const subIds = (evs: readonly ProviderEvent[], id: string) =>
  toolCalls(evs)
    .filter((x) => x.callId === id && x.detail.type === 'sub_agent')
    .map((x) => (x.detail.type === 'sub_agent' ? x.detail.childSessionId : ''))
const isTurn = (sid: string, st: string) => (e: ProviderEvent) =>
  e.type === 'session.turn' && e.sessionId === sid && e.state === st
const isTool = (id: string, st?: string) => (e: ProviderEvent) =>
  e.type === 'timeline.item' &&
  e.item.type === 'tool_call' &&
  e.item.callId === id &&
  (!st || e.item.status === st)
const isMsg = (text: string, sid?: string) => (e: ProviderEvent) =>
  e.type === 'timeline.item' &&
  (!sid || e.sessionId === sid) &&
  e.item.type === 'assistant_message' &&
  e.item.text === text

async function emitTool(
  rt: FakeAcpRuntime,
  id: string,
  title: string,
  rawInput: Obj,
  rawOutput?: string,
) {
  await rt.emitUpdate({
    sessionUpdate: 'tool_call',
    toolCallId: id,
    title,
    rawInput,
    status: 'in_progress',
  })
  await rt.emitUpdate({
    sessionUpdate: 'tool_call_update',
    toolCallId: id,
    status: 'completed',
    ...(rawOutput !== undefined ? { rawOutput } : {}),
  })
}

async function seedKid(
  root: string,
  state = ALIVE,
  rows = [sys(0, NATIVE, 'work'), pln(1, 'done')],
) {
  await wrSub(root, NATIVE, CHILD, { state, ...META })
  await wr(root, CHILD, rows)
}

async function seedInv(root: string, rt: FakeAcpRuntime) {
  await seedKid(root)
  const out = `Created:\n{"conversationId":"${CHILD}"}`
  await wr(root, NATIVE, [
    usr(0, 't'),
    cStep(1, 'invoke_subagent', INV_IN),
    gen(2, out),
    pln(3, 'done'),
  ])
  await emitTool(rt, C_INV, 'Run invoke_subagent', INV_IN)
}

type HarnessOpts = {
  handlers: (root: string) => FakeAcpHandlers
  history?: 'replay' | 'skip'
  persistence?: { version: 1; data: { sessionId: string } }
  capabilities?: readonly string[]
  beforeOpen?: (root: string) => Promise<void>
  onEvent?: (e: ProviderEvent) => void
}
const PERSIST = { version: 1 as const, data: { sessionId: NATIVE } }

async function openH(t: TestContext, opts: HarnessOpts) {
  const acp = createFakeAcp({ nativeId: NATIVE })
  const h = await createProviderHarness(t, {
    capabilities: opts.capabilities ?? PROVIDER_CAPABILITIES,
    acp,
    onEvent: opts.onEvent,
  })
  Object.assign(acp.handlers, opts.handlers(h.brainRoot))
  await opts.beforeOpen?.(h.brainRoot)
  await h.openReady({
    history: opts.history ?? 'replay',
    persistence: opts.persistence,
  })
  return h
}

async function runLive(t: TestContext, opts: HarnessOpts) {
  const h = await openH(t, opts)
  await h.prompt('test')
  await h.waitForEvent(isTurn('s', 'completed'))
  deq(h.protocolErrors, [])
  return h
}

async function runReplay(t: TestContext, opts: HarnessOpts) {
  const h = await openH(t, { ...opts, persistence: PERSIST })
  deq(h.protocolErrors, [])
  return h
}

const runSkip = (t: TestContext, opts: HarnessOpts) =>
  runLive(t, { ...opts, persistence: PERSIST, history: 'skip' })

async function runBg(t: TestContext, calls: readonly [string, string][]) {
  const wait = deferred<void>()
  const inp = { CommandLine: 'sleep 1', WaitMsBeforeAsync: 1000 }
  return runLive(t, {
    onEvent: (e) => {
      if (isMsg('waiting')(e)) wait.resolve()
    },
    handlers: (root) => ({
      prompt: async (_p, rt) => {
        const tid = (i: number) => `${NATIVE}/task-${i + 2}`
        const done = (i: number, o: string) =>
          `Task id "${tid(i)}" finished with result:\n${o}`
        const bg = (i: number) =>
          gen(
            i + 2,
            `Tool is running as a background task with task id: ${tid(i)}`,
            'RUNNING',
          )
        const tCalls = calls.map(() => ({ name: 'run_command', args: inp }))
        await wr(root, NATIVE, [
          usr(0, 't'),
          pln(1, { toolCalls: tCalls }),
          ...calls.map((_, i) => bg(i)),
          pln(calls.length + 2, 'waiting'),
        ])
        for (const [id] of calls)
          await rt.emitUpdate({
            sessionUpdate: 'tool_call',
            toolCallId: id,
            title: 'sleep 1',
            status: 'in_progress',
            rawInput: inp,
          })
        await rt.emitUpdate({
          sessionUpdate: 'agent_message_chunk',
          content: { type: 'text', text: 'waiting' },
        })
        void wait.promise.then(async () => {
          for (const [i, [id, out]] of calls.entries()) {
            const tool = {
              conversationId: NATIVE,
              stepIndex: i + 2,
              callId: id,
              name: 'run_command',
            }
            await wrInbox(root, NATIVE, {
              id: `m-${i}`,
              sender: tid(i),
              content: done(i, out),
              tool,
            })
          }
          const base = calls.length * 2 + 2
          const rev = calls
            .map(([, o], i) => sys(base - i, tid(i), done(i, o)))
            .reverse()
          await app(root, NATIVE, [...rev, pln(base + 1, 'done')])
        })
        return END
      },
    }),
  })
}

function assertMissingChild(h: Awaited<ReturnType<typeof openH>>) {
  eq(
    eventsOf(h.events, 'session.opened').filter(
      (e) => e.parentSessionId === 's',
    ).length,
    1,
  )
  deq([...new Set(h.tools().map((c) => c.callId))], [C_INV])
  assert.ok(subIds(h.events, C_INV).includes(CSID))
}

async function assertKill(t: TestContext, action: Obj) {
  const done = deferred<void>()
  const h = await runLive(t, {
    onEvent: (e) => {
      if (isTool(C_MSG, 'completed')(e)) done.resolve()
    },
    beforeOpen: async (root) => {
      await seedKid(root, ALIVE, [
        sys(0, NATIVE, 'w'),
        cStep(1, 'run_command', { CommandLine: 'w' }),
      ])
      const out = `Created:\n{"conversationId":"${CHILD}"}`
      await wr(root, NATIVE, [
        usr(0, 't'),
        cStep(1, 'invoke_subagent', { Prompt: 'w' }),
        gen(2, out),
        pln(3, 'done'),
      ])
    },
    handlers: (root) => ({
      prompt: async (_p, rt) => {
        const inp = MSG_IN(CHILD)
        await app(root, NATIVE, [
          usr(4, 't'),
          cStep(5, 'send_message', inp),
          gen(6, 'Sent'),
          cStep(7, 'manage_subagents', action),
          gen(8, 'Killed'),
          pln(9, 'done'),
        ])
        await emitTool(rt, C_MSG, 'Run send_message', inp, 'Sent')
        await done.promise
        await wrSub(root, NATIVE, CHILD, { state: KILLED, ...META })
        await emitTool(rt, C_KILL, 'Run manage_subagents', action)
        return END
      },
    }),
  })
  eq(eventsOf(h.events, 'session.opened', CSID).length, 1)
  deq(subIds(h.events, C_MSG), [CSID, CSID])
  inOrder(h.events, [
    (e) => e.type === 'session.opened' && e.sessionId === CSID,
    isTool(C_MSG),
    isTool(C_KILL),
    isTurn(CSID, 'canceled'),
    isTurn('s', 'completed'),
  ])
  await h.close()
  assert.ok(eventsOf(h.events, 'session.closed', CSID).length > 0)
}

async function checkOwner(
  t: TestContext,
  to: string,
  wantId: string | undefined,
  wantOpen: number,
  extra: {
    runner?: typeof runLive
    beforeOpen?: (root: string) => Promise<void>
    onPrompt?: (root: string) => Promise<void>
    onLoad?: (rt: FakeAcpRuntime) => Promise<void>
    capabilities?: readonly string[]
  } = {},
) {
  const done = deferred<void>()
  const inp = MSG_IN(to)
  const h = await (extra.runner ?? runLive)(t, {
    capabilities: extra.capabilities,
    beforeOpen: extra.beforeOpen,
    onEvent: (e) => {
      if (isTool(C_MSG, 'completed')(e)) done.resolve()
    },
    handlers: (root) => ({
      loadSessionHandler: async (_p, rt) => (
        await extra.onLoad?.(rt),
        rt.emitCommands([]),
        {}
      ),
      prompt: async (_p, rt) => (
        await extra.onPrompt?.(root),
        await wr(root, NATIVE, [
          usr(0, 't'),
          cStep(1, 'send_message', inp),
          gen(2, 'Sent'),
          pln(3, 'done'),
        ]),
        await emitTool(rt, C_MSG, 'Run send_message', inp, 'Sent'),
        await done.promise,
        END
      ),
    }),
  })
  deq(subIds(h.events, C_MSG), [wantId, wantId])
  eq(eventsOf(h.events, 'session.opened').length, wantOpen)
  return h
}

const killKidRows = (reply: string) => [
  sys(0, NATIVE, 'w'),
  pln(1, reply),
  cStep(2, 'run_command', { CommandLine: 'sleep' }),
]
const emitOldUser = (rt: FakeAcpRuntime) => rt.emitUpdate(acpUser('old'))

test('native Brain calls without IDs and reverse-order parallel calls retain ACP identities', async (t) => {
  const s = await runBg(t, [['call_123456789', 'output']])
  deq([...new Set(s.tools().map((x) => x.callId))], ['call_123456789'])
  deq(
    [s.tools().at(-1)?.status, shOut(s.tools().at(-1))],
    ['completed', 'output'],
  )

  const p = await runBg(t, [
    ['call_123456789', 'first'],
    ['call_987654321', 'second'],
  ])
  const m = new Map(p.tools().map((x) => [x.callId, x]))
  deq([...m.keys()], ['call_123456789', 'call_987654321'])
  const [c1, c2] = [m.get('call_123456789'), m.get('call_987654321')]
  deq(
    [c1?.status, shOut(c1), c2?.status, shOut(c2)],
    ['completed', 'first', 'completed', 'second'],
  )
})

test('Brain fills missing child ID for live and history ACP invoke with no output', async (t) => {
  assertMissingChild(
    await runLive(t, {
      handlers: (root) => ({
        prompt: async (_p, rt) => (await seedInv(root, rt), END),
      }),
    }),
  )
  assertMissingChild(
    await runReplay(t, {
      handlers: (root) => ({
        loadSessionHandler: async (_p, rt) => (
          await emitOldUser(rt),
          await seedInv(root, rt),
          rt.emitCommands([]),
          {}
        ),
      }),
    }),
  )
})

test('replaying a historical kill and live spawn-kill preserve child history before cancellation', async (t) => {
  const act = { Action: 'kill_all' }
  const replayH = await runReplay(t, {
    handlers: (root) => ({
      loadSessionHandler: async (_p, rt) => (
        await emitOldUser(rt),
        await seedInv(root, rt),
        await seedKid(root, KILLED, killKidRows('Saved child reply')),
        await app(root, NATIVE, [
          usr(4, 't'),
          cStep(5, 'manage_subagents', act),
          gen(6, 'Killed'),
          pln(7, 'done'),
        ]),
        await emitTool(rt, C_MSG, 'Run manage_subagents', act),
        rt.emitCommands([]),
        {}
      ),
    }),
  })
  eq(eventsOf(replayH.events, 'session.opened', CSID).length, 1)
  inOrder(replayH.events, [
    isMsg('Saved child reply', CSID),
    isTurn(CSID, 'canceled'),
  ])
  eq(replayH.tools(CSID).at(-1)?.status, 'canceled')

  const liveH = await runLive(t, {
    handlers: (root) => ({
      prompt: async (_p, rt) => (
        await seedKid(root, KILLED, killKidRows('Saved before kill')),
        await wr(root, NATIVE, [
          usr(0, 't'),
          cStep(1, 'invoke_subagent', INV_IN),
          gen(2, JSON.stringify({ conversationId: CHILD })),
          cStep(3, 'manage_subagents', act),
          gen(4, 'Killed'),
          pln(5, 'done'),
        ]),
        await emitTool(rt, C_INV, 'Run invoke_subagent', INV_IN),
        END
      ),
    }),
  })
  eq(eventsOf(liveH.events, 'session.opened', CSID).length, 1)
  inOrder(liveH.events, [
    isMsg('Saved before kill', CSID),
    isTurn(CSID, 'canceled'),
    isTurn('s', 'completed'),
  ])
})

test('native Run manage_subagents kill and kill-all cancel registered children', async (t) => {
  await assertKill(t, { Action: 'kill', ConversationIds: [CHILD] })
  await assertKill(t, { Action: 'kill_all' })
})

test('message ownership resolves before publishing across live, late, killed, root, unknown, history, skip, and no-subsession', async (t) => {
  const seedAlive = (root: string) => seedKid(root, ALIVE)
  const seedKilled = (root: string) => seedKid(root, KILLED)
  await checkOwner(t, CHILD, CSID, 2, { beforeOpen: seedAlive })
  await checkOwner(t, CHILD, CSID, 2, { onPrompt: seedAlive })
  await checkOwner(t, CHILD, undefined, 1, { beforeOpen: seedKilled })
  await checkOwner(t, NATIVE, undefined, 1)
  await checkOwner(t, OTHER, undefined, 1)
  await checkOwner(t, CHILD, CSID, 2, {
    runner: runReplay,
    beforeOpen: seedAlive,
    onLoad: (rt) => emitTool(rt, C_MSG, 'Run send_message', MSG_IN(CHILD)),
  })
  await checkOwner(t, CHILD, CSID, 2, {
    runner: runSkip,
    beforeOpen: seedAlive,
  })
  const noSub = PROVIDER_CAPABILITIES.filter((c) => c !== 'session.subsession')
  const noSubH = await checkOwner(t, CHILD, undefined, 1, {
    beforeOpen: seedAlive,
    capabilities: noSub,
  })
  deq(
    noSubH
      .tools()
      .filter((x) => x.callId === C_MSG)
      .map((x) => x.status),
    ['running', 'completed'],
  )
})
