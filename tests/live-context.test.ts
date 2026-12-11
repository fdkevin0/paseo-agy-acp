import assert from 'node:assert/strict'
import { appendFile, rm, writeFile } from 'node:fs/promises'
import { join } from 'node:path'
import { test, type TestContext as TCtx } from 'node:test'
import type {
  ProviderEvent as PEv,
  ProviderTimelineItem as PItem,
} from '@getpaseo/plugin/server/provider'
import type { SessionNotification } from '@agentclientprotocol/sdk/unstable'
import { TranscriptReader } from '../server/brain-store.ts'
import {
  ModelUsageObserver,
  openBrainTurn,
  settleBrainTurn,
  watchBrain,
} from '../server/brain.ts'
import {
  appendTranscript as app,
  checkpointStep as cpS,
  errorStep as errS,
  genericStep as gen,
  modelRow as mr,
  plannerStep as pln,
  systemStep as sys,
  userStep as usr,
  writeInbox as wrIb,
  writeTranscript as wr,
  type Row,
} from './brain-fixtures.ts'
import recWake from './fixtures/agy-1.5.12-wakeup.json' with { type: 'json' }
import {
  assertTurnStates as turnSt,
  CAN,
  compactionEvents as cps,
  createSessionHarness as mkH,
  defaultConfigOptions as defCfg,
  deferred,
  deq,
  END,
  eq,
  eventsOf,
  ScriptedTranscriptReader,
  sequenceDouble as seqD,
  type FakeAcpHandlers as AcpH,
  type FakeAcpRuntime as AcpRt,
} from './helpers.ts'

type Upd = SessionNotification['update']
type PRes = Awaited<ReturnType<AcpRt['transport']['rpc']['prompt']>>
type RecUpd = (typeof recWake.wakeup.updates)[number]
type MgrO = NonNullable<
  NonNullable<Parameters<typeof mkH>[1]>['managerOptions']
>
type H = Awaited<ReturnType<typeof mkH>>
type LiveH = Awaited<ReturnType<typeof setup>>
type Rec = Record<string, unknown>
type Hook = () => Promise<void> | void
type SetupO = {
  acp?: AcpH
  r?: TestReader
  rAt?: number
  pollMs?: number
  bgMs?: number
  hasBg?: MgrO['hasActiveBackgroundWork']
}

const cp = (s: number, content = 'summary'): Row =>
  cpS(s, { content, input_tokens: 999999 })
const sysM = (s: number, b: string): Row => ({
  step_index: s,
  type: 'SYSTEM_MESSAGE',
  content: `<SYSTEM_MESSAGE>\n${b}\n</SYSTEM_MESSAGE>`,
})
const bgRun = (s: number, id = 'tracked') =>
  gen(s, `Tool is running as a background task with task id: ${id}`, 'RUNNING')
const bgFin = (s: number, id = 'tracked', out = 'ok') =>
  sys(s, id, `Task id "${id}" finished with result:\n${out}`)
const emitT = (rt: AcpRt, toolCallId: string, title: string, ex: Rec = {}) =>
  rt.emitUpdate({
    sessionUpdate: 'tool_call',
    toolCallId,
    title,
    status: 'in_progress',
    ...ex,
  } as Upd)
const uUp = (h: H, used: number, size: number) =>
  h.acp.current.emitUpdate({ sessionUpdate: 'usage_update', used, size })
const lastT = (h: H, id: string) => h.tools().findLast((x) => x.callId === id)
const tIds = (h: H) => [...new Set(h.tools().map((x) => x.callId))]
const uUsed = (h: H, sid?: string) => h.latestUsage(sid).contextWindowUsedTokens
const uMax = (h: H) => h.latestUsage().contextWindowMaxTokens
const uIn = (h: H) => h.latestUsage().inputTokens
const uCnt = (h: H) => h.eventsOf('session.usage').length
const uAll = (h: H) => {
  const u = h.latestUsage()
  return [
    u.contextWindowUsedTokens,
    u.inputTokens,
    u.cachedInputTokens,
    u.outputTokens,
  ]
}
const failMsg = (h: H) => {
  const ft = h.eventsOf('session.turn').at(-1)
  assert.ok(ft?.state === 'failed')
  return ft.error?.message ?? ''
}
const waitPerm = async (h: H) => {
  const pm = await h.waitForEvent((e) => e.type === 'session.permission')
  assert.ok(pm.type === 'session.permission')
  return pm.request
}
const waitPermKind = async (h: H, kind: 'tool' | 'question') => {
  const req = await waitPerm(h)
  eq(req.kind, kind)
  return req.id
}
const pCnt = (h: H) => h.acp.calls.filter((c) => c.method === 'prompt').length
const ansQ = (h: H, id: string) =>
  h.respondPermission(id, {
    behavior: 'allow',
    updatedInput: { answers: { 'Question 1': 'one' } },
  })
const denyP = (h: H, id: string) =>
  h.respondPermission(id, { behavior: 'deny' })
const bill = (i: number, o: number, cr?: number) => ({
  inputTokens: i,
  outputTokens: o,
  ...(cr !== undefined ? { cachedReadTokens: cr } : {}),
  totalTokens: i + o + (cr ?? 0),
})
const mDet = (h: H, id: string, re: RegExp) =>
  assert.match(JSON.stringify(lastT(h, id)?.detail), re)
const obs = (
  u: ModelUsageObserver,
  rows: Row[],
  reset: boolean,
  snap?: number[],
) =>
  u.observe({
    rows,
    reset,
    ...(snap ? { snapshotStepIndices: new Set(snap) } : {}),
  })
const canPrompt = async (h: LiveH) => {
  h.acp.handlers.prompt = async () => CAN
  await h.prompt('c')
}
const sendU = async (rt: AcpRt, sid: string, list: readonly unknown[]) => {
  for (const u of list) await rt.emitUpdate(u as Upd, sid)
}
const pR = (s: number, cr: number, i: number, o: number, ex: Rec = {}) =>
  pln(s, { cacheReadTokens: cr, inputTokens: i, outputTokens: o, ...ex })
const tc1 = (id: string, name: string, args: unknown, content?: string) => ({
  ...(content ? { content } : {}),
  toolCalls: [{ id, name, args }],
})

class TestReader extends TranscriptReader {
  private idx = 0
  private waiters: Array<() => void> = []
  private nextFault?: Error
  alwaysFault?: Error
  onReset?: (rows: Rec[]) => void
  before: readonly Hook[]
  after: readonly (() => void)[]
  constructor(b: readonly Hook[] = [], a: readonly (() => void)[] = []) {
    super()
    this.before = b
    this.after = a
  }
  injectOnce = (err: Error) => void (this.nextFault = err)
  waitRead = () => new Promise<void>((r) => this.waiters.push(r))
  sync = async () => (await this.waitRead(), await this.waitRead())
  arm(b: readonly Hook[], a: readonly (() => void)[] = []) {
    this.idx = 0
    this.before = b
    this.after = a
  }
  override async read(root: string, nativeId: string) {
    const i = this.idx++
    await this.before[i]?.()
    try {
      const err = this.nextFault ?? this.alwaysFault
      this.nextFault = undefined
      if (err) throw err
      const res = await super.read(root, nativeId)
      if (res.reset) this.onReset?.(res.rows)
      return res
    } finally {
      this.after[i]?.()
      this.waiters.splice(0).forEach((w) => w())
    }
  }
}

async function setup(t: TCtx, o: SetupO = {}) {
  const r = o.r ?? new TestReader()
  let n = 0
  const h = await mkH(t, {
    prefix: 'agy-live-',
    capabilities: ['prompt.message', 'permission'],
    acp: o.acp,
    managerOptions: {
      observationPollIntervalMs: o.pollMs ?? 5,
      backgroundProbeTimeoutMs: o.bgMs,
      hasActiveBackgroundWork: o.hasBg,
      createTranscriptReader: () =>
        n++ === (o.rAt ?? 0) ? r : new TranscriptReader(),
    },
  })
  const { nativeId } = await h.open()
  const path = join(
    h.brainRoot,
    nativeId,
    '.system_generated/logs/transcript_full.jsonl',
  )
  const write = (rows: readonly Row[], partial?: string) =>
    wr(h.brainRoot, nativeId, rows, { partial })
  const append = (rows: readonly Row[]) => app(h.brainRoot, nativeId, rows)
  const ws = async (rows: readonly Row[], partial?: string) => (
    await write(rows, partial),
    await r.sync()
  )
  const as = async (rows: readonly Row[]) => (
    await append(rows),
    await r.sync()
  )
  const hold = async (onCancel?: () => Promise<PRes> | PRes) => {
    const [ent, done] = [deferred<void>(), deferred<PRes>()]
    h.acp.handlers.prompt = async () => (ent.resolve(), done.promise)
    if (onCancel)
      h.acp.handlers.cancel = () =>
        void Promise.resolve(onCancel()).then(done.resolve, done.reject)
    const running = h.prompt('work')
    await ent.promise
    return { running, done }
  }
  const seedBill = async (i: number, oTok: number) => {
    h.acp.handlers.prompt = async () => ({ ...END, usage: bill(i, oTok) })
    await h.prompt('seed')
  }
  return { ...h, r, nativeId, path, write, append, ws, as, hold, seedBill }
}

async function mkHeld(
  t: TCtx,
  o?: SetupO,
  onCancel?: () => Promise<PRes> | PRes,
) {
  const h = await setup(t, o)
  return { h, held: await h.hold(onCancel) }
}

async function recRun(
  t: TCtx,
  after: (root: string, sid: string, rt: AcpRt) => Promise<void>,
  o: { reader?: TestReader; next?: AcpH['prompt'] } = {},
) {
  let root = ''
  const first: NonNullable<AcpH['prompt']> = async (p, rt) => {
    await wr(root, p.sessionId, recWake.foreground.rows)
    await sendU(rt, p.sessionId, recWake.foreground.updates)
    setImmediate(() => void after(root, p.sessionId, rt))
    return recWake.foreground.response as PRes
  }
  const prompt = o.next ? seqD([first, o.next]) : first
  const h = await setup(t, { pollMs: 1, r: o.reader, acp: { prompt } })
  root = h.brainRoot
  return { h, running: h.prompt('wakeup') }
}

async function wakeQ(
  t: TCtx,
  o: {
    onAccept?: (root: string, sid: string, rt: AcpRt, q: Rec) => Promise<void>
    reader?: TestReader
    next?: AcpH['prompt']
  } = {},
) {
  const onAccept =
    o.onAccept ??
    (async (root, sid, rt) => {
      await app(root, sid, recWake.answer.rows)
      await sendU(rt, sid, recWake.answer.updates)
    })
  const { h, running } = await recRun(
    t,
    async (root, sid, rt) => {
      await app(root, sid, recWake.wakeup.rows)
      await sendU(rt, sid, recWake.wakeup.updates)
      const q = { ...recWake.wakeup.question, sessionId: sid }
      const ans = await rt.requestElicitation(q)
      if (ans.action !== 'accept') return
      await onAccept(root, sid, rt, q)
    },
    o,
  )
  return { h, running, qId: await waitPermKind(h, 'question') }
}

async function runDenyWake(t: TCtx) {
  const { h, running } = await recRun(t, async (root, sid, rt) => {
    const [m, rds, , beta] = recWake.wakeup.rows
    const bad = { name: 'read_file', args: { Path: '/fixture/invalid' } }
    await app(root, sid, [m, { ...rds, tool_calls: [bad, ...rds.tool_calls!] }])
    const pick = (u: RecUpd) =>
      u.sessionUpdate === 'agent_thought_chunk' ||
      (u.sessionUpdate === 'tool_call' &&
        (u.toolCallId === 'call_2' || u.toolCallId === 'call_3'))
    await sendU(rt, sid, recWake.wakeup.updates.filter(pick).slice(0, 3))
    const dec = await rt.requestPermission({
      toolCall: {
        toolCallId: 'call_2',
        title: 'Run read_file',
        rawInput: { Path: '/fixture/a.txt' },
      },
      options: [
        { optionId: 'a', name: 'A', kind: 'allow_once' },
        { optionId: 'r', name: 'R', kind: 'reject_once' },
      ],
    })
    eq(dec.outcome.outcome, 'selected')
    await rt.emitUpdate({
      sessionUpdate: 'tool_call_update',
      toolCallId: 'call_2',
      status: 'failed',
    })
    const ch = (text: string) => ({
      sessionUpdate: 'agent_message_chunk',
      content: { type: 'text', text },
    })
    await sendU(rt, sid, ['\n', '\nWakeup ', 'finished.'].map(ch))
    const fin = pln(9, {
      content: 'Wakeup finished.',
      inputTokens: 40,
      outputTokens: 1,
    })
    await app(root, sid, [
      gen(6, undefined, 'INVALID'),
      gen(7, 'denied', 'ERROR'),
      { ...beta, step_index: 8 },
      fin,
    ])
  })
  const id = await waitPermKind(h, 'tool')
  await h.respondPermission(id, { behavior: 'deny', selectedActionId: 'r' })
  await running
  return h
}

async function runDelayedWake(t: TCtx) {
  const rel = deferred<void>()
  const isRd = (u: RecUpd) =>
    u.sessionUpdate === 'tool_call_update' &&
    (u.toolCallId === 'call_2' || u.toolCallId === 'call_3')
  const { h, running } = await recRun(t, async (root, sid, rt) => {
    await sendU(
      rt,
      sid,
      recWake.wakeup.updates.filter((u) => !isRd(u)),
    )
    const el = rt.requestElicitation({
      ...recWake.wakeup.question,
      sessionId: sid,
    })
    await rel.promise
    await sendU(rt, sid, recWake.wakeup.updates.filter(isRd))
    if ((await el).action !== 'accept') return
    await app(root, sid, recWake.answer.rows)
    await sendU(rt, sid, recWake.answer.updates)
  })
  const has = (st: string) =>
    lastT(h, 'call_2')?.status === st && lastT(h, 'call_3')?.status === st
  await h.waitCondition(
    () => h.eventsOf('session.permission').length === 1 && has('running'),
  )
  await h.append(recWake.wakeup.rows)
  await h.waitCondition(() => has('completed'))
  mDet(h, 'call_2', /alpha/)
  mDet(h, 'call_3', /beta/)
  const before = h.tools().length
  rel.resolve()
  await h.waitCondition(() => h.tools().length >= before + 2)
  mDet(h, 'call_2', /alpha/)
  mDet(h, 'call_3', /beta/)
  await ansQ(h, h.eventsOf('session.permission')[0].request.id)
  await running
  return h
}

type FaultAct = (h: LiveH, id: string) => Promise<unknown>
type TurnEnd = 'completed' | 'failed' | 'canceled'

async function faultRun(
  t: TCtx,
  inject: (r: TestReader, err: Error) => void,
  drive: (
    h: LiveH,
    qId: string,
    aft: ReturnType<typeof deferred<void>>,
  ) => Promise<unknown>,
  exp: TurnEnd,
) {
  const [rdy, cfg, trig, aft] = Array.from({ length: 4 }, () => deferred())
  const reader = new TestReader()
  const { h, running, qId } = await wakeQ(t, { reader })
  reader.arm(
    [async () => (rdy.resolve(), await cfg.promise), () => aft.promise],
    [() => trig.resolve()],
  )
  await rdy.promise
  const err = Object.assign(new Error('recorded question reader unavailable'), {
    code: 'EBUSY',
  })
  inject(reader, err)
  cfg.resolve()
  await trig.promise
  await drive(h, qId, aft)
  await running
  turnSt(h.events, [exp])
  return h
}
const faultOnceQ = (t: TCtx, act: FaultAct, exp: TurnEnd) =>
  faultRun(
    t,
    (r, e) => r.injectOnce(e),
    async (h, qId, aft) => (
      turnSt(h.events, []),
      aft.resolve(),
      await act(h, qId)
    ),
    exp,
  )
const faultAlwaysQ = (t: TCtx, act: FaultAct, exp: TurnEnd) =>
  faultRun(
    t,
    (r, e) => void (r.alwaysFault = e),
    async (h, qId, aft) => (await act(h, qId), aft.resolve()),
    exp,
  )

async function chkPrefix(
  t: TCtx,
  onCancel: () => Promise<PRes>,
  expInp = 1000,
) {
  const [loc, ent] = [deferred<void>(), deferred<void>()]
  const h = await setup(t, {
    bgMs: 2000,
    hasBg: async () => (ent.resolve(), await loc.promise, false),
  })
  await h.seedBill(1000, 100)
  const held = await h.hold(onCancel)
  const intr = h.interrupt()
  await ent.promise
  await h.write([usr(1), mr(2, 70207), cp(3)], '{"step_index":4')
  turnSt(h.events, ['completed'])
  loc.resolve()
  await Promise.all([held.running, intr])
  deq([uUsed(h), uIn(h), cps(h.events).length], [70208, expInp, 1])
  await h.write([])
  const uB = uCnt(h)
  await canPrompt(h)
  eq(uCnt(h), uB)
  turnSt(h.events, ['completed', 'canceled', 'canceled'])
}

async function chkTail(t: TCtx, mut: (p: string) => Promise<void>) {
  const { h, held } = await mkHeld(t)
  await h.ws([usr(1), mr(4, 80)])
  await mut(h.path)
  held.done.resolve(CAN)
  await held.running
  eq(uUsed(h), 81)
  turnSt(h.events, ['canceled'])
}

async function runNoLf(
  t: TCtx,
  rows: readonly Row[],
  tailStep: number,
  res: PRes,
  beforeWrite?: (h: LiveH) => Promise<void>,
) {
  const { h, held } = await mkHeld(t)
  await beforeWrite?.(h)
  await h.ws(rows)
  await appendFile(
    h.path,
    JSON.stringify(
      pln(tailStep, { inputTokens: 70, outputTokens: 3, content: 'withheld' }),
    ),
  )
  held.done.resolve(res)
  await held.running
  return h
}

test('held silent foreground, raw handoff identity wait, cancel/throw interrupt prefix, close, and ModelUsageObserver', async (t) => {
  const h = await setup(t, { rAt: 1 })
  await h.seedBill(1000, 100)
  const held = await h.hold()
  await h.r.sync()
  turnSt(h.events, ['completed'])
  await h.ws([usr(1), mr(2, 100), cp(3)])
  deq([uUsed(h), uIn(h), cps(h.events).length], [101, 1000, 1])
  deq(h.assistantTexts(), [])
  await h.ws([usr(1), mr(2, 200), cp(3, 'diff')])
  eq(uUsed(h), 201)
  const uC = uCnt(h)
  await h.r.sync()
  deq([uCnt(h), cps(h.events).length], [uC, 1])
  held.done.resolve({ ...END, usage: bill(5000, 50) })
  await held.running
  turnSt(h.events, ['completed', 'completed'])
  deq([uIn(h), cps(h.events).length], [5000, 1])

  const { h: h2, held: held2 } = await mkHeld(t)
  const qA = { questions: [{ question: 'same', options: ['A', 'B'] }] }
  const q1 = { type: 'string', description: 'same', enum: ['A', 'B'] }
  const req = {
    sessionId: h2.nativeId,
    message: 'same',
    requestedSchema: { type: 'object', properties: { q1 }, required: ['q1'] },
  }
  const el = h2.acp.current.requestElicitation(req)
  const pmId = (await waitPerm(h2)).id
  await h2.respondPermission(pmId, {
    behavior: 'allow',
    updatedInput: { answers: { same: 'A' } },
  })
  await el
  const tcs = [
    { name: 'run_command', args: { CommandLine: 'ok' } },
    { name: 'ask_question', args: qA },
  ]
  await h2.ws([
    usr(1),
    pln(2, { toolCalls: tcs }),
    gen(3, 'ok'),
    gen(4, 'A'),
    mr(5, 20, ''),
  ])
  deq(h2.tools(), [])
  await emitT(h2.acp.current, 'nat-cmd', 'tool')
  await emitT(h2.acp.current, 'nat-q', 'tool')
  held2.done.resolve(END)
  await held2.running
  deq(new Set(tIds(h2)), new Set(['nat-cmd', 'nat-q']))
  eq(
    h2.tools().some((x) => x.callId.startsWith('tool-')),
    false,
  )

  await chkPrefix(
    t,
    async () => ({ ...CAN, usage: bill(600_000, 4405) }),
    600_000,
  )
  await chkPrefix(t, async () => {
    throw new Error('cancelled')
  })

  const { h: h3, held: held3 } = await mkHeld(t)
  await h3.write([usr(1), mr(2, 100)])
  await h3.close()
  await held3.running
  const c3 = h3.events.length
  held3.done.resolve(END)
  eq(h3.events.length, c3)
  turnSt(h3.events, ['canceled'])

  const loc = deferred<void>()
  const { h: h4, held: held4 } = await mkHeld(t, {
    hasBg: async () => (await loc.promise, false),
  })
  const intr = h4.interrupt()
  await h4.close()
  await held4.running
  turnSt(h4.events, ['canceled'])
  const nonReq = () =>
    h4.events.filter((e) => e.type !== 'request.completed').length
  const c4 = nonReq()
  loc.resolve()
  await intr
  eq(nonReq(), c4)

  const o1: number[] = []
  const u1 = new ModelUsageObserver(
    9,
    (s) => void o1.push(s.inputTokens + s.outputTokens),
  )
  obs(u1, [mr(100, 100)], true, [9, 100])
  obs(u1, [], true)
  obs(u1, [mr(12, 12)], false)
  deq(o1, [101])
  obs(u1, [], false, [9, 12])
  deq(o1, [101, 13])
  obs(u1, [{ ...mr(12, 12), output_tokens: 2 }], false)
  deq(o1, [101, 13, 14])

  const u2 = new ModelUsageObserver(0, () => false)
  obs(u2, [mr(10, 90000)], true, [10])
  obs(u2, [mr(2, 5000)], true)
  eq(u2.latest?.inputTokens, 90000)
  obs(u2, [], false, [2])
  eq(u2.latest?.inputTokens, 5000)

  const pubs: number[] = []
  const u3 = new ModelUsageObserver(0, (u) => (pubs.push(u.inputTokens), true))
  obs(u3, [usr(1), mr(2, 50000)], true, [1, 2])
  obs(u3, [usr(1)], true, [1])
  deq([u3.latest, pubs], [undefined, [50000]])
  obs(u3, [mr(3, 50000)], false)
  deq(pubs, [50000, 50000])
})

test('wakeup rewrite billing, recorded wakeup denial/streaming/delayed reads, reader faults, and wakeup cancel/repeat', async (t) => {
  const rews: Rec[][] = []
  const { h: hW, held: heldW } = await mkHeld(t, { pollMs: 1 })
  hW.r.onReset = (r) => rews.push(r)
  await uUp(hW, 1234, 128000)
  const fgRows: Row[] = [
    usr(20),
    mr(21, 15000, 'fg'),
    pln(22, tc1('bg', 'run_command', {})),
    bgRun(23),
    mr(24, 15000, 'wait'),
  ]
  await hW.ws(fgRows)
  eq(uUsed(hW), 1234)
  heldW.done.resolve({ ...END, usage: bill(15000, 1) })
  await hW.r.sync()
  const wake: Row[] = [
    bgFin(25),
    mr(26, 90000, 'w1'),
    pln(27, { status: 'RUNNING', thinking: '...' }),
  ]
  await hW.append(wake)
  await hW.waitCondition(() => uUsed(hW) === 90001)
  deq([uUsed(hW), uMax(hW)], [90001, 128000])
  await hW.write([...fgRows, wake[0], wake[1], mr(27, 40000, 'wFinal')])
  await heldW.running
  deq([uUsed(hW), uMax(hW), uIn(hW)], [40001, 128000, 145000])
  assert.ok(rews.some((rs) => rs.some((r) => r.content === 'wFinal')))
  hW.acp.handlers.prompt = async () => (
    await hW.append([usr(28, 'n'), mr(29, 20000, 'r')]),
    { ...END, usage: bill(20000, 3) }
  )
  await hW.prompt('next')
  eq(uIn(hW), 20000)

  const hD = await runDenyWake(t)
  turnSt(hD.events, ['completed'])
  eq(hD.assistantTexts().at(-1), '\n\nWakeup finished.')
  deq(tIds(hD), ['call_1', 'call_2', 'call_3'])
  const f2Fail = hD
    .tools()
    .some((x) => x.callId === 'call_2' && x.status === 'failed')
  deq([lastT(hD, 'call_2')?.status, f2Fail], ['canceled', false])
  deq([uIn(hD), uUsed(hD)], [29488, 41])
  mDet(hD, 'call_3', /beta/)

  const nextP: NonNullable<AcpH['prompt']> = async (p, rt) => {
    await app(rec.h.brainRoot, p.sessionId, recWake.next.rows)
    await sendU(rt, p.sessionId, recWake.next.updates)
    return recWake.next.response as PRes
  }
  const rec = await wakeQ(t, { next: nextP })
  await ansQ(rec.h, rec.qId)
  await rec.running
  turnSt(rec.h.events, ['completed'])
  deq(rec.h.assistantTexts(), ['started', '\n\nfinal: one'])
  deq(tIds(rec.h), ['call_1', 'call_2', 'call_3', 'call_4'])
  eq(uIn(rec.h), 34262)
  mDet(rec.h, 'call_2', /alpha/)
  mDet(rec.h, 'call_3', /beta/)
  await rec.h.prompt('next')
  turnSt(rec.h.events, ['completed', 'completed'])
  deq([uIn(rec.h), pCnt(rec.h)], [2156, 2])

  const hDel = await runDelayedWake(t)
  eq(hDel.assistantTexts().includes('\n\nfinal: one'), true)
  turnSt(hDel.events, ['completed'])

  await faultOnceQ(t, ansQ, 'completed')
  const f2 = await faultAlwaysQ(t, ansQ, 'failed')
  assert.match(failMsg(f2), /recorded question reader unavailable/)
  await faultAlwaysQ(t, denyP, 'canceled')
  await faultAlwaysQ(t, (h) => h.interrupt(), 'canceled')
  await faultAlwaysQ(t, (h) => h.close(), 'canceled')

  const s1 = await wakeQ(t)
  await denyP(s1.h, s1.qId)
  await s1.running
  turnSt(s1.h.events, ['canceled'])
  deq(
    [s1.h.acp.runtimes.length, pCnt(s1.h), lastT(s1.h, 'call_4')?.status],
    [1, 1, 'canceled'],
  )

  const s2 = await wakeQ(t)
  await s2.h.interrupt()
  await s2.running
  turnSt(s2.h.events, ['canceled'])
  deq([s2.h.acp.runtimes.length, pCnt(s2.h)], [1, 1])

  const s3 = await wakeQ(t, {
    onAccept: async (_r, _s, rt, q) => {
      await rt.requestElicitation({ ...q, toolCallId: 'call_5' })
    },
  })
  await ansQ(s3.h, s3.qId)
  await s3.h.waitCondition(
    () => s3.h.eventsOf('session.permission').length === 2,
  )
  const [pA, pB] = s3.h.eventsOf('session.permission')
  assert.notEqual(pB.request.id, pA.request.id)
  await s3.h.close()
  await s3.running
  turnSt(s3.h.events, ['canceled'])
})

test('post-cancel writes, child usage isolation, lower-step rewrites, runtime replacement, and final drains', async (t) => {
  const { h: h1, held: held1 } = await mkHeld(t, undefined, async () => CAN)
  await h1.ws([usr(1), mr(2, 10)])
  await h1.interrupt()
  await held1.running
  const evC = h1.events.length
  await h1.append([mr(3, 100), cp(4)])
  eq(h1.events.length, evC)
  const uC1 = uCnt(h1)
  await canPrompt(h1)
  eq(uCnt(h1), uC1)
  await h1.closeSession('s')
  const persistence = { version: 1 as const, data: { sessionId: h1.nativeId } }
  await h1.open({ sessionId: 'r', requestId: 'r', persistence })
  deq([uUsed(h1, 'r'), cps(h1.events).length], [101, 0])

  const { h: h2, held: held2 } = await mkHeld(t)
  await h2.ws([usr(1), mr(2, 10)])
  const cid = '22222222-2222-4222-8222-222222222222'
  await wr(h2.brainRoot, cid, [mr(1, 100, 'c')])
  const cEvs: PEv[] = []
  const w = watchBrain(h2.brainRoot, cid, 'child', (e) => cEvs.push(e), 60_000)
  t.after(() => w())
  await w.ready
  eq(w.isRunning(), false)
  await wr(h2.brainRoot, cid, [mr(1, 200, 'c'), cp(2)], {
    partial: '{"step_index":3',
  })
  await w.cancel()
  deq(eventsOf(cEvs, 'session.usage').at(-1)?.usage, {
    contextWindowUsedTokens: 201,
  })
  deq([cps(cEvs).length, uUsed(h2), cps(h2.events).length], [1, 11, 0])
  turnSt(cEvs, ['started', 'completed'], 'child', true)
  held2.done.resolve(END)
  await held2.running

  const { h: h3, held: held3 } = await mkHeld(t)
  await h3.ws([usr(1), mr(100, 100)])
  eq(uUsed(h3), 101)
  await h3.ws([])
  await h3.ws([usr(1), mr(12, 12)], '{"step_index":13')
  eq(uUsed(h3), 101)
  await appendFile(h3.path, ',"type":"CHECKPOINT","status":"DONE"}\n')
  await h3.r.sync()
  eq(uUsed(h3), 13)
  held3.done.resolve(END)
  await held3.running
  h3.acp.handlers.prompt = async () => (
    await h3.write([usr(14), mr(15, 23)]),
    END
  )
  await h3.prompt('next')
  eq(uUsed(h3), 24)
  turnSt(h3.events, ['completed', 'completed'])

  const old = Array.from({ length: 2000 }, (_, i) => mr(i, i + 1, 'old'))
  await h3.write([...old, usr(2000), mr(2001, 5)])
  const rds: number[] = []
  const fg = openBrainTurn({
    root: h3.brainRoot,
    nativeId: h3.nativeId,
    sessionId: 's',
    minStepIndex: 1999,
    pollIntervalMs: 60_000,
    isCurrent: () => true,
    onUsage: (u) => void rds.push(u.inputTokens),
    onItem: () => {},
  })
  t.after(() => fg.stop())
  await fg.poll()
  deq(rds, [5])

  const [ent, rel] = [deferred<void>(), deferred<void>()]
  const rRep = new TestReader([
    () => {},
    async () => (ent.resolve(), await rel.promise),
  ])
  const hRep = await setup(t, { pollMs: 1, hasBg: async () => true, r: rRep })
  await hRep.write([usr(1), mr(2, 100), cp(3)])
  const heldRep = await hRep.hold(async () => CAN)
  await ent.promise
  await hRep.interrupt()
  eq(hRep.acp.runtimes.length, 2)
  const cntR = () => uCnt(hRep) + cps(hRep.events).length
  const bR = cntR()
  rel.resolve()
  await heldRep.running
  eq(cntR(), bR)
  await canPrompt(hRep)
  turnSt(hRep.events, ['canceled', 'canceled'])

  const { h: hErr, held: heldErr } = await mkHeld(t)
  await hErr.write([usr(1), mr(2, 90), cp(3)], '{"step_index":4')
  heldErr.done.reject(new Error('specific native failure'))
  await heldErr.running
  turnSt(hErr.events, ['failed'])
  deq(
    [failMsg(hErr), uUsed(hErr), cps(hErr.events).length],
    ['specific native failure', 91, 1],
  )

  const { h: hBio, held: heldBio } = await mkHeld(t)
  hBio.r.injectOnce(
    Object.assign(new Error('temporary I/O'), { code: 'EBUSY' }),
  )
  await hBio.r.sync()
  await hBio.ws([usr(1), errS(2, 'actual native model failure')])
  heldBio.done.resolve(END)
  await heldBio.running
  turnSt(hBio.events, ['failed'])
  assert.match(failMsg(hBio), /actual native model failure/)

  const hD2 = await runNoLf(t, [usr(1), mr(2, 10), cp(3)], 4, END)
  deq([uUsed(hD2), hD2.assistantTexts().includes('withheld')], [73, false])
  const hD3 = await runNoLf(t, [usr(20), mr(21, 10), cp(22)], 23, CAN, (h) =>
    uUp(h, 1234, 128000),
  )
  deq([uUsed(hD3), uMax(hD3)], [1234, 128000])

  await chkTail(t, (p) => writeFile(p, JSON.stringify(mr(2, 10))))
  await chkTail(t, (p) => rm(p))
  await chkTail(t, (p) =>
    appendFile(p, JSON.stringify(gen(6, undefined, 'CANCELED'))),
  )
})

test('Orchestrator planexecute intra-turn handoffs, historical message deltas, usage deletion, and checkpoint reconciliation', async (t) => {
  const cfg = () =>
    defCfg({ models: [['gemini-pro-orchestrator', 'Orchestrator (Carbon)']] })
  const { h, held } = await mkHeld(t, {
    pollMs: 1,
    acp: { configOptions: cfg },
  })
  const qA = { questions: [{ question: 'Deploy?', options: ['S', 'P'] }] }
  const plan = { plan: '## Plan\n1. Run' }
  const cmdA = { CommandLine: 'npm test' }
  const rt = h.acp.current
  await emitT(rt, 'acp-ask', 'ask_question', {
    status: 'completed',
    rawInput: qA,
    rawOutput: 'S',
  })
  await emitT(rt, 'acp-exit', 'Run contrib:exit_plan_mode', {
    kind: 'other',
    status: 'completed',
    rawInput: plan,
    rawOutput: 'OK',
  })
  await emitT(rt, 'acp-cmd', 'run_command', { rawInput: cmdA })

  await h.ws([
    usr(1),
    pR(2, 40_000, 2_000, 300, tc1('acp-ask', 'ask_question', qA)),
    gen(3, 'S'),
    pR(4, 42_000, 3_000, 800, tc1('acp-exit', 'contrib:exit_plan_mode', plan)),
    gen(5, 'OK'),
  ])
  eq(uUsed(h), 45_800)

  await h.as([
    sysM(6, 'Plan mode is off: this turn runs on the execution model.'),
    pR(7, 0, 46_200, 1_100, tc1('acp-cmd', 'run_command', cmdA, 'Start')),
    bgRun(8),
    pR(9, 47_300, 400, 100, { content: 'Wait' }),
  ])
  eq(uUsed(h), 47_800)

  held.done.resolve({ ...END, usage: bill(51_600, 2_300, 129_300) })
  await h.r.sync()
  turnSt(h.events, [])
  deq(h.assistantTexts(), [])

  await h.append([
    bgFin(10, 'tracked', 'green'),
    sysM(11, '[plan review due] Return to plan mode.'),
    pR(12, 47_800, 500, 200, tc1('w-enter', 'contrib:enter_plan_mode', {})),
    gen(13, 'Entered'),
    sysM(
      14,
      '[plan review] Plan mode is on: this turn runs on the planning model.',
    ),
    pR(15, 0, 48_900, 600, { content: 'Done.' }),
  ])
  await held.running
  turnSt(h.events, ['completed'])
  deq(uAll(h), [49_500, 101_000, 177_100, 3_100])

  h.acp.handlers.prompt = async () => {
    await h.append([usr(16), pR(17, 49_500, 1_200, 300, { content: 'Ready.' })])
    return { ...END, usage: bill(1_200, 300, 49_500) }
  }
  await h.prompt('turn2')
  turnSt(h.events, ['completed', 'completed'])
  deq(uAll(h), [51_000, 1_200, 49_500, 300])

  const hM = await mkH(t, { prefix: 'agy-hm-' })
  const nid = '44444444-4444-4444-8444-444444444444'
  await wrIb(hM.brainRoot, nid, {
    id: 'm1',
    sender: 'sub-1',
    content: 'done',
    read: true,
  })
  await wr(hM.brainRoot, nid, [usr(1, 't1')])
  const [p1, aD] = [deferred<void>(), deferred<void>()]
  const rStl = new TestReader([
    () => {},
    async () => (p1.resolve(), await aD.promise),
  ])
  const stl = settleBrainTurn(hM.brainRoot, nid, 's', () => {}, {
    reader: rStl,
    pollIntervalMs: 1,
    minStepIndex: 3,
    transcriptGraceMs: 2000,
    stallTimeoutMs: 1000,
  })
  await p1.promise
  await app(hM.brainRoot, nid, [
    sys(2, 'sub-1', 'done'),
    mr(3, 100, 'd1'),
    usr(4, 't2'),
    mr(5, 200, 'd2'),
  ])
  aD.resolve()
  const res = await stl
  deq(
    [res.status, res.stalled, res.lastStepUsage?.inputTokens],
    ['completed', undefined, 200],
  )

  const hDel = await setup(t, { rAt: 1 })
  await hDel.seedBill(1000, 100)
  const heldDel = await hDel.hold(async () => CAN)
  await hDel.ws([usr(1), mr(2, 70)])
  await hDel.as([cp(3)])
  await hDel.ws([usr(1)])
  await hDel.interrupt()
  await heldDel.running
  const uD = hDel.latestUsage()
  deq(
    [cps(hDel.events).length, uUsed(hDel), uD.inputTokens, uD.outputTokens],
    [1, 71, 1000, 100],
  )

  const cpI: PItem[] = []
  const w = openBrainTurn({
    root: '',
    nativeId: '',
    sessionId: 's',
    minStepIndex: -1,
    pollIntervalMs: 60_000,
    reader: new ScriptedTranscriptReader([
      { rows: [cp(2)], reset: true, snapshotStepIndices: new Set([2]) },
      { rows: [], reset: true },
      { rows: [cp(2)], reset: false },
      { rows: [], reset: false, snapshotStepIndices: new Set([1]) },
      { rows: [cp(2)], reset: false },
    ]),
    isCurrent: () => true,
    onUsage: () => {},
    onItem: (item) => cpI.push(item),
  })
  t.after(() => w.stop())
  await w.poll()
  await w.poll()
  await w.poll()
  eq(cpI.length, 1)
  await w.poll()
  w.stop()
  await w.poll()
  await w.drain()
  eq(cpI.length, 2)
})
