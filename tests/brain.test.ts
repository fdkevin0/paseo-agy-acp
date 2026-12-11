import assert from 'node:assert/strict'
import { randomUUID as uid } from 'node:crypto'
import { EventEmitter, once } from 'node:events'
import * as fs from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { test, type TestContext } from 'node:test'
import { MessageChannel } from 'node:worker_threads'
import * as B from '../server/brain.ts'
import * as BS from '../server/brain-store.ts'
import { Timeline } from '../server/mapping.ts'
import { SubagentRegistry } from '../server/subagents.ts'
import type {
  ProviderEvent as Ev,
  ProviderTimelineItem as Item,
} from '@getpaseo/plugin/server/provider'
import * as F from './brain-fixtures.ts'
import * as H from './helpers.ts'

const { BrainNode } = B
const { StepDedupe, TranscriptReader } = BS
const { child: C, done, encode, errorStep: err, genericStep: gen } = F
const { grandchild: G, invoke: inv, message: msg, parent: P } = F
const { plannerStep: pln, report: rep, userStep: usr } = F
const T0 = 1_700_000_000_000
const R_ALL =
  '[Notice] All your subagents and background tasks have been stopped due to server restart.'
const R_BG =
  '[Notice] All your background tasks have been stopped due to server restart.'
const R_SHORT =
  '[Notice] All your subagents and background tasks have been stopped'
const ib0: BS.InboxState = {
  messages: [],
  readIds: new Set(),
  unconsumedHighPriority: [],
  consumedNonUserCount: 0,
  stepCallIds: new Map(),
}

type R = F.Row
type Rec = Record<string, unknown>
type ToolI = H.ToolCallTimelineItem
type SettleO = B.SettleBrainOptions & { obs?: ManualReader }
type Ep = Awaited<ReturnType<typeof B.captureRuntimeEpoch>>
type Col = ReturnType<typeof H.createEventCollector>
type TcSpec = readonly [string, string?, Rec?]
type TurnF = { sid?: string; turnId?: string; match?: RegExp; exact?: string }

const eq: typeof assert.equal = assert.equal
const deq: typeof assert.deepEqual = assert.deepEqual
const ok: typeof assert.ok = assert.ok
const ids = (n: number) => Array.from({ length: n }, uid)
const alive = <T>(p: Promise<T>): Promise<T> => {
  const { port1, port2 } = new MessageChannel()
  port1.on('message', () => {})
  return p.finally(() => (port1.close(), port2.close()))
}

class ManualReader extends TranscriptReader {
  private n = 0
  private w = false
  private end = false
  private g = H.deferred<void>()
  private a = H.deferred<void>()
  private fin = H.deferred<void>()
  override async read(root: string, id: string) {
    if (this.n++ > 0 && !this.end) {
      this.w = true
      this.a.resolve()
      await this.g.promise
    }
    return super.read(root, id)
  }
  async poll() {
    if (this.end) return
    if (!this.w) await Promise.race([this.a.promise, this.fin.promise])
    if (this.end) return
    this.w = false
    const rel = this.g
    ;[this.g, this.a] = [H.deferred(), H.deferred()]
    rel.resolve()
    await Promise.race([this.a.promise, this.fin.promise])
  }
  finish() {
    if (this.end) return
    this.end = true
    this.g.resolve()
    this.a.resolve()
    this.fin.resolve()
  }
}

type DelO = { id?: string; name?: string; body?: string; read?: boolean }
type WO = {
  poll?: number
  pAct?: () => boolean
  retryMs?: number
  reader?: BS.TranscriptReader
}
type RegEx = Partial<ConstructorParameters<typeof SubagentRegistry>[0]>

async function mkFix(t: TestContext) {
  const f = await F.fixture()
  t.after(() => f.close())
  const U = undefined
  const mkObs = () => {
    const [obs, abort] = [new ManualReader(), new AbortController()]
    t.after(() => (abort.abort(), obs.finish()))
    return { obs, abort }
  }
  const settle = (id: string, o: SettleO = {}, onI = (_: Item) => {}) => {
    const { obs, ...rest } = o
    if (obs)
      rest.signal?.addEventListener('abort', () => obs.finish(), { once: true })
    const pi = obs ? 1 : 5
    const opts = { pollIntervalMs: pi, ...rest, ...(obs && { reader: obs }) }
    const p = alive(B.settleBrainTurn(f.root, id, 'p', onI, opts))
    return obs ? p.finally(() => obs.finish()) : p
  }
  const start = (id: string, o: SettleO = {}) => {
    const { obs, abort } = mkObs()
    const [items, em] = [[] as Item[], new EventEmitter()]
    let [hi, doneF] = [-1, false]
    const onStep = (s: number) => ((hi = Math.max(hi, s)), em.emit(String(s)))
    const opts = { signal: abort.signal, obs, onStep, ...o }
    const onI = (i: Item) => items.push(i)
    const run = settle(id, opts, onI).then((r) => ((doneF = true), r))
    const wait = (s: number) => (hi >= s ? Promise.resolve() : once(em, `${s}`))
    const tickIdle = async (ms: number) => (
      t.mock.timers.tick(ms),
      await H.flushObs(obs),
      eq(doneF, false)
    )
    const waitIdle = async (s: number) => (
      await wait(s),
      await H.flushObs(obs),
      eq(doneF, false)
    )
    const isDone = () => doneF
    return { obs, abort, items, wait, run, tickIdle, waitIdle, isDone }
  }
  type ActO = Parameters<typeof B.hasActiveBackgroundWork>[2]
  const act = (id: string, o?: ActO) => B.hasActiveBackgroundWork(f.root, id, o)
  const actD = (id: string, ep?: Ep) =>
    act(id, { includeDaemons: true, ...(ep && { runtimeEpoch: ep }) })
  const sub = (p: string, c: string, s?: number, cid?: string) =>
    f.subagent(p, c, 'SUBAGENT_STATE_ALIVE', s, cid)
  const watchRaw = (...a: Parameters<typeof B.watchBrain>) => {
    const h = B.watchBrain(...a)
    t.after(() => h())
    return h
  }
  const del = (
    to: string,
    fr: string,
    s: number,
    cid: string,
    o: DelO = {},
  ) => {
    const [id, name] = [o.id ?? cid, o.name ?? 'send_message']
    const tool = { conversationId: fr, stepIndex: s, name, callId: cid }
    return f.deliver(to, fr, o.body ?? id, o.read ?? true, id, tool)
  }
  const delBg = (
    to: string,
    tid: string,
    s: number,
    cid: string,
    id: string,
    body: string,
  ) => del(to, tid, s, cid, { id, name: 'run_command', body })
  const watch = async (id: string, sid = 'child', o: WO = {}) => {
    const ev: Ev[] = []
    const push = (e: Ev) => ev.push(e)
    const { poll = 5, pAct, retryMs, reader } = o
    const h = watchRaw(f.root, id, sid, push, poll, pAct, U, retryMs, U, reader)
    await h.ready
    return { h, ev }
  }
  const settleIt = async (id: string, o: SettleO = {}) => {
    const items: Item[] = []
    return { ...(await settle(id, o, (i) => items.push(i))), items }
  }
  const stall = async (id: string, step: number, ms: number, o: SettleO) => {
    const s = start(id, o)
    await s.wait(step)
    t.mock.timers.tick(ms)
    await H.flushObs(s.obs)
    return { res: await s.run, items: s.items }
  }
  const reg = (emit: (e: Ev) => void, ex: RegEx = {}) => {
    const no = () => false
    const base = { sessionId: 'p', cwd: f.root, brainRoot: f.root, emit }
    const opts = {
      ...base,
      capabilities: ['session.subsession'],
      getNativeId: () => P,
      isParentTurnActive: () => true,
      isLoading: no,
      isUnavailable: no,
      ...ex,
    }
    const r = new SubagentRegistry(opts)
    t.after(() => r.closeAll())
    return r
  }
  const app = (id: string, rows: readonly R[]) =>
    F.appendTranscript(f.root, id, rows)
  const bound = (id: string, b: number) =>
    B.readTurnBoundaryBefore(f.root, id, b)
  const wire = async (p: string, c: string, s: number, cid: string, r: R[]) => (
    await sub(p, c, s, cid),
    await f.put(c, r)
  )
  const ex = { mkObs, settle, start, act, actD, sub, watchRaw, del, delBg }
  return { ...f, ...ex, app, bound, settleIt, stall, watch, wire, reg }
}

type Fix = Awaited<ReturnType<typeof mkFix>>
const tc = (s: number, name: string, id?: string, args: Rec = {}): R =>
  pln(s, { toolCalls: [{ ...(id ? { id } : {}), name, args }] })
const tcs = (s: number, list: readonly TcSpec[], content?: string): R => {
  const toolCalls = list.map(([name, id, args = {}]) => ({
    ...(id ? { id } : {}),
    name,
    args,
  }))
  return pln(s, { ...(content ? { content } : {}), toolCalls })
}
const runR = (s: number, content?: string): R =>
  pln(s, { status: 'RUNNING', ...(content ? { content } : {}) })
const doneU = (s: number, content: string, i: number, o: number, c = 0): R => {
  const cr = c ? { cacheReadTokens: c } : {}
  return pln(s, { content, inputTokens: i, outputTokens: o, ...cr })
}
const uTok = (i: number, o: number, c = 0) => ({
  inputTokens: i,
  cachedReadTokens: c,
  outputTokens: o,
})
const cmd = (s: number, id?: string, args: Rec = {}) =>
  tc(s, 'run_command', id, args)
const rd = (s: number, id?: string, Path = '/a.ts') =>
  tc(s, 'read_file', id, { Path })
const cron = (s: number, id: string, CronExpression: string, ex: Rec = {}) =>
  tc(s, 'schedule', id, { CronExpression, Prompt: 'p', ...ex })
const tmr = (s: number, id: string, TimerCondition: string, ex: Rec = {}) =>
  tc(s, 'schedule', id, { TimerCondition, Prompt: 'p', ...ex })
const qSpec = (id: string | undefined, q: string, opt = ['A', 'B']): TcSpec => [
  'ask_question',
  id,
  { questions: [{ question: q, options: opt }] },
]
const ask = (s: number, q: string, id?: string, opt = ['A', 'B']) =>
  tcs(s, [qSpec(id, q, opt)])
const bg = (s: number, tid: string): R =>
  gen(
    s,
    `Tool is running as a background task with task id: ${tid}\n`,
    'RUNNING',
  )
const bgRes = (tid: string, out: string, st = 'finished') =>
  `Task id "${tid}" ${st} with result:\n${out}`
const bgCmd = (
  s: number,
  id: string | undefined,
  tid: string,
  a?: Rec,
): R[] => [cmd(s, id, a), bg(s + 1, tid)]
const cronBg = (s: number, id: string, expr: string, tid: string, e?: Rec) => [
  cron(s, id, expr, e),
  bg(s + 1, tid),
]
const dCron = (s: number, id: string, tid: string, ex?: Rec) =>
  cronBg(s, id, '*/5 * * * *', tid, { IsDaemon: true, ...ex })
const sp2 = (t: string, s: number, id: string): R[] => [
  tc(s, 'invoke_subagent', id),
  gen(s + 1, JSON.stringify({ conversationId: t })),
]
const sd2 = (t: string, text: string, s: number, id: string): R[] => [
  tc(s, 'send_message', id, { Recipient: t, Message: text }),
  gen(s + 1, 'Message sent'),
]
const wake = (s: number, fr: string, b: string, out?: string): R[] => [
  msg(s, fr, b),
  out ? done(s + 1, out) : done(s + 1),
]
const cDone = (p: string): R[] => [msg(0, p, 'w'), done(1)]
const cRun = (p: string): R[] => [msg(0, p, 'w'), runR(1)]
const cErr = (p: string, txt: string): R[] => [msg(0, p, 'w'), err(1, txt)]
const cRep = (p: string, txt: string): R[] => [msg(0, p, 'w'), ...rep(p, txt)]
const sysM = (s: number, b: string): R => ({
  step_index: s,
  type: 'SYSTEM_MESSAGE',
  content: `<SYSTEM_MESSAGE>\n${b}\n</SYSTEM_MESSAGE>`,
})
const mLine = (n: number, s: string, c: string) =>
  `${n}. [Message] timestamp=2026-11-08T17:00:0${n}Z sender=${s} priority=MESSAGE_PRIORITY_HIGH content=${c}`
const INTR_TXT =
  'Error: The stream was interrupted. Please continue the task you were working on.'
const intr = (s: number, createdAt?: string): R =>
  err(s, INTR_TXT, { status: 'DONE', field: 'content', createdAt })
const oldIntr = (s: number, sec = 0) => intr(s, `2020-01-01T00:00:0${sec}Z`)
const sysWarn = (s: number, text: string): R =>
  err(s, text, { source: 'SYSTEM', status: 'DONE', field: 'error' })
type SnRow = readonly [string, string, unknown?, unknown?]
const snMap = (list: readonly SnRow[]) => {
  const m = new Map(
    list.map(([toolCallId, title, rawInput, rawOutput]) => [
      toolCallId,
      {
        toolCallId,
        title,
        ...(rawInput !== undefined && { rawInput }),
        ...(rawOutput !== undefined && { rawOutput }),
      },
    ]),
  )
  return (id: string) => m.get(id)
}
const acpO = (
  acpToolCallIds: string[],
  foregroundText: string,
  foregroundToolCallIds: string[],
  sn: readonly SnRow[],
  ex?: SettleO,
): SettleO => ({
  acpToolCallIds,
  foregroundText,
  foregroundToolCallIds,
  toolSnapshot: snMap(sn),
  ...ex,
})
const subItem = (
  name: 'invoke_subagent' | 'send_message',
  cid: string,
  id: string,
): ToolI => ({
  type: 'tool_call',
  id,
  callId: id,
  name,
  status: 'completed',
  error: null,
  detail: { type: 'sub_agent', childSessionId: cid, log: '' },
})
const subAlive = (conversationId: string, spawnStepIndex = 0) => ({
  conversationId,
  state: 'SUBAGENT_STATE_ALIVE',
  spawnStepIndex,
})
const compItem = (s: number, preTokens?: number) => ({
  type: 'compaction',
  id: `p:step:${s}:compaction`,
  status: 'completed',
  ...(preTokens !== undefined && { preTokens }),
})
const t12 = (a: string, b: string) => [
  'child:turn:1:started',
  `child:turn:1:${a}`,
  'child:turn:2:started',
  `child:turn:2:${b}`,
]
const projAll = (p: B.BrainNode, rows: readonly R[]) =>
  rows.flatMap((r) => p.project(r))
const ingAll = (n: B.BrainNode, rows: readonly R[]) => {
  for (const r of rows) n.ingest(r)
}
const matchT = (e: Ev, st: string, o?: TurnF) =>
  e.type === 'session.turn' &&
  e.state === st &&
  (!o?.sid || e.sessionId === o.sid) &&
  (!o?.turnId || e.turnId === o.turnId) &&
  (!o?.match || o.match.test(e.error?.message ?? '')) &&
  (!o?.exact || e.error?.message === o.exact)
const hasTurn = (ev: readonly Ev[], st: string, o?: TurnF) =>
  ev.some((e) => matchT(e, st, o))
const waitTurn = (col: Col, st: string, o?: TurnF) =>
  col.wait((e) => matchT(e, st, o))
const hasErr = (ev: readonly Ev[]) =>
  ev.some((e) => e.type === 'timeline.item' && e.item.type === 'error')
const hasType = (items: readonly Item[], type: Item['type']) =>
  items.some((i) => i.type === type)
const isTerm = (i: Item): i is ToolI =>
  i.type === 'tool_call' && i.status !== 'running'
const termIds = (items: readonly Item[]) =>
  items.filter(isTerm).map((i) => i.callId)
const tStates = (ev: readonly Ev[]) =>
  H.eventsOf(ev, 'session.turn').map((e) => e.state)
const tidStates = (ev: readonly Ev[]) =>
  H.eventsOf(ev, 'session.turn').map((e) => `${e.turnId}:${e.state}`)
const textsOf = (ev: readonly Ev[]) =>
  H.eventsOf(ev, 'timeline.item').flatMap((e) =>
    e.item.type === 'assistant_message' ? [e.item.text] : [],
  )
const callIdOf = (i: Item) => (i.type === 'tool_call' ? i.callId : '')
const errOrType = (i: Item) => (i.type === 'error' ? i.id : i.type)
const evTag = (e: Ev) =>
  e.type === 'session.turn'
    ? `t:${e.state}`
    : e.type === 'timeline.item'
      ? `${e.item.type}:${'status' in e.item ? e.item.status : ''}`
      : e.type
const toolOut = (i: ToolI) =>
  i.detail.type === 'shell'
    ? i.detail.output?.trim()
    : i.detail.type === 'read'
      ? i.detail.content
      : i.detail.type === 'plain_text'
        ? i.detail.text
        : i.status
const toolOuts = (items: readonly Item[]) =>
  items.filter(isTerm).map((i) => `${i.callId}:${toolOut(i)}`)
function dedupeReader(root: string, id: string) {
  const [reader, dedupe] = [new TranscriptReader(), new StepDedupe()]
  const read = async () => {
    const res = await reader.read(root, id)
    if (res.snapshotStepIndices) dedupe.prune(res.snapshotStepIndices)
    return { ...res, delivered: res.rows.filter((r) => dedupe.fresh(r)) }
  }
  return { dedupe, read }
}
const readFix = (name: string) =>
  fs.readFile(new URL(`./fixtures/${name}`, import.meta.url), 'utf8')
const cpFix = async (): Promise<R> =>
  JSON.parse(await readFix('checkpoint.sanitized.jsonl'))
const qFix = async (): Promise<R[]> =>
  (await readFix('woken-question-transcript.jsonl'))
    .trim()
    .split('\n')
    .map((l) => JSON.parse(l) as R)
const chkEp = (ep: Ep, step: number, msgs: string[], subs: string[]) =>
  deq(
    [ep?.afterStepIndex, ep?.ignoredMessageIds, ep?.ignoredSubagentIds],
    [step, new Set(msgs), new Set(subs)],
  )
function tlRead(tl: Timeline, id: string, Path: string, empty = false) {
  const b = {
    toolCallId: id,
    title: 'read_file',
    rawInput: { Path },
    content: [],
  }
  tl.track(
    tl.update({ sessionUpdate: 'tool_call', status: 'in_progress', ...b })!,
  )
  const u = {
    sessionUpdate: 'tool_call_update' as const,
    toolCallId: id,
    status: 'completed' as const,
    ...(empty && { content: [] }),
  }
  tl.track(tl.update(u)!)
}
function countReader() {
  const ev = new EventEmitter()
  let n = 0
  class Cnt extends TranscriptReader {
    override async read(r: string, id: string) {
      const res = await super.read(r, id)
      ev.emit(String(++n))
      return res
    }
  }
  return { rdr: new Cnt(), waitMore: (k: number) => once(ev, String(n + k)) }
}

// ─── Section 1: Dedupe, TranscriptReader & Turn Boundaries ───────────────────

test('StepDedupe semantic checkpoints, pruning, and watcher checkpoint reuse', async (t) => {
  const cp = (content: string) => F.checkpointRow(1, { content })
  const d = new StepDedupe()
  const b = cp('B')
  const s0 = [cp('A'), b, { ...b, status: 'CANCELED' }]
  const seq = [...s0, { ...b, status: 'RUNNING' }, b]
  const res = seq.map((r) => d.fresh(r))
  deq(res, [true, false, false, false, false])
  d.prune(new Set())
  eq(d.fresh(b), false)
  d.prune(new Set([0]))
  const re = [d.fresh(b), d.fresh(pln(1, 'd')), d.fresh(b)]
  deq(re, [true, true, true])

  const f = await mkFix(t)
  const first = pln(0, { thinking: 'w' })
  await f.put(P, [first, cp('A')])
  const { h: w, ev } = await f.watch(P, 's', { poll: 60_000 })
  eq(H.compactionEvents(ev).length, 1)
  await f.put(P, [first, b, pln(2, { thinking: 'rev' })])
  await w.flush()
  eq(H.compactionEvents(ev).length, 1)
  await f.put(P, [first, pln(2, { thinking: 'del' })])
  await w.flush()
  await f.put(P, [first, b, pln(2, { thinking: 'reused' })])
  await w.flush()
  eq(H.compactionEvents(ev).length, 2)
  await w.cancel()
})

test('TranscriptReader & StepDedupe preserve identities across empty/partial rewrites and prune deletions', async (t) => {
  const f = await mkFix(t)
  await f.put(P, [])
  const dr = dedupeReader(f.root, P)
  const read = async () => (await dr.read()).delivered
  const rew = async (h: fs.FileHandle, s: string) => (
    await h.truncate(0),
    await h.write(s, 0)
  )
  const file = await fs.open(f.path(P), 'w+')
  t.after(() => file.close())
  const orig = [pln(0, 'A'), pln(1, 'B')]
  const enc = encode(orig)
  await file.write(enc, 0)
  deq(await read(), orig)
  await file.truncate(0)
  deq([await read(), await read()], [[], []])
  await file.write(enc.slice(0, 12), 0)
  deq(await read(), [])
  await fs.appendFile(f.path(P), enc.slice(12))
  deq(await read(), [])
  const tail = JSON.stringify(pln(2, 'C'))
  await fs.appendFile(f.path(P), tail.slice(0, 12))
  deq(await read(), [])
  deq(await BS.readTranscriptRows(f.root, P), orig)
  await fs.appendFile(f.path(P), tail.slice(12) + '\n')
  deq(await read(), [pln(2, 'C')])
  const repl = encode([orig[0], pln(1, 'Chg')])
  await rew(file, repl.slice(0, -5))
  deq(await read(), [])
  await fs.appendFile(f.path(P), repl.slice(-5))
  deq(await read(), [pln(1, 'Chg')])
  await rew(file, encode([pln(0, 'New')]))
  deq(await read(), [pln(0, 'New')])
  await fs.appendFile(f.path(P), '{broken}\n')
  deq(await read(), [])
  await assert.rejects(read(), SyntaxError)

  const sId = uid()
  await f.put(sId, [])
  const snap = dedupeReader(f.root, sId)
  const sf = await fs.open(f.path(sId), 'w+')
  t.after(() => sf.close())
  const [kept, old, delR] = [pln(0, 'K'), pln(1, 'O'), pln(2, 'D')]
  await sf.write(encode([kept, old, delR]), 0)
  deq((await snap.read()).delivered, [kept, old, delR])
  await sf.truncate(0)
  eq((await snap.read()).snapshotStepIndices, undefined)
  const [chg, last] = [pln(1, 'C'), pln(3, 'L')]
  const [chgL, lastL] = [JSON.stringify(chg), JSON.stringify(last)]
  await sf.write(encode([kept]) + chgL.slice(0, 12), 0)
  deq((await snap.read()).delivered, [])
  eq(snap.dedupe.fresh(delR), false)
  await fs.appendFile(f.path(sId), chgL.slice(12) + '\n' + lastL.slice(0, 12))
  deq((await snap.read()).delivered, [chg])
  await fs.appendFile(f.path(sId), lastL.slice(12) + '\n')
  const fin = await snap.read()
  deq([fin.snapshotStepIndices, fin.delivered], [new Set([0, 1, 3]), [last]])
  await f.app(sId, [delR])
  deq((await snap.read()).delivered, [delR])
  await rew(sf, encode([pln(8, 'Ab')]) + '{"step_index":9')
  eq((await snap.read()).snapshotStepIndices, undefined)
  await rew(sf, encode([pln(10, 'Gen')]))
  deq((await snap.read()).snapshotStepIndices, new Set([10]))
  eq(snap.dedupe.fresh(pln(8, 'Ab')), true)
  const rFresh = await new TranscriptReader().read(f.root, sId)
  deq(rFresh.snapshotStepIndices, new Set([10]))
})

test('resolveChildTurnState and readTurnBoundaryBefore correlate turns, recover torn files, and fail closed', async (t) => {
  const cNode = new BrainNode(C, C, { allowInitialSpawnPrompt: true })
  ingAll(cNode, [msg(0, P, 'i'), msg(3, P, 't1'), msg(6, P, 't2')])
  const m = (id: string, stepIndex: number) => ({
    id,
    sender: P,
    priority: 'MESSAGE_PRIORITY_HIGH',
    tool: { conversationId: P, stepIndex, name: 'send_message' },
  })
  const ib = {
    ...ib0,
    messages: [m('t1', 4), m('t2', 7)],
    readIds: new Set(['t1', 't2']),
    consumedNonUserCount: 2,
  }
  const pNode = new BrainNode(P, P, { allowInitialSpawnPrompt: false })
  const st = B.resolveChildTurnState(pNode, 5, subAlive(C, 2), cNode, ib)
  deq(st, { status: 'active', minStepIndex: 5, awaitingTurnWakeup: false })

  const f = await mkFix(t)
  deq(await f.bound(P, 5), { boundary: -1, ready: false })
  await fs.mkdir(join(f.root, P, '.system_generated/logs'), { recursive: true })
  await fs.writeFile(f.path(P), '\n')
  deq(await f.bound(P, 5), { boundary: -1, ready: false })
  await f.put(P, [usr(0, 't1'), done(1), usr(2, 't2'), done(3)])
  deq(await f.bound(P, 2), { boundary: 0, ready: true })
  deq(await f.bound(P, 4), { boundary: 2, ready: true })

  await f.put(C, [msg(0, P, 'i'), msg(1, P, 'w2'), done(2)])
  const mDir = join(f.root, C, '.system_generated/messages')
  await fs.mkdir(mDir, { recursive: true })
  await f.del(C, P, 3, 'sc', { id: 'wc' })
  await fs.writeFile(join(mDir, 'ic.json'), '{')
  deq(await f.bound(C, 2), { boundary: -1, ready: true })
  await f.del(C, P, 0, 'sp', { id: 'ic', name: 'invoke_subagent' })
  deq(await f.bound(C, 2), { boundary: 1, ready: true })
  await fs.mkdir(join(mDir, 'junk.json'))
  deq(await f.bound(C, 2), { boundary: 1, ready: true })

  const [rp, rw, bad, esc] = ids(4)
  const rp0 = [usr(0, 't1'), done(1), usr(2, 't2')]
  await f.put(rp, [...rp0, ...rep(rw, 'w2', 3), done(6)])
  const rwR = [msg(0, rp, 'i'), msg(1, rp, 't1'), msg(2, rp, 't2'), done(3)]
  await f.wire(rp, rw, 0, 'sp', rwR)
  await f.del(rw, rp, 1, 's1', { id: 't1' })
  await f.del(rw, rp, 4, 's2', { id: 't2' })
  deq(await f.bound(rw, 3), { boundary: 2, ready: true })

  const mkLogs = (id: string) =>
    fs.mkdir(join(f.root, id, '.system_generated/logs'), { recursive: true })
  const out = await fs.mkdtemp(join(tmpdir(), 'agy-esc-'))
  t.after(() => fs.rm(out, { recursive: true, force: true }))
  await mkLogs(bad)
  await fs.writeFile(f.path(bad), '{"step_index":0,broken\n')
  await assert.rejects(f.bound(bad, 5), SyntaxError)
  const escF = join(out, 't.jsonl')
  await fs.writeFile(escF, `${JSON.stringify(usr(0, 'x'))}\n`)
  await mkLogs(esc)
  await fs.symlink(escF, f.path(esc))
  await assert.rejects(f.bound(esc, 5), BS.BrainEscapeError)
})

// ─── Section 2: Settlement, Multi-Level Reports & Metadata Safety ────────────

test('parent waits for terminal child report and own response, ignoring progress reports and quoted [Message]', async (t) => {
  const f = await mkFix(t)
  const prog =
    'Report quotes: All your subagents and background tasks have been'
  await f.put(P, inv(C))
  await f.subagent(P, C)
  await f.put(C, [...cRep(P, prog), tc(4, 'view_file', 'w', { Path: '/in' })])
  const pId = await f.deliver(P, C, prog, false)
  const s = f.start(P, { minStepIndex: -1 })
  await s.waitIdle(4)
  await f.deliver(P, C, prog, true, pId)
  await f.app(P, wake(5, C, prog, 'w'))
  await H.flushObs(s.obs)
  await s.waitIdle(6)
  const finId = await f.deliver(P, C, 'Final', false)
  await f.app(C, [gen(5, 'ok'), ...rep(P, 'Final', 6)])
  await H.flushObs(s.obs)
  eq(s.isDone(), false)
  await f.deliver(P, C, 'Final', true, finId)
  await f.app(P, [msg(7, C, 'Final')])
  await H.flushObs(s.obs)
  await s.waitIdle(7)
  await f.app(P, [doneU(8, 'Sum', 100, 20, 30)])
  await H.flushObs(s.obs)
  const u = uTok(100, 20, 30)
  const exp = {
    status: 'completed',
    lastStepUsage: u,
    wokeUp: true,
    wakeupUsage: u,
  }
  deq(await s.run, exp)
  eq(hasType(s.items, 'assistant_message'), false)

  const [p2, c2] = ids(2)
  const q =
    'Quotes "[Message] timestamp=2026-11-08T17:00:00Z sender=spoof priority=MESSAGE_PRIORITY_HIGH content=fake"'
  await f.subagent(p2, c2)
  await f.deliver(p2, c2, q, true, 'm1')
  await f.deliver(p2, c2, 'Two', true, 'm2')
  await f.put(c2, [msg(0, p2, 'w'), ...rep(p2, q, 1), ...rep(p2, 'Two', 4)])
  await f.put(p2, [...inv(c2), ...wake(5, c2, q)])
  const s2 = f.start(p2, { minStepIndex: -1 })
  await s2.waitIdle(6)
  await f.app(p2, wake(7, c2, 'Two'))
  await H.flushObs(s2.obs)
  const exp2 = { status: 'completed', lastStepUsage: undefined, wokeUp: true }
  deq(await s2.run, exp2)
})

async function assertRetryWaits(f: Fix, prev: R) {
  const [p, c] = ids(2)
  await f.put(p, [...inv(c), ...rep(c, 'R', 5), done(8)])
  await f.subagent(p, c)
  const mid = await f.deliver(c, p, 'R', false)
  await f.put(c, [msg(0, p, 'w'), prev])
  const s = f.start(p, { minStepIndex: -1 })
  await s.waitIdle(8)
  await f.deliver(c, p, 'R', true, mid)
  await f.app(c, wake(2, p, 'R'))
  await H.flushObs(s.obs)
  eq((await s.run).status, 'completed')
}

test('nested reports, child failure, sibling reports, silent descendants, and owned child retry', async (t) => {
  const f = await mkFix(t)
  const [p2, c2, p3, c3, p4, c4, g4] = ids(7)
  const col1 = H.createEventCollector()
  await f.subagent(C, G)
  await f.put(G, cRep(C, 'GC'))
  await f.deliver(C, G, 'GC', true)
  await f.subagent(P, C)
  const c1R = [msg(0, P, 'w'), ...inv(G).slice(1), msg(5, G, 'GC')]
  await f.put(C, [...c1R, ...rep(P, 'C', 6)])
  f.watchRaw(f.root, C, 'c', col1.emit, 5)
  await waitTurn(col1, 'completed')
  await f.deliver(P, C, 'C', true)
  await f.put(P, [...inv(C), ...wake(5, C, 'C')])
  eq((await f.settle(P)).wokeUp, true)

  await f.put(p2, inv(c2))
  await f.subagent(p2, c2)
  await f.put(c2, cErr(p2, 'Child crashed'))
  assert.match((await f.settle(p2)).error ?? '', /Child crashed/)
  ok(hasTurn((await f.watch(p2, 'p')).ev, 'failed'))

  await f.subagent(p3, c3)
  await f.deliver(p3, c3, 'P', true)
  await f.put(p3, [...inv(c3), ...wake(5, c3, 'P')])
  await f.put(c3, [...cRep(p3, 'P'), ...rep(G, 'Sib', 4)])
  eq((await f.settle(p3)).status, 'completed')

  await f.put(p4, inv(c4))
  await f.subagent(p4, c4)
  await f.subagent(c4, g4)
  await f.deliver(c4, p4, 'go', true)
  const c4a = [msg(0, p4, 'w'), ...inv(g4).slice(1), tmr(5, 't', 'any')]
  await f.put(c4, [...c4a, bg(6, `${c4}/t6`), ...wake(7, p4, 'go')])
  await f.put(g4, cDone(c4))
  eq((await f.settle(p4)).status, 'completed')

  const proj = new BrainNode(C)
  const tRows = [
    tmr(1, 't', `${C}/t1`),
    bg(2, `${C}/t2`),
    msg(3, 'other', 'hi'),
  ]
  projAll(proj, tRows)
  eq(proj.hasBackground(), true)
  proj.project(msg(4, `${C}/t1`, 'fin'))
  eq(proj.hasBackground(), false)

  await assertRetryWaits(f, done(1))
  await assertRetryWaits(f, err(1, 'Prev'))
})

test('unknown subagent states, readLastStepIndex, symlink rejection, and torn spawn metadata recovery', async (t) => {
  const f = await mkFix(t)
  await f.subagent(P, C, 'SUBAGENT_STATE_FINISHED')
  await f.put(C, [msg(0, P, 'w')])
  await f.put(P, inv(C))
  eq(await f.act(P), false)

  const big = uid()
  eq(await BS.readLastStepIndex(f.root, big), -1)
  await f.put(big, [usr(0, 'a'), done(1), pln(2, 'x'.repeat(200 * 1024))])
  await fs.appendFile(f.path(big), '{"step_index": 3, "type": "PLAN')
  eq(await BS.readLastStepIndex(f.root, big), 2)

  const out = join(f.root, 'outside.json')
  await fs.writeFile(out, JSON.stringify({ id: 'esc', sender: C }))
  const mDir = join(f.root, big, '.system_generated/messages')
  const sDir = join(f.root, C, '.system_generated/subagents')
  await fs.mkdir(mDir, { recursive: true })
  await fs.mkdir(sDir, { recursive: true })
  await fs.symlink(out, join(mDir, 'esc.json'))
  await fs.symlink(out, join(sDir, `${G}.json`))
  await assert.rejects(BS.readInboxState(f.root, big), /Brain artifact escapes/)
  await assert.rejects(BS.readSubagents(f.root, C), /Brain artifact escapes/)

  const [tp, tcId] = ids(2)
  await F.writeSubagent(f.root, tp, tcId, { spawnStepIndex: 0, skipInit: true })
  const cDir = join(f.root, tcId, '.system_generated/messages')
  await fs.mkdir(cDir, { recursive: true })
  await f.del(tcId, tp, 9, 'sc', { id: 'w1', read: false })
  await fs.writeFile(join(cDir, 'i1.json'), '{')
  const [b] = await BS.readSubagents(f.root, tp)
  deq([b.spawnCallId, b.spawnStepIndex], [undefined, 0])
  await f.del(tcId, tp, 4, 'spawn-1', { id: 'i1', name: 'invoke_subagent' })
  const [a] = await BS.readSubagents(f.root, tp)
  deq([a.spawnCallId, a.spawnStepIndex], ['spawn-1', 4])
})

// ─── Section 3: Projector, Tool Attribution, Tasks/Daemons & Restart Notices ─

function assertStoppedDropped(inter: R[]) {
  const p = new BrainNode('c')
  const r0 = [msg(0, P, 'w'), cmd(1, 'stop'), ...inter]
  const rows = [...r0, msg(3, P, 'go'), cmd(4, 'fresh'), gen(5, 'out')]
  const doneIds = projAll(p, rows)
    .filter(
      (i): i is ToolI => i.type === 'tool_call' && i.status === 'completed',
    )
    .map((i) => i.callId)
  deq(doneIds, ['fresh'])
  eq(p.hasPending(), false)
}

test('projector rejects invalid steps/IDs, matches FIFO tools, maps GENERIC statuses, and keeps bg card IDs', async (t) => {
  assert.throws(() => B.watchBrain('/tmp', '../escape', 'c', () => {}))
  eq(new BrainNode('c').project({ step_index: 'bad' }).length, 0)

  const p = new BrainNode('child')
  const m0 = { type: 'user_message', id: 'child:step:0', text: 'Init' }
  deq(p.project(msg(0, P, 'Init')), [m0])
  const c1: TcSpec = ['run_command', 'one', { CommandLine: 'hi' }]
  const c2: TcSpec = ['read_file', 'two', { Path: '/m' }]
  const st = p.project({ ...tcs(1, [c1, c2], 'C'), thinking: 'T' })
  const types = st.map((i) => i.type)
  deq(types, ['reasoning', 'assistant_message', 'tool_call', 'tool_call'])
  const ign = ['CHECKPOINT', 'SYSTEM_MESSAGE', 'UNKNOWN'].flatMap((type) =>
    p.project({ type, step_index: 2, content: 'm' }),
  )
  deq(ign, [])
  const [d1] = p.project(gen(3, 'hello'))
  const [f1] = p.project(
    gen(4, undefined, 'ERROR', { error: { message: 'nf' } }),
  )
  deq([d1.id, f1.id, p.project(gen(5, 'orph')).length], [st[2].id, st[3].id, 0])
  const e6 = { type: 'error', id: 'child:step:6:error', message: 'Err' }
  deq(p.project(err(6, 'Err', { source: 'SYSTEM', field: 'content' })), [e6])
  eq(p.project(usr(7, 'hi'))[0].type, 'user_message')

  const bgTid = `${C}/t9`
  const bgSt = p.project(cmd(8, undefined, { CommandLine: 'sleep' }))
  deq(p.project(bg(9, bgTid)), [])
  p.syncMetadata({ ...ib0, stepCallIds: new Map([[9, 'late']]) }, [])
  const bgDn = p.project(
    msg(10, bgTid, `${bgRes(bgTid, 'done')}\nLog: file:///tmp/t.log`),
  )
  deq([p.hasBackground(), bgDn[0].id], [false, bgSt[0].id])
  deq(toolOuts(bgDn), [`${callIdOf(bgSt[0])}:done`])

  const gp = new BrainNode('p')
  const gNames = 'run wait can int fail'.split(' ')
  const gCalls: TcSpec[] = gNames.map((id) => ['run_command', id])
  const g1 = [usr(1, 't'), tcs(2, gCalls), gen(3, 'b', 'RUNNING')]
  const g2 = [gen(4, 'w', 'WAITING'), gen(5, 's', 'CANCELED')]
  const g3 = [gen(6, 'c', 'INTERRUPTED'), gen(7, 'e', 'ERROR')]
  const gIts = projAll(gp, [...g1, ...g2, ...g3])
  const gSt = gIts.filter(isTerm).map((i) => `${i.callId}:${i.status}`)
  deq(gSt, ['can:canceled', 'int:canceled', 'fail:failed'])

  const f = await mkFix(t)
  const [tA, tB] = [`${P}/t2`, `${P}/t3`]
  const rTxt = (tid: string, o: string) =>
    `${bgRes(tid, `out:${o}`)}\nLog: file:///tmp/t.log`
  await f.delBg(P, tA, 2, 'ca', 'ma', rTxt(tA, 'a'))
  await f.delBg(P, tB, 3, 'cb', 'mb', rTxt(tB, 'b'))
  const batch = `${mLine(1, tA, rTxt(tA, 'a'))}\n${mLine(2, tB, rTxt(tB, 'b'))}`
  const ca: TcSpec = ['run_command', 'ca', { CommandLine: 'a' }]
  const cb: TcSpec = ['run_command', 'cb', { CommandLine: 'b' }]
  const b0 = [usr(0, 'two'), tcs(1, [ca, cb]), bg(2, tA), bg(3, tB)]
  await f.put(P, [...b0, done(4), sysM(5, batch), done(6)])
  const rB = await f.settleIt(P, { minStepIndex: -1 })
  eq(rB.wokeUp, true)
  deq(toolOuts(rB.items), ['ca:out:a', 'cb:out:b'])
})

test('restart notices, stopped calls, ask_question step attribution, and countRowMessages', () => {
  const rp = new BrainNode(P)
  const r0 = [...inv(C), ...bgCmd(5, undefined, `${P}/t6`)]
  projAll(rp, [...r0, msg(7, C, R_ALL), msg(8, 'system', `Q: ${R_ALL}`)])
  eq(rp.hasBackground(), true)
  rp.project(msg(9, 'system', R_ALL))
  eq(rp.hasBackground(), false)

  const bgOnly = msg(4, 'system', R_BG)
  deq(
    [BS.isRestartNotice(bgOnly), BS.isRestartNotice(msg(4, C, R_BG))],
    [true, false],
  )
  const bp = new BrainNode(P)
  const dSp: TcSpec = ['run_command', 'd', { IsDaemon: true }]
  const twoT = tcs(1, [['run_command', 'b'], dSp])
  projAll(bp, [twoT, bg(2, `${P}/tb`), bg(3, `${P}/td`)])
  bp.project(bgOnly)
  deq([bp.hasBackground(), bp.hasDaemons()], [false, false])

  assertStoppedDropped([msg(2, 'system', R_SHORT)])
  assertStoppedDropped([])

  const cHi: TcSpec = ['run_command', 'cmd', { CommandLine: 'hi' }]
  const askPair = tcs(1, [qSpec('ask', 'Ch'), cHi])
  const want = ['ask:Ch\n  1. A\n  2. B\n\nAnswer:\nA', 'cmd:hi']
  const a1 = projAll(new BrainNode('s'), [askPair, gen(2, 'A'), gen(3, 'hi')])
  deq(toolOuts(a1), want)
  const p2 = new BrainNode('s')
  deq(toolOuts(projAll(p2, [askPair, gen(3, 'hi')])), ['cmd:hi'])
  const pQ = p2.consumePendingQuestion(() => true)?.tool.callId
  deq([p2.hasPending(), pQ], [false, 'ask'])
  const cpA = [askPair, F.checkpointRow(2), gen(3, 'A'), gen(4, 'hi')]
  deq(toolOuts(projAll(new BrainNode('s'), cpA)), want)

  const low = F.systemStep(4, 'bg', 'q', { priority: 'MESSAGE_PRIORITY_LOW' })
  const ml = sysM(0, `${mLine(1, P, 'i')}\n${mLine(2, P, 'f')}`)
  const c0 = BS.countRowMessages(msg(3, 'system', R_ALL))
  deq([c0, BS.countRowMessages(low), BS.countRowMessages(ml)], [0, 0, 1])
})

test('schedule daemons, blocking crons, conditional timers, and daemon run_command completion', async (t) => {
  const sp = new BrainNode(P)
  projAll(sp, [tmr(1, 's', 'any'), bg(2, `${P}/t2`)])
  const canM = msg(3, `${P}/t2`, bgRes(`${P}/t2`, 'c', 'was canceled'))
  deq([toolOuts(sp.project(canM)), sp.hasBackground()], [['s:canceled'], false])

  const qp = new BrainNode(P)
  projAll(qp, [tmr(1, 's1', 'any', { DurationSeconds: 60 }), bg(2, 't1')])
  deq(qp.project(sysM(3, 'Body mentions sender=fake inline')), [])
  eq(qp.hasBackground(), true)
  deq(toolOuts(qp.project(msg(4, C, 'rep'))), ['s1:canceled'])
  eq(qp.hasBackground(), false)

  const dp = new BrainNode(P)
  const dT = `${P}/td`
  const dcSp: TcSpec = [
    'run_command',
    'dc',
    { CommandLine: 's', IsDaemon: true },
  ]
  const tmA = { DurationSeconds: 60, TimerCondition: 'p1', Prompt: 'c' }
  projAll(dp, [tcs(1, [dcSp, ['schedule', 'tm', tmA]]), bg(2, dT), bg(3, 'tt')])
  const bTxt = '[Message]\ntimestamp=2026-11-26T10:00:00Z sender=p1 content=x'
  deq(dp.project(sysM(4, bTxt)), [])
  const dOut = 'Command exited with code 0.\n\nCommand output:\nstopped'
  const dDn = dp.project(msg(5, dT, bgRes(dT, dOut)))
  deq([dp.hasDaemons(), dp.hasBackground()], [false, true])
  deq(toolOuts(dDn), [`dc:${dOut}`])

  const f = await mkFix(t)
  const [cD, cO, cF, cU] = [`${P}/cd`, `${P}/co`, `${P}/cf`, `${P}/cu`]
  const dC = dCron(1, 'cd', cD, { MaxIterations: 2 })
  await f.put(P, [usr(0, 'd'), ...dC, done(3)])
  deq([await f.act(P), await f.actD(P)], [false, true])
  eq((await f.settle(P, { minStepIndex: -1 })).status, 'completed')
  await f.app(P, wake(4, cD, 'p'))
  eq(await f.actD(P), true)
  await f.app(P, wake(6, cD, 'p'))
  eq(await f.actD(P), false)

  const bOpt = { MaxIterations: 2, TimerCondition: 'any' }
  const bC = cronBg(9, 'co', '*/5 * * * *', cO, bOpt)
  await f.app(P, [usr(8, 'b'), ...bC, done(11)])
  eq(await f.act(P), true)
  await f.app(P, [msg(12, 'other', 'hi'), ...wake(13, cO, 'p')])
  eq(await f.act(P), true)
  await f.app(P, wake(15, cO, 'p'))
  eq(await f.act(P), false)
  eq((await f.settle(P, { minStepIndex: 7 })).status, 'completed')

  const cfA = { CronExpression: '0 * * * *', Prompt: 'p', IsDaemon: false }
  const cuA = { CronExpression: '*/5 * * * *', Prompt: 'p', IsDaemon: true }
  const uT = tcs(18, [
    ['schedule', 'cf', cfA],
    ['schedule', 'cu', cuA],
  ])
  await f.app(P, [usr(17, 'u'), uT, bg(19, cF), bg(20, cU), done(21)])
  await f.app(P, wake(22, cF, 'p'))
  eq(await f.act(P), true)
  const k1: TcSpec = ['manage_task', 'k1', { Action: 'kill', TaskId: cF }]
  const k2: TcSpec = ['manage_task', 'k2', { Action: 'kill', TaskId: cU }]
  const k0 = [usr(24, 'stop'), tcs(25, [k1, k2]), gen(26, 'k')]
  await f.app(P, [...k0, gen(27, 'k'), done(28)])
  deq([await f.act(P), await f.actD(P)], [false, false])

  const bp = new BrainNode(P)
  projAll(bp, cronBg(1, 'b', '   ', `${P}/tb`))
  deq([bp.hasBackground(), bp.hasDaemons()], [true, false])
})

// ─── Section 4: Watcher Lifecycle, Rewrite Resilience & SubagentRegistry ─────

test('watcher handles split UTF-8, rename/truncate, cancel drain, resume, and interrupted tool wakeups', async (t) => {
  const f = await mkFix(t)
  const col = H.createEventCollector()
  const { events } = col
  await f.put(C, [])
  const bytes = Buffer.from(encode([done(1, '你好')]))
  const sp = bytes.indexOf(Buffer.from('你')) + 1
  await fs.writeFile(f.path(C), bytes.subarray(0, sp))
  const w = f.watchRaw(f.root, C, 'c', col.emit, 5)
  await w.ready
  eq(events.length, 0)
  await fs.appendFile(f.path(C), bytes.subarray(sp))
  await col.waitCondition(() => textsOf(events).includes('你好'))
  await waitTurn(col, 'completed')
  await fs.writeFile(f.path(C) + '.new', encode([done(2, 'longer')]))
  await fs.rename(f.path(C) + '.new', f.path(C))
  await col.waitCondition(() => textsOf(events).includes('longer'))
  await fs.writeFile(f.path(C), encode([done(3, 's')]))
  await w.flush()
  eq(textsOf(events).includes('s'), true)
  const bF = events.length
  const f0 = [{ step_index: 4, type: 'CHECKPOINT' }, usr(5, 'Go')]
  await f.app(C, [...f0, cmd(6, 'hang'), err(7, 'Fail')])
  await col.waitCondition(() => hasTurn(events.slice(bF), 'failed'))
  const wF =
    't:started user_message: tool_call:running error: tool_call:failed t:failed'
  deq(events.slice(bF).map(evTag), wF.split(' '))
  const bC = events.length
  await w.cancel()
  await f.app(C, [usr(8, 'Ign')])
  await w.flush()
  await w.cancel()
  deq([w.isStopped(), events.length], [true, bC])

  const [c2, c4] = ids(2)
  const [col2, col4] = [H.createEventCollector(), H.createEventCollector()]
  await f.put(c2, [msg(0, P, 'w')])
  const h2 = f.watchRaw(f.root, c2, 'c', col2.emit, 5, () => true)
  await h2.ready
  await f.app(c2, [done(1, 'Before')])
  await h2.cancel()
  const b2 = col2.events.length
  h2.resume()
  await h2.flush()
  eq(col2.events.length, b2)
  await f.app(c2, wake(2, P, 'a', 'After'))
  await waitTurn(col2, 'completed', { turnId: 'c:turn:2' })
  const t2Ev = col2.events.slice(b2)
  deq(textsOf(col2.events.slice(0, b2)), ['Before'])
  deq(tidStates(t2Ev), ['c:turn:2:started', 'c:turn:2:completed'])
  deq(textsOf(t2Ev), ['After'])

  const c4a = [msg(0, P, 'w'), cmd(1, 'stop'), msg(2, 'system', R_SHORT)]
  const c4b = [msg(3, P, 'go'), cmd(4, 'fresh'), gen(5, 'out'), done(6, 'Fin')]
  await f.put(c4, [...c4a, ...c4b])
  f.watchRaw(f.root, c4, 'c', col4.emit, 5)
  await waitTurn(col4, 'completed')
  const byId = new Map(H.toolCalls(col4.events).map((c) => [c.callId, c]))
  const stop = byId.get('stop')
  deq(textsOf(col4.events), ['Fin'])
  eq(byId.get('fresh')?.status, 'completed')
  eq(stop?.detail.type === 'unknown' && stop.detail.output, null)
})

test('O_TRUNC rewrites preserve anchored turns, avoid turn restarts, and drain partial prefixes on cancel', async (t) => {
  const f = await mkFix(t)
  const rows = wake(0, P, 'w', 'R1')
  await f.put(C, rows)
  const w0 = await f.watch(C, 'c', { poll: 60_000 })
  const b0 = w0.ev.length
  const cpRow = { step_index: 2, type: 'CHECKPOINT' }
  const fl2 = async () => (await w0.h.flush(), await w0.h.flush())
  await f.rewrite(C, [...rows, cpRow], fl2)
  await w0.h.flush()
  eq(w0.ev.length, b0)
  await f.app(C, wake(3, P, 'N', 'R2'))
  await w0.h.flush()
  deq(textsOf(w0.ev), ['R1', 'R2'])
  const bCan = w0.ev.length
  await f.rewrite(C, [...rows, cpRow, ...wake(3, P, 'N', 'R2')], () =>
    w0.h.flush(),
  )
  await w0.h.cancel()
  await f.app(C, wake(5, P, 'A', 'Inv'))
  await w0.h.cancel()
  deq([w0.ev.length, w0.h.isStopped()], [bCan, true])

  const [cRunId, cPart, p2] = ids(3)
  const runRows = [msg(0, P, 'w'), runR(1, 'Run')]
  await f.put(cRunId, runRows)
  const w1 = await f.watch(cRunId, 'c')
  await f.rewrite(cRunId, runRows, () => w1.h.cancel())
  deq([w1.h.isStopped(), tStates(w1.ev)], [true, ['started', 'canceled']])

  const baseRows = [usr(0, 'w'), runR(1, 'old')]
  await f.put(cPart, baseRows)
  const { rdr, waitMore } = countReader()
  const w2 = await f.watch(cPart, 'c', { reader: rdr })
  const file = await fs.open(f.path(cPart), 'r+')
  t.after(() => file.close())
  await file.truncate(0)
  await waitMore(2)
  await file.write(encode([...baseRows, runR(2, 'NEW')]) + '{"step_index":3', 0)
  await w2.h.cancel()
  deq(textsOf(w2.ev), ['old', 'NEW'])
  deq(tStates(w2.ev), ['started', 'canceled'])

  const plan = cmd(2, 'cmd')
  await f.put(P, [usr(1, 'r'), plan, gen(3, 'b', 'RUNNING')])
  const s1 = f.start(P, { shouldUpdateTool: () => true })
  await s1.waitIdle(3)
  const g4 = pln(4, { status: 'GENERATING' })
  await f.rewrite(P, [usr(1, 'r'), plan, gen(3, 'ok'), g4])
  await H.flushObs(s1.obs)
  eq(s1.isDone(), false)
  await f.app(P, [done(4)])
  await H.flushObs(s1.obs)
  eq((await s1.run).status, 'completed')
  deq(toolOuts(s1.items), ['cmd:completed'])

  const anc = [usr(1, 'r'), runR(2)]
  await f.put(p2, anc)
  const s2 = f.start(p2)
  await s2.waitIdle(2)
  const midChk = async () => (await H.flushObs(s2.obs), eq(s2.isDone(), false))
  await f.rewrite(p2, [...anc, done(3)], midChk)
  await H.flushObs(s2.obs)
  eq((await s2.run).status, 'completed')
})

function gatedReader(target: string) {
  let armed = false
  const entered = H.deferred<void>()
  const gate = H.deferred<void>()
  class Gated extends TranscriptReader {
    override async read(root: string, id: string) {
      if (armed && id === target)
        ((armed = false), entered.resolve(), await gate.promise)
      return super.read(root, id)
    }
  }
  return {
    arm: () => (armed = true),
    entered: entered.promise,
    release: () => gate.resolve(),
    create: () => new Gated(),
  }
}

test('SubagentRegistry retry forwarding, cancel races, nested flushActive, and forceStopAll isolation', async (t) => {
  t.mock.timers.enable({ apis: ['Date'], now: T0 })
  const f = await mkFix(t)
  const [c1, c2, c3, g3, c4, c4b] = ids(6)
  type LK = 'invoke_subagent' | 'send_message'
  const lk = (r: SubagentRegistry, s: string, n: LK, c: string, id: string) =>
    r.linkSubsession(s, P, subItem(n, c, id))

  const ev1: Ev[] = []
  const reg1 = f.reg((e) => ev1.push(e), { retryTimeoutMs: 50 })
  await f.put(c1, [intr(1, new Date(T0 - 1000).toISOString())])
  lk(reg1, 'p', 'invoke_subagent', c1, 'sp')
  await reg1.waitCurrentReady()
  ok(hasTurn(ev1, 'failed', { sid: `p:child:${c1}` }))
  eq(reg1.hasRunningChildren(), false)

  const col2 = H.createEventCollector()
  const reg2 = f.reg(col2.emit)
  await f.put(c2, cRun(P))
  lk(reg2, 'p', 'invoke_subagent', c2, 'sp')
  await waitTurn(col2, 'started', { sid: `p:child:${c2}` })
  await Promise.all(reg2.cancelRunning())
  deq([reg2.hasRunningChildren(), reg2.isChildResumable(c2)], [false, true])
  lk(reg2, 'p', 'send_message', c2, 'm1')
  eq(reg2.hasRunningChildren(), true)
  await reg2.cancelAll()
  eq(reg2.hasRunningChildren(), false)
  await f.app(c2, [done(2)])
  lk(reg2, 'p', 'send_message', c2, 'm2')
  await waitTurn(col2, 'completed', { sid: `p:child:${c2}` })

  const ev3: Ev[] = []
  const reg3 = f.reg((e) => ev3.push(e), { sessionId: 's' })
  await f.put(c3, [msg(0, P, 'w')])
  await f.put(g3, cErr(c3, 'gc fail'))
  lk(reg3, 's', 'invoke_subagent', c3, 'sp')
  await reg3.waitNestedReady()
  await f.sub(c3, g3, 1, 'gc')
  await f.put(c3, [msg(0, P, 'w'), ...sp2(g3, 1, 'gc'), done(3)])
  await reg3.flushActive()
  ok(hasTurn(ev3, 'failed', { sid: `s:child:${g3}` }))

  const col4 = H.createEventCollector()
  const gate = gatedReader(c4)
  t.after(() => gate.release())
  const reg4 = f.reg(col4.emit, { createTranscriptReader: gate.create })
  await f.put(c4, cRun(P))
  lk(reg4, 'p', 'invoke_subagent', c4, 's1')
  await reg4.waitCurrentReady()
  gate.arm()
  const stale = reg4.cancelAll()
  await gate.entered
  reg4.forceStopAll()
  const msgIt = subItem('send_message', c4b, 'm2')
  await f.subagent(P, c4b)
  eq(await reg4.prepareMessageItem(msgIt), true)
  await f.put(c4b, cRun(P))
  reg4.linkSubsession('p', P, msgIt)
  await reg4.waitCurrentReady()
  gate.release()
  await stale
  deq([reg4.hasChild(c4b), reg4.hasRunningChildren()], [true, true])
  await f.app(c4b, [done(2)])
  await waitTurn(col4, 'completed', { sid: `p:child:${c4b}` })
  eq(hasTurn(col4.events, 'canceled', { sid: `p:child:${c4b}` }), false)
})

// ─── Section 5: Stalls, Grace, Denials, Retries & Hidden SQLite Errors ───────

async function assertWaitSuspends(
  f: Fix,
  rows: R[],
  step: number,
  waitUser: () => boolean,
) {
  const id = uid()
  await f.put(id, rows)
  const s = f.start(id, { stallTimeoutMs: 20, isWaitingOnUser: waitUser })
  await s.wait(step)
  await s.tickIdle(100)
  s.abort.abort()
  eq((await s.run).status, 'canceled')
}

test('settlement grace period handles late USER_INPUT, missing transcripts, and zero-grace exits', async (t) => {
  const f = await mkFix(t)
  t.mock.timers.enable({ apis: ['Date'], now: 1_000_000 })
  await f.put(P, [usr(0, 'old')])
  const s1 = f.start(P, { minStepIndex: 0, transcriptGraceMs: 2000 })
  await H.flushObs(s1.obs)
  await s1.tickIdle(40)
  await f.app(P, [usr(1, 'new'), doneU(2, 'hi', 10, 2, 5)])
  await H.flushObs(s1.obs)
  deq(await s1.run, { status: 'completed', lastStepUsage: uTok(10, 2, 5) })

  const [noG, miss] = ids(2)
  await f.put(noG, [usr(0, 'old')])
  const rNoG = await f.settle(noG, { minStepIndex: 0, obs: f.mkObs().obs })
  const rMiss = await f.settle(miss, {
    obs: f.mkObs().obs,
    transcriptGraceMs: 2000,
  })
  deq([rNoG.status, rMiss.status], ['completed', 'completed'])
  await f.subagent(miss, C)
  const s4 = f.start(miss, { transcriptGraceMs: 100 })
  await H.flushObs(s4.obs)
  await s4.tickIdle(99)
  t.mock.timers.tick(1)
  await H.flushObs(s4.obs)
  eq((await s4.run).status, 'completed')
})

test('stall timeouts, woken stall caps, sleep-jump watchdog reset, and suspension conditions', async (t) => {
  const f = await mkFix(t)
  t.mock.timers.enable({ apis: ['Date'], now: 1_000_000 })
  await f.put(P, [usr(1, 'r'), runR(2)])
  const r1 = await f.stall(P, 2, 50, { stallTimeoutMs: 50 })
  eq(r1.res.status, 'failed')
  deq(r1.items.map(errOrType), ['p:step:2:stalled'])

  const [p3, p5, p6, p7] = ids(4)
  await f.subagent(p3, C)
  await f.deliver(p3, C, 'R', true, 'r')
  await f.put(C, cRep(p3, 'R'))
  const wMid: R[] = [...inv(C), msg(5, C, 'R'), rd(6, 'r1'), gen(7, 'c')]
  await f.put(p3, wMid)
  const o3 = { minStepIndex: -1, stallTimeoutMs: 25, wokenStallTimeoutMs: 200 }
  const s3 = f.start(p3, o3)
  await s3.wait(7)
  await s3.tickIdle(70)
  const wRow = tc(8, 'write_file', 'w1', { Path: '/o' })
  await f.app(p3, [wRow, gen(9, 'ok'), done(10)])
  await H.flushObs(s3.obs)
  deq([(await s3.run).wokeUp, hasType(s3.items, 'error')], [true, false])

  await f.put(p3, wMid)
  const o4 = { minStepIndex: -1, stallTimeoutMs: 20, wokenStallTimeoutMs: 80 }
  const s4 = f.start(p3, o4)
  await s4.wait(7)
  await s4.tickIdle(79)
  t.mock.timers.tick(1)
  await H.flushObs(s4.obs)
  eq((await s4.run).stalled, true)

  const stallO = { stallTimeoutMs: 30, wokenStallTimeoutMs: 500 }
  await f.put(p5, [usr(1, 'r'), rd(2, 'orph')])
  eq((await f.stall(p5, 2, 30, stallO)).res.stalled, true)
  await f.deliver(p6, C, 'U', true, 'drift')
  await f.put(p6, [usr(1, 'r'), done(2)])
  eq((await f.stall(p6, 2, 30, stallO)).res.stalled, true)

  await f.put(p7, [usr(1, 'r'), runR(2)])
  const s7 = f.start(p7, { pollIntervalMs: 200, stallTimeoutMs: 12_000 })
  await s7.wait(2)
  await s7.tickIdle(15_200)
  await s7.tickIdle(10_000)
  t.mock.timers.tick(2_000)
  await H.flushObs(s7.obs)
  assert.match(String((await s7.run).error), /idle for 12s/)

  await assertWaitSuspends(f, [usr(1, 'r'), runR(2)], 2, () => true)
  const bgR = [usr(1, 'r'), ...bgCmd(2, 'bg', `${P}/t3`), done(4)]
  await assertWaitSuspends(f, bgR, 4, () => false)
})

test('woken restart accounting, hasActiveBackgroundWork woken probes, and foreground permission denials', async (t) => {
  const f = await mkFix(t)
  t.mock.timers.enable({ apis: ['Date'], now: 1_000_000 })
  const notice = msg(4, 'system', R_ALL)
  const r0 = [usr(1, 'g'), done(2), msg(3, C, 'W'), notice]
  await f.put(P, [...r0, doneU(5, 'ok', 10, 2)])
  const rRst = await f.settle(P, { minStepIndex: -1, stallTimeoutMs: 50 })
  eq(rRst.wakeupUsage?.inputTokens, 10)
  await f.put(P, [...r0, msg(5, C, 'L')])
  eq(await f.act(P), false)

  const [pW, pDen, pSpoof, pUnlog] = ids(4)
  await f.subagent(pW, C)
  await f.deliver(pW, C, 'R', true, 'r')
  await f.put(C, cRep(pW, 'R'))
  await f.put(pW, [...inv(C), msg(5, C, 'R')])
  eq(await f.act(pW), true)
  await f.app(pW, [rd(6, 'r1'), gen(7, 'ok')])
  eq(await f.act(pW), true)
  await f.app(pW, [done(8)])
  eq(await f.act(pW), false)
  const canR = [...inv(C), msg(5, C, 'R'), rd(6, 'r1')]
  await f.put(pW, [...canR, gen(7, undefined, 'CANCELED')])
  eq(await f.act(pW), false)
  const cmpS = { step_index: 12, type: 'SYSTEM_MESSAGE', content: 'i' }
  await f.put(pW, [usr(10, '/compact'), gen(11, 'ok'), cmpS])
  eq(await f.act(pW), false)
  await f.put(pW, [...inv(C), ...wake(5, C, 'R')])
  await f.deliver(pW, C, 'U', true, 'u')
  eq(await f.act(pW), true)

  const denErr = gen(2, 'permission check failed: user denied', 'ERROR')
  await f.put(pDen, [usr(0, 'e'), cmd(1, 'd0'), denErr])
  const denO = (id: string) => ({
    obs: f.mkObs().obs,
    stallTimeoutMs: 5000,
    acpToolCallIds: [id],
    deniedToolCallIds: new Set([id]),
  })
  eq((await f.settle(pDen, denO('d0'))).status, 'completed')
  await f.put(pSpoof, [usr(0, 'g'), cmd(1), denErr])
  const spO = {
    stallTimeoutMs: 60,
    acpToolCallIds: ['ok'],
    deniedToolCallIds: new Set<string>(),
  }
  eq((await f.stall(pSpoof, 2, 60, spO)).res.status, 'failed')
  await f.put(pUnlog, [usr(0, 'e'), cmd(1, 'd1')])
  eq((await f.settle(pUnlog, denO('d1'))).status, 'completed')
})

test('stream/API retries preserve correlation, recover or exhaust cleanly, and obey cancellation/quiet DONE', async (t) => {
  const rp = new BrainNode('r')
  projAll(rp, [...sp2(C, 1, 'inv'), ...bgCmd(3, undefined, 't'), intr(5)])
  const subs = [subAlive(C)]
  deq([rp.hasBackground(), rp.activeChildIds(subs, 0)], [true, [C]])
  rp.project(err(6, 'Real'))
  deq([rp.hasBackground(), rp.activeChildIds(subs, 0)], [false, []])

  const f = await mkFix(t)
  t.mock.timers.enable({ apis: ['Date'], now: 1_000_000 })
  await f.put(P, [usr(1), sysWarn(2, 'API error (attempt 1): timeout')])
  const s1 = f.start(P, { stallTimeoutMs: 50 })
  await s1.wait(2)
  t.mock.timers.tick(4_000)
  await H.flushObs(s1.obs)
  await f.app(P, [intr(3), pln(4, { status: 'RUNNING', thinking: 't' })])
  await H.flushObs(s1.obs)
  await s1.waitIdle(4)
  await f.app(P, [done(5)])
  await H.flushObs(s1.obs)
  deq([(await s1.run).status, hasType(s1.items, 'error')], ['completed', false])

  const [pAbId, cW, cMiss, pFail, cRepId, pMulti] = ids(6)
  await f.put(pAbId, [usr(1), ...bgCmd(2, undefined, 't'), intr(4)])
  const ac = new AbortController()
  const pAb = f.settle(pAbId, { signal: ac.signal, obs: f.mkObs().obs })
  ac.abort()
  eq((await pAb).status, 'canceled')

  await f.put(cW, [intr(1)])
  const rec = await f.watch(cW, 'c', { poll: 60_000, retryMs: 80 })
  await f.app(cW, [runR(2), done(3)])
  await rec.h.flush()
  deq([hasTurn(rec.ev, 'completed'), hasErr(rec.ev)], [true, false])
  rec.h()
  await f.put(cW, [intr(1)])
  const can = await f.watch(cW, 'c', { poll: 60_000, retryMs: 80 })
  await can.h.cancel()
  deq([hasTurn(can.ev, 'canceled'), hasErr(can.ev)], [true, false])

  await f.put(cMiss, [intr(1)])
  const wM = await f.watch(cMiss, 'c', {
    poll: 60_000,
    pAct: () => false,
    retryMs: 50,
  })
  await fs.rm(f.path(cMiss))
  await wM.h.flush()
  eq(wM.h.isRunning(), true)
  t.mock.timers.tick(50)
  await wM.h.flush()
  deq([hasTurn(wM.ev, 'failed'), hasTurn(wM.ev, 'completed')], [true, false])

  await f.put(pFail, [usr(1), intr(2), err(3, 'Rejected')])
  const rf = await f.settle(pFail)
  deq([rf.status, rf.error], ['failed', 'Rejected'])

  await f.put(cRepId, [oldIntr(1), done(2)])
  deq(tStates((await f.watch(cRepId, 'c')).ev), ['started', 'completed'])

  const c2 = new AbortController()
  await f.put(pMulti, [usr(1), oldIntr(2, 0), oldIntr(3, 1)])
  const onStep = H.sequenceDouble([() => {}, () => {}, () => c2.abort()])
  const rM = await f.settle(pMulti, {
    signal: c2.signal,
    onStep,
    retryTimeoutMs: 50,
  })
  deq([rM.status, rM.error], ['canceled', undefined])
})

test('child retry recovery, expired child/sibling timeouts, and retained active work on expired root retry', async (t) => {
  const f = await mkFix(t)
  await f.put(P, inv(C))
  await f.subagent(P, C)
  await f.put(C, [intr(1)])
  eq(await f.act(P), true)
  const s = f.start(P, { stallTimeoutMs: 1000 })
  await s.waitIdle(4)
  const mid = await f.deliver(P, C, 'r', false)
  await f.app(C, rep(P, 'r', 2))
  await f.deliver(P, C, 'r', true, mid)
  await f.app(P, wake(5, C, 'r'))
  await H.flushObs(s.obs)
  eq((await s.run).wokeUp, true)
  eq(await f.act(P), false)

  const [pSib, cBusy, cDead, pRet, cRet] = ids(5)
  await f.put(pSib, inv(cBusy))
  await f.subagent(pSib, cBusy)
  await f.subagent(pSib, cDead)
  await f.put(cBusy, [runR(1)])
  await f.put(cDead, [oldIntr(1)])
  const rSib = await f.settle(pSib)
  deq([rSib.status, rSib.stalled], ['failed', true])
  assert.match(rSib.error!, new RegExp(cDead))

  const exp = oldIntr(4)
  await f.put(pRet, [
    usr(1),
    ...bgCmd(2, undefined, 't', { IsDaemon: false }),
    exp,
  ])
  deq([await f.act(pRet), await f.actD(pRet)], [true, true])
  await f.put(pRet, [
    usr(1),
    ...bgCmd(2, undefined, 't', { IsDaemon: true }),
    exp,
  ])
  deq([await f.act(pRet), await f.actD(pRet)], [false, true])
  await f.put(pRet, [usr(1), exp])
  eq(await f.act(pRet), false)
  await f.deliver(pRet, cRet, 'u', false)
  eq(await f.act(pRet), true)
  await f.subagent(pRet, cRet)
  await f.put(cRet, [runR(1)])
  const mPath = join(f.root, pRet, '.system_generated/messages')
  await fs.rm(mPath, { recursive: true, force: true })
  eq(await f.act(pRet), true)
})

test('settleBrainTurn surfaces hidden SQLite errors during retries, discards stale races, and checks before stalling', async (t) => {
  const f = await mkFix(t)
  t.mock.timers.enable({ apis: ['Date'], now: 1_000_000 })
  const [s3, sRace, sStall] = ids(3)
  await f.put(s3, [usr(1, 'r'), sysWarn(2, 'API error (attempt 8): EOF')])
  const r3 = await f.settle(s3, {
    retryTimeoutMs: 15 * 60_000,
    readHiddenError: async () => 'exec EOF',
  })
  deq([r3.status, r3.stalled, r3.error], ['failed', undefined, 'exec EOF'])

  await f.put(sRace, [usr(1, 'r')])
  const [entered, hidden] = [
    H.deferred<void>(),
    H.deferred<string | undefined>(),
  ]
  const rdH = () => (entered.resolve(), hidden.promise)
  const raceP = f.settle(sRace, {
    stallTimeoutMs: 120_000,
    readHiddenError: rdH,
  })
  await entered.promise
  await f.put(sRace, [usr(1, 'r'), done(2)])
  hidden.resolve('stale')
  eq((await raceP).status, 'completed')

  await f.put(sStall, [usr(1, 'h')])
  const { obs } = f.mkObs()
  let calls = 0
  const oS = {
    obs,
    stallTimeoutMs: 500,
    readHiddenError: async () => (calls++, undefined),
  }
  const stallP = f.settle(sStall, oS)
  await H.flushObs(obs)
  eq(calls, 1)
  t.mock.timers.tick(500)
  await H.flushObs(obs)
  deq([(await stallP).stalled, calls], [true, 2])
})

// ─── Section 6: Checkpoints & Child Compaction ───────────────────────────────

async function chkCpUsage(f: Fix, cp: R, extra: R[], wakeIn?: number) {
  const id = uid()
  const r0 = [usr(1, 'w'), doneU(2, 'w', 100, 5), ...extra]
  await f.put(id, [...r0, { ...cp, step_index: 4 }, doneU(5, 'd', 10, 2)])
  const r = await f.settleIt(id)
  const cmps = r.items.filter((i) => i.type === 'compaction')
  deq(cmps, [compItem(4, 268_740)])
  deq([r.lastStepUsage?.inputTokens, r.wakeupUsage?.inputTokens], [10, wakeIn])
}

test('checkpoints project preTokens, shift tool offsets, exclude model usage, and survive child compaction drains', async (t) => {
  const cp = await cpFix()
  const p = new BrainNode('p')
  const a92: TcSpec[] = [
    ['run_command', 'a'],
    ['view_file', 'b'],
  ]
  p.project(tcs(92, a92))
  deq(p.project(cp), [compItem(93, 268_740)])
  const zCp = F.checkpointRow(99, { input_tokens: 0, output_tokens: 4200 })
  deq(new BrainNode('p').project(zCp), [compItem(99)])
  const t94 = termIds([...p.project(gen(94, '1')), ...p.project(gen(95, '2'))])
  deq(t94, ['a', 'b'])
  const nonDone = [undefined, 'RUNNING', 'CANCELED', 'ERROR'].flatMap(
    (status) => new BrainNode('p').project({ ...cp, status }),
  )
  deq(nonDone, [])
  const pT = new BrainNode('p')
  const dSp: TcSpec = ['run_command', 'd', { IsDaemon: true }]
  const t2 = [tcs(1, [['run_command', 'b'], dSp]), bg(2, 't1'), bg(3, 't2')]
  projAll(pT, [...t2, { ...cp, step_index: 4 }])
  deq([pT.hasBackground(), pT.hasDaemons()], [true, true])

  const f = await mkFix(t)
  await chkCpUsage(f, cp, [], undefined)
  await chkCpUsage(f, cp, [msg(3, 'system', 'go')], 10)

  await f.put(P, [cp])
  const r1 = await f.settleIt(P, { minStepIndex: 92 })
  const r2 = await f.settleIt(P, { minStepIndex: 93 })
  deq([r1.lastStepUsage, r1.items.length, r2.items.length], [undefined, 1, 0])

  const p1 = { step_index: 1, type: 'PLANNER_RESPONSE', thinking: 'w' }
  const rC = [msg(0, P, 'w'), p1, { ...cp, step_index: 2 }]
  await f.put(C, rC)
  const w1 = await f.watch(C, 'child')
  const rCp = { step_index: 3, type: 'CHECKPOINT', status: 'RUNNING' }
  await f.rewrite(C, [...rC, rCp], () => w1.h.flush())
  await w1.h.cancel()
  eq(H.compactionEvents(w1.ev).length, 1)
  deq([hasTurn(w1.ev, 'canceled'), hasTurn(w1.ev, 'completed')], [true, false])

  const [ch2, ch3] = ids(2)
  await f.put(ch2, cDone(P))
  const w2 = await f.watch(ch2, 'child')
  const tb = tStates(w2.ev).length
  await f.app(ch2, [{ ...cp, step_index: 2 }])
  await w2.h.flush()
  deq([w2.h.isRunning(), tStates(w2.ev).length], [false, tb])
  eq(H.compactionEvents(w2.ev)[0].item.id, 'child:step:2:compaction')

  await f.put(ch3, [msg(0, P, 'w'), { ...cp, step_index: 1 }])
  await fs.appendFile(f.path(ch3), '{"step_index":2,"type":"PLANNER_RESPONSE"')
  const w3 = await f.watch(ch3, 'child')
  await w3.h.cancel()
  deq([H.compactionEvents(w3.ev).length, hasTurn(w3.ev, 'canceled')], [1, true])
})

// ─── Section 7: Questions, Phase Transitions, Wakeup Billing & ACP Recovery ──

test('wakeup tool result recovery, Turn 1/2 active background work, and ACP-ahead foreground verification', async (t) => {
  const f = await mkFix(t)
  const tid = `${P}/t4`
  await f.delBg(P, tid, 4, 'bg-cmd', 'mbg', bgRes(tid, 'bg'))
  const eA = { Path: '/a', Target: 'a', Replacement: 'b' }
  const sp2e: TcSpec[] = [
    ['edit_file', 'fg-e', eA],
    ['run_command', 'bg-cmd'],
  ]
  const r0 = [usr(1, 'e'), tcs(2, sp2e, 'OK'), gen(3, 'Ed'), bg(4, tid)]
  const r2 = [done(5, 'OK'), msg(6, tid, bgRes(tid, 'bg')), rd(7, 'post-rd')]
  await f.put(P, [...r0, ...r2, gen(8, 'txt'), done(9, 'OK')])
  const sn1 = snMap([['fg-e', 'Edit', undefined, 'ACP']])
  const r1 = await f.settleIt(P, { minStepIndex: 0, toolSnapshot: sn1 })
  deq(termIds(r1.items), ['bg-cmd', 'post-rd'])

  const [pBg, pRep, pA2, pRec] = ids(4)
  await f.subagent(pBg, C)
  await f.put(C, cDone(pBg))
  await f.put(pBg, [...inv(C), usr(5, 'T2'), done(6)])
  eq(await f.act(pBg), false)
  await f.put(C, [msg(0, pBg, 'w'), cmd(1, 'hang')])
  await f.put(pBg, [...inv(C), msg(5, 'system', R_ALL), usr(6, 'T2'), done(7)])
  eq(await f.act(pBg), false)
  const bgT1 = [usr(1, 'T1'), ...bgCmd(2, 'bg', `${pBg}/t3`), done(4)]
  await f.put(pBg, [...bgT1, usr(5, 'T2'), done(6)])
  eq(await f.act(pBg), true)
  const wr4 = tc(4, 'write_file', 'w', { Path: '/o' })
  await f.put(pBg, [usr(1, 'T1'), done(2), msg(3, C, 'R'), wr4])
  eq(await f.act(pBg), true)

  const repCmd = { CommandLine: 'echo rep' }
  const c2o = cmd(2, undefined, { CommandLine: 'o' })
  const rep0 = [usr(1, 'r'), c2o, gen(3, 'o'), done(4, 'W'), msg(5, 'ib', 'G')]
  const rep1 = [cmd(6, undefined, repCmd), gen(7, 'wout'), doneU(8, 'F', 42, 1)]
  await f.put(pRep, [...rep0, ...rep1])
  const snR: SnRow[] = [
    ['fg', 'C', repCmd],
    ['post', 'C', repCmd],
  ]
  const rRep = await f.settleIt(pRep, acpO(['fg', 'post'], 'W', ['fg'], snR))
  deq(
    [rRep.wakeupUsage?.inputTokens, toolOuts(rRep.items)],
    [42, ['post:wout']],
  )

  const a2a = [usr(0, 'w'), rd(1, undefined, '/fg'), gen(2, 'fg'), done(3, 's')]
  const a2b = [msg(4, 't1', 'in'), doneU(5, 'in', 40, 1), msg(6, 't2', 'p')]
  await f.put(pA2, [...a2a, ...a2b, rd(7, undefined, '/p1'), gen(8, 'p1')])
  const snA2: SnRow[] = [
    ['fg-1', 'R', { Path: '/fg' }],
    ['p-1', 'R', { Path: '/p1' }],
    ['p-2', 'R', { Path: '/p2' }],
  ]
  const sA2 = f.start(pA2, acpO(['fg-1', 'p-1', 'p-2'], 'sin', ['fg-1'], snA2))
  await sA2.wait(8)
  const a2c = [rd(9, undefined, '/p2'), gen(10, 'p2'), doneU(11, 'fin', 99, 3)]
  await f.app(pA2, a2c)
  await H.flushObs(sA2.obs)
  const rA2 = await sA2.run
  deq([rA2.wakeupUsage?.inputTokens, rA2.wakeupUsage?.outputTokens], [99, 3])
  deq(toolOuts(sA2.items), ['fg-1:fg', 'p-1:p1', 'p-2:p2'])

  const tl = new Timeline('p')
  tlRead(tl, 'ra', '/a')
  tlRead(tl, 'rb', '/b', true)
  const rdA: TcSpec = ['read_file', undefined, { Path: '/a' }]
  const rdB: TcSpec = ['read_file', undefined, { Path: '/b' }]
  const rc0 = [usr(1, 'r'), tcs(2, [rdA, rdB]), gen(3, 'alpha')]
  await f.put(pRec, [...rc0, gen(4, 'beta'), done(5)])
  const recO: SettleO = {
    acpToolCallIds: ['ra', 'rb'],
    toolSnapshot: (id) => tl.toolCallSnapshot(id),
    hasToolResult: (id) => tl.hasToolResult(id),
    shouldUpdateTool: (i) => tl.isRunning(i.id),
  }
  const rRec = await f.settleIt(pRec, recO)
  deq([tl.hasToolResult('ra'), tl.hasToolResult('rb')], [false, true])
  deq(toolOuts(rRec.items), ['ra:alpha'])
})

test('woken questions, rewritten question slots, phase transitions, and elicitation fault propagation', async (t) => {
  const f = await mkFix(t)
  const qRows = await qFix()
  await f.put(P, qRows.slice(0, 6))
  eq(await f.act(P), false)
  const chk = new EventEmitter()
  const q1 = once(chk, 'q')
  let ans: { answerText: string; declined: boolean } | undefined
  const s1 = f.start(P, {
    minStepIndex: -1,
    takeQuestionAnswer: () => (chk.emit('q'), ans),
  })
  await q1
  const q2 = once(chk, 'q')
  ans = { answerText: 'Opt 1', declined: false }
  await H.flushObs(s1.obs)
  await q2
  eq(s1.isDone(), false)
  await f.app(P, [qRows[6], done(7)])
  await H.flushObs(s1.obs)
  deq(
    [(await s1.run).status, hasType(s1.items, 'assistant_message')],
    ['completed', false],
  )

  const [pSlot, pFault] = ids(2)
  await f.put(pSlot, [usr(0, 'w'), ask(1, 'Orig?'), gen(2, 'A'), runR(3)])
  const qAns = H.sequenceDouble([
    () => ({ answerText: 'o', declined: false }),
    () => ({ answerText: 'repl', declined: false }),
  ])
  const s2 = f.start(pSlot, { takeQuestionAnswer: qAns })
  await s2.wait(3)
  await H.writeFileAtomic(
    f.path(pSlot),
    encode([usr(0, 'w'), ask(1, 'Repl?', 'rcall')]),
  )
  await H.flushObs(s2.obs)
  eq((await s2.run).status, 'completed')
  const rAns = toolOuts(s2.items).find((s) => s.startsWith('rcall:'))
  assert.match(String(rAns), /Answer:\nrepl$/)

  const mkN = () => new BrainNode(P, 'p', { allowInitialSpawnPrompt: false })
  const [n1, n2, rN, wN] = [mkN(), mkN(), mkN(), mkN()]
  ingAll(n1, [usr(1, 'a'), ask(2, 'P?'), gen(3, 'A'), msg(4, 'bg', 'd')])
  const pr = sysM(3, '[plan review due] R.')
  ingAll(n2, [usr(1, 'i'), done(2), pr, msg(4, 'bg', 'u')])
  deq([n1.wokeUp, n2.wokeUp], [false, false])

  await f.put(pFault, [usr(1, 'w')])
  const fault = Object.assign(new Error('step failed'), { code: 'EBUSY' })
  const boom = () => {
    throw fault
  }
  const fO = { isWakeupQuestionDeclined: () => true, onStep: boom }
  await assert.rejects(f.settle(pFault, fO), fault)

  const subs = [subAlive(C)]
  const spQ = tcs(11, [['invoke_subagent', 'sp'], qSpec('q', 'G?', ['Y'])])
  const gC = gen(12, JSON.stringify({ conversationId: C }))
  ingAll(rN, [usr(10, 's'), spQ, gC, usr(13, 'Y')])
  deq([rN.turnStartStep, rN.activeChildIds(subs, 9)], [10, [C]])
  ingAll(rN, [done(14), usr(15, 'new')])
  deq([rN.turnStartStep, rN.activeChildIds(subs, 14)], [15, []])

  const bgQ = tcs(33, [['run_command', 'b'], qSpec('q', 'C?', ['Y'])])
  ingAll(wN, [usr(30, 's'), done(31), msg(32, C, 'f'), bgQ, usr(34, 'Y')])
  deq([wN.turnStartStep, wN.wokeUp], [30, true])
})

test('wakeup billing suppression, low-priority kill notices, orphan GENERIC, spawn prompts, and hasPostRpcAcp gating', async (t) => {
  const f = await mkFix(t)
  const [pLow, pOrph, pIn, pHyb, pSp, cSp, gcSp, p16] = ids(8)
  const tid1 = `${pLow}/t3`
  const canTxt = bgRes(tid1, 'c', 'was canceled')
  const prio = { priority: 'MESSAGE_PRIORITY_LOW' }
  const ibL = { id: 'mk', sender: tid1, content: canTxt, ...prio }
  await F.writeInbox(f.root, pLow, ibL)
  const lowM = F.systemStep(8, tid1, canTxt, prio)
  const k6 = tc(6, 'manage_task', 'k', { Action: 'kill', TaskId: tid1 })
  const l0 = [usr(1, 'i'), ...bgCmd(2, 'b', tid1), rd(4, 'r'), gen(5, 'c')]
  await f.put(pLow, [...l0, k6, gen(7, 'k'), lowM, doneU(9, 'Fin', 100, 20)])
  const rL = await f.settle(pLow, { minStepIndex: 0 })
  deq([rL.wokeUp, rL.wakeupUsage], [undefined, undefined])

  const tO = `${pOrph}/l`
  await f.deliver(pOrph, tO, bgRes(tO, 'r'), true, 'ml')
  const o0 = [usr(1, 'r'), doneU(2, 'W', 10, 5), gen(3)]
  await f.put(pOrph, [...o0, msg(4, tO, bgRes(tO, 'r')), doneU(5, 'R', 20, 4)])
  const rO = await f.settle(pOrph, { minStepIndex: 0 })
  deq([rO.wokeUp, rO.wakeupUsage?.inputTokens], [true, 20])

  const t196 = `${pIn}/t196`
  await f.delBg(pIn, t196, 3, 'bg-196', 'm196', bgRes(t196, '42'))
  const w196 = INTR_TXT.slice(7)
  const p9 = { ...doneU(9, 'Done: 42.', 40, 5), thinking: 'S' }
  const in0 = [usr(1, 'r'), ...bgCmd(2, 'bg-196', t196), doneU(4, 'OK', 20, 3)]
  const in1 = [msg(5, t196, bgRes(t196, '42')), rd(6, 'fg-rd', '/o')]
  await f.put(pIn, [...in0, ...in1, gen(7, 'o'), sysWarn(8, w196), p9])
  const i196 = ['bg-196', 'fg-rd']
  const s196: SnRow[] = [['fg-rd', 'R', undefined, 'ACP']]
  const o196 = acpO(i196, 'OKDone: 42.', i196, s196, { minStepIndex: 0 })
  const r196 = await f.settleIt(pIn, o196)
  deq([r196.wokeUp, r196.wakeupUsage], [undefined, undefined])
  deq(termIds(r196.items), ['bg-196'])

  await f.deliver(pHyb, 'o1', '1', true)
  await f.deliver(pHyb, 'o2', '2', true)
  const h0 = [usr(20, 'h'), done(21, 'S'), msg(22, 'o1', '1')]
  const h1 = [doneU(23, 'OK', 30, 4, 5), msg(24, 'o2', '2')]
  await f.put(pHyb, [...h0, ...h1, doneU(25, 'OK', 0, 10, 50000)])
  const rH = await f.settle(pHyb, { minStepIndex: 19, foregroundText: 'SOK' })
  deq(rH.wakeupUsage, uTok(0, 10, 50000))

  await f.put(pSp, inv(cSp))
  await f.subagent(pSp, cSp)
  await f.sub(cSp, gcSp, 3, 'si')
  const sp0 = [sysM(0, 'Reminder'), msg(1, pSp, 'Audit'), ...sp2(gcSp, 2, 'si')]
  await f.put(cSp, [...sp0, done(4)])
  await f.put(gcSp, cRep(cSp, 'gc'))
  await f.deliver(cSp, gcSp, 'gc', true, 'gr')
  const wSp = await f.watch(cSp, 'child')
  const itsSp = H.eventsOf(wSp.ev, 'timeline.item').map((e) => e.item)
  const aud = itsSp.find((i) => i.id === 'child:step:1')
  deq(
    [aud, wSp.h.isRunning(), await f.act(pSp)],
    [{ type: 'user_message', id: 'child:step:1', text: 'Audit' }, true, true],
  )
  const runSp = f.settle(pSp, {
    signal: f.mkObs().abort.signal,
    minStepIndex: -1,
  })
  await f.deliver(pSp, cSp, 'fin', true, 'cr')
  await f.app(cSp, [msg(5, gcSp, 'gc'), ...rep(pSp, 'fin', 6)])
  await f.app(pSp, wake(5, cSp, 'fin'))
  eq((await runSp).status, 'completed')

  const rootN = new BrainNode(P, 'p', { allowInitialSpawnPrompt: false })
  deq(rootN.ingest(msg(0, C, 'w')), [])
  const cMsg = BS.countRowMessages(msg(0, C, 'w'), false)
  deq([rootN.consumedMessages, cMsg], [1, 1])
  const qN = new BrainNode(C, 'c')
  const qTxt =
    'Analyze:\nsender=t1 content=Task id "t1" finished with result:\nok'
  const qIt = { type: 'user_message', id: 'c:step:0', text: qTxt }
  deq(qN.ingest(sysM(0, `${mLine(1, P, qTxt)}\n${mLine(2, P, 'fu')}`)), [qIt])
  eq(qN.consumedMessages, 1)

  const tN = `${p16}/tn`
  const r16a = [usr(1, 'b'), ...bgCmd(2, 'c1', tN, { CommandLine: 'b' })]
  const r16b = [doneU(4, 'S.', 120, 5), msg(5, tN, bgRes(tN, 'ok'))]
  const r16c = [
    rd(6, 'r1', '/r'),
    gen(7, 'body'),
    pln(8, { inputTokens: 180, outputTokens: 2 }),
  ]
  await f.put(p16, [...r16a, ...r16b, ...r16c])
  const sn16: SnRow[] = [
    ['c1', 'run_command', { CommandLine: 'b' }],
    ['r1', 'read_file', { Path: '/r' }],
  ]
  const b16 = acpO(['c1', 'r1'], 'S.', ['c1', 'r1'], sn16, { minStepIndex: 0 })
  const intra = await f.settleIt(p16, { ...b16, hasPostRpcAcp: () => false })
  deq([intra.wokeUp, intra.wakeupUsage], [undefined, undefined])
  deq(toolOuts(intra.items), ['c1:ok', 'r1:body'])
  const post = await f.settle(p16, { ...b16, hasPostRpcAcp: () => true })
  deq([post.wokeUp, post.wakeupUsage], [true, uTok(180, 2)])
})

// ─── Section 8: Multi-Level Re-Wakeup Turn Isolation & RuntimeEpoch Fencing ──

test('re-waking children across turns isolates prior failed descendants and retry timeouts', async (t) => {
  const f = await mkFix(t)
  const [gc2, p2, c2] = ids(3)
  const pT1 = inv(C)
  const cT1: R[] = [msg(0, P, 'w'), ...sp2(G, 1, 'gc1'), done(3)]
  await f.put(P, pT1)
  await f.sub(P, C, 3, 'invoke')
  await f.put(C, cT1)
  await f.sub(C, G, 2, 'gc1')
  await f.put(G, cErr(C, 'GC1 crashed'))
  const w1 = await f.watch(C, 'child')
  ok(hasTurn(w1.ev, 'failed', { match: /GC1 crashed/ }))
  eq((await f.settle(P, { minStepIndex: -1 })).status, 'failed')

  await f.put(P, [...pT1, usr(5, 'go'), ...rep(C, 'w1', 6)])
  await f.del(C, P, 7, 'r6', { id: 'w1' })
  await f.sub(C, gc2, 6, 'gc2')
  await f.put(gc2, [msg(0, C, 's2'), cmd(1, 'cmd')])
  const cT2 = [...cT1, msg(4, P, 'w1'), ...sp2(gc2, 5, 'gc2')]
  await f.rewrite(C, [...cT2, ...rep(P, 'sg2', 7)])
  await f.deliver(P, C, 'sg2', true, 'cw1')
  await f.app(P, [msg(9, C, 'sg2'), ...rep(C, 'w2', 10)])
  await f.del(C, P, 11, 'r10', { id: 'w2' })
  await f.app(C, wake(10, P, 'w2'))
  eq(await f.act(P), true)
  const run1 = f.settle(P, { signal: f.mkObs().abort.signal, minStepIndex: 4 })
  await f.deliver(C, gc2, 'g2', true, 'g2d')
  await f.app(gc2, [gen(2, 'ok'), ...rep(C, 'g2', 3)])
  await f.deliver(P, C, 't2', true, 'cw2')
  await f.app(C, [msg(12, gc2, 'g2'), ...rep(P, 't2', 13)])
  await f.app(P, wake(13, C, 't2'))
  eq((await run1).status, 'completed')
  await w1.h.flush()
  deq([w1.h.isRunning(), await f.act(P)], [false, false])
  deq(tidStates(w1.ev), t12('failed', 'completed'))

  const p2T1: R[] = [...inv(c2), ...rep(c2, 'w1', 5)]
  await f.put(p2, p2T1)
  await f.wire(p2, c2, 3, 'invoke', [
    ...cDone(p2),
    msg(2, p2, 'w1'),
    oldIntr(3),
  ])
  await f.del(c2, p2, 6, 's1', { id: 'u1' })
  const w2 = await f.watch(c2, 'child', { retryMs: 40 })
  ok(hasTurn(w2.ev, 'failed', { turnId: 'child:turn:1' }))
  eq(
    (await f.settle(p2, { minStepIndex: -1, retryTimeoutMs: 40 })).stalled,
    true,
  )

  await f.put(p2, [...p2T1, usr(8, 't2'), ...rep(c2, 'w2', 9)])
  const o2 = {
    signal: f.mkObs().abort.signal,
    minStepIndex: 7,
    retryTimeoutMs: 40,
  }
  const run2 = f.settle(p2, o2)
  await f.del(c2, p2, 10, 's2', { id: 'u2' })
  await f.del(p2, c2, 6, 'sd', { id: 'cd' })
  await f.app(c2, [msg(4, p2, 'w2'), ...rep(p2, 'rec', 5)])
  await f.app(p2, wake(12, c2, 'rec'))
  eq((await run2).status, 'completed')
  await w2.h.flush()
  const a2 = await f.act(p2, { retryTimeoutMs: 40 })
  deq([w2.h.isRunning(), a2], [false, false])
  deq(tidStates(w2.ev), t12('failed', 'completed'))
})

test('nested Turn-2 replay, peer-woken settlement, stalled follow-up send_message, and parent/child error isolation', async (t) => {
  const f = await mkFix(t)
  const [gg1, gg2, peer, p2, c2, sib, stC, p3, c3] = ids(9)
  const sp2B = tcs(1, [
    ['invoke_subagent', 'sc'],
    ['invoke_subagent', 'sp'],
  ])
  const gC = gen(2, JSON.stringify({ conversationId: C }))
  const gP = gen(3, JSON.stringify({ conversationId: peer }))
  const p0 = [usr(0, 't1'), sp2B, gC, gP, done(4)]
  await f.put(P, [...p0, usr(5, 't2'), ...rep(C, 'wc2', 6)])
  const cR = [msg(0, P, 'ic'), ...sp2(G, 1, 'sg'), done(3)]
  await f.wire(P, C, 2, 'sc', [...cR, msg(4, P, 'wc2'), ...rep(G, 'wg2', 5)])
  await f.wire(P, peer, 3, 'sp', cDone(P))
  const gR = [msg(0, C, 'ig'), ...sp2(gg1, 1, 's1'), done(3)]
  const gR2 = [msg(4, C, 'wg2'), ...sp2(gg2, 5, 's2'), done(7)]
  await f.wire(C, G, 2, 'sg', [...gR, ...gR2])
  await f.wire(G, gg1, 2, 's1', cErr(G, 'gg1 fail'))
  await f.wire(G, gg2, 6, 's2', cDone(G))
  await f.del(C, P, 7, 'r6', { id: 'wc2' })
  await f.del(G, C, 6, 'r5', { id: 'wg2' })
  deq(tStates((await f.watch(G, 'gc')).ev), ['started', 'completed'])

  const pCol = H.createEventCollector()
  await f.watchRaw(f.root, peer, 'peer', pCol.emit, 5).ready
  await f.del(peer, C, 8, 'pc', { id: 'pm' })
  await f.app(peer, wake(2, C, 'ping'))
  await waitTurn(pCol, 'completed', { turnId: 'peer:turn:2' })

  const pT1: R[] = [
    usr(0, 't1'),
    ...sp2(c2, 1, 'sc'),
    ...sp2(sib, 3, 'ss'),
    done(5),
  ]
  await f.put(p2, pT1)
  await f.wire(p2, c2, 2, 'sc', cDone(p2))
  await f.wire(p2, sib, 4, 'ss', cDone(p2))
  const cW = await f.watch(c2, 'child', { pAct: () => true, retryMs: 40 })
  await f.del(c2, p2, 8, 'w1c', { id: 'w1' })
  await f.del(sib, p2, 10, 'wsc', { id: 'ws' })
  await f.deliver(p2, sib, 's2', true, 's2r')
  await f.app(sib, wake(2, p2, 'ws'))
  await f.del(c2, p2, 14, 'w2c', { id: 'w2', read: false })
  const p2a = [
    ...pT1,
    usr(6, 't2'),
    ...sd2(c2, 'w1', 7, 'w1c'),
    ...sd2(sib, 'ws', 9, 'wsc'),
  ]
  const p2b = [
    done(11),
    msg(12, sib, 's2'),
    ...sd2(c2, 'w2', 13, 'w2c'),
    done(15),
  ]
  await f.put(p2, [...p2a, ...p2b])
  await f.app(c2, [msg(2, p2, 'w1'), oldIntr(3)])
  const s2O = { minStepIndex: 5, retryTimeoutMs: 40, stallTimeoutMs: 200 }
  eq((await f.settle(p2, s2O)).stalled, true)
  await cW.h.flush()
  deq(tidStates(cW.ev), t12('completed', 'failed'))

  await f.wire(p2, stC, 17, 'sst', [msg(0, p2, 'ist'), oldIntr(1)])
  await f.del(stC, p2, 19, 'fuc', { id: 'fu', read: false })
  await f.app(p2, [...sp2(stC, 16, 'sst'), ...sd2(stC, 'fu', 18, 'fuc')])
  const wSt = await f.watch(stC, 'st', { pAct: () => false, retryMs: 40 })
  deq(tStates(wSt.ev), ['started', 'failed'])

  await f.put(p3, inv(c3))
  await f.wire(p3, c3, 3, 'inv', cDone(p3))
  eq(await f.act(p3), false)
  await f.del(c3, p3, 7, 'r6', { id: 'w2m' })
  await f.app(c3, [msg(2, p3, 't2'), runR(3)])
  await f.put(p3, [
    ...inv(c3),
    usr(5, 't2'),
    ...rep(c3, 't2', 6),
    err(9, 'Parent crashed'),
  ])
  eq(await f.act(p3), true)
  await f.app(c3, [...dCron(4, 'd1', `${c3}/t5`), done(6)])
  deq([await f.act(p3), await f.actD(p3)], [false, true])
  await f.app(p3, [msg(10, 'system', R_ALL)])
  eq(await f.actD(p3), false)
})

test('watchBrain turnFloor preserves child retry/fatal errors on reports, same-turn wakeups, and unwoken Turn-1 siblings', async (t) => {
  const f = await mkFix(t)
  t.mock.timers.enable({ apis: ['Date'], now: 1_000_000 })
  const [c1, c2, p3, c3, p4, c4, gc4, oldGc] = ids(8)

  await f.wire(P, c1, 2, 'sc', [msg(0, P, 'w'), intr(1)])
  await f.sub(c1, G, 2, 'sg')
  const w1 = await f.watch(c1, 'c', { poll: 60_000, retryMs: 200 })
  await f.app(c1, [msg(2, G, 'late')])
  await w1.h.flush()
  eq(w1.h.isRunning(), true)
  t.mock.timers.tick(200)
  await w1.h.flush()
  deq([w1.h.isRunning(), hasTurn(w1.ev, 'failed')], [false, true])

  const c2R = [msg(0, P, 'w'), err(1, 'Fatal child'), msg(2, G, 'late')]
  await f.wire(P, c2, 2, 'sc', c2R)
  await f.sub(c2, G, 2, 'sg')
  const w2 = await f.watch(c2, 'c', { poll: 50 })
  ok(hasTurn(w2.ev, 'failed', { exact: 'Fatal child' }))

  const p3a = [usr(0, 't1'), done(1), usr(2, 't2'), ...rep(c3, 'w1', 3)]
  await f.put(p3, [...p3a, ...rep(c3, 'w2', 6)])
  const c3a = [...cDone(p3), msg(2, p3, 'first'), err(3, 'same-turn fatal')]
  await f.wire(p3, c3, 0, 'sp', [...c3a, msg(4, p3, 'second')])
  await f.del(c3, p3, 4, 'first')
  await f.del(c3, p3, 7, 'second')
  const w3 = await f.watch(c3, 'c', { poll: 50 })
  ok(hasTurn(w3.ev, 'failed', { exact: 'same-turn fatal' }))

  const p4a = [
    ...inv(c4),
    usr(5, 't2'),
    ...rep(c4, 'tag', 6),
    ...rep(c4, 'untag', 9),
  ]
  await f.put(p4, [...p4a, done(12), usr(13, 't3'), done(14)])
  const c4a = [
    msg(0, p4, 'i'),
    ...sp2(gc4, 1, 'inv'),
    done(4),
    msg(5, p4, 'tag'),
  ]
  const c4b = [msg(6, p4, 'untag'), ...rep(gc4, 'gct2', 7), done(10)]
  await f.wire(p4, c4, 2, 'inv', [...c4a, ...c4b])
  await f.del(c4, p4, 7, 'sc1', { id: 't2c' })
  await f.deliver(c4, p4, 'untag', true, 'u2c')
  const gc4a = [msg(0, c4, 'igc'), ...sp2(oldGc, 1, 'iold'), done(4)]
  await f.wire(c4, gc4, 2, 'inv', [...gc4a, ...wake(5, c4, 'gct2')])
  await f.del(gc4, c4, 8, 'sgc', { id: 'wgc' })
  await f.wire(gc4, oldGc, 2, 'iold', cErr(gc4, 'old fail'))
  const w4a = await f.watch(gc4, 'gc', { poll: 50 })
  deq([hasTurn(w4a.ev, 'completed'), hasTurn(w4a.ev, 'failed')], [true, false])
  w4a.h()

  await f.app(p4, [...rep(c4, 'w3', 15), done(18)])
  await f.del(c4, p4, 16, 'sc3', { id: 't3c' })
  await f.app(c4, wake(11, p4, 'w3'))
  const w4b = await f.watch(gc4, 'gc2', { poll: 50, pAct: () => true })
  deq([hasTurn(w4b.ev, 'completed'), hasTurn(w4b.ev, 'failed')], [true, false])
})

test('isWokenActive and captureRuntimeEpoch fence pre-restart artifacts across drained wakeups, O_TRUNC, and no-LF tails', async (t) => {
  const f = await mkFix(t)
  const wRows: R[] = [usr(0, 's'), done(1), msg(2, C, 'wake'), runR(3)]
  const wN = new BrainNode(P, 'p')
  ingAll(wN, wRows)
  deq([wN.isWokenWorking(), wN.isWokenActive()], [false, true])
  await f.put(P, wRows)
  await f.deliver(P, C, 'wake', true, 'mw')
  eq(await f.act(P), true)

  const [staleP, racedC, pMon, pNoLf] = ids(4)
  const chkSettleEp = async (id: string, ep: Ep) => {
    const r = await f.settle(id, { stallTimeoutMs: 50, runtimeEpoch: ep })
    deq([await f.actD(id, ep), r.status], [false, 'completed'])
  }
  await f.put(C, cRun(staleP))
  await f.sub(staleP, C, 1, 'i1')
  await f.sub(staleP, racedC, 99, 'ir')
  await f.deliver(staleP, C, 'unread', false, 'mu')
  await f.deliver(staleP, C, 'deficit', true, 'md')
  const c1Sp: TcSpec = [
    'schedule',
    'c1',
    { CronExpression: '0 * * * *', Prompt: 'p', IsDaemon: true },
  ]
  const oldT = tcs(1, [['run_command', 'b1'], c1Sp, ['invoke_subagent', 'i1']])
  const st0 = [
    usr(0, 'old'),
    oldT,
    bg(2, `${staleP}/t1`),
    bg(3, `${staleP}/t2`),
  ]
  await f.put(staleP, [...st0, gen(4, `L ${C}`), done(5)])
  eq(await f.actD(staleP), true)
  const ep = await B.captureRuntimeEpoch(f.root, staleP)
  chkEp(ep, 5, ['md', 'mu'], [C, racedC])
  eq(await f.actD(staleP, ep), false)
  await f.deliver(staleP, C, 'unread', true, 'mu')
  await chkSettleEp(staleP, ep)
  await f.app(staleP, [usr(6, 't1'), ...wake(7, C, 'unread')])
  await f.deliver(staleP, C, 'fresh', true, 'mf')
  eq(await f.actD(staleP, ep), true)
  await f.app(staleP, wake(9, C, 'fresh'))
  await chkSettleEp(staleP, ep)
  await f.app(staleP, [...dCron(11, 'cn', `${staleP}/t3`), done(13)])
  eq(await f.act(staleP, { includeDaemons: false, runtimeEpoch: ep }), false)
  eq(await f.actD(staleP, ep), true)

  await f.sub(pMon, C, 1, 'i1')
  await f.deliver(pMon, C, 'old', true, 'mr')
  await f.deliver(pMon, C, 'unread', false, 'mu')
  const monRows = [usr(1, 'old'), ...wake(2, C, 'old')]
  await f.put(pMon, monRows)
  const ep1 = await B.captureRuntimeEpoch(f.root, pMon)
  await f.rewrite(pMon, monRows, async () => {
    const o = { minAfterStep: ep1!.afterStepIndex, previous: ep1 }
    chkEp(await B.captureRuntimeEpoch(f.root, pMon, o), 3, ['mr', 'mu'], [C])
  })

  await f.deliver(pNoLf, C, 'late', true, 'ml')
  await f.put(pNoLf, [usr(1, 'old'), done(2)])
  await fs.appendFile(f.path(pNoLf), JSON.stringify(msg(3, C, 'late')))
  const epLf = await B.captureRuntimeEpoch(f.root, pNoLf)
  chkEp(epLf, 3, ['ml'], [])
  await fs.appendFile(f.path(pNoLf), '\n' + encode([usr(4, 'next'), done(5)]))
  await chkSettleEp(pNoLf, epLf)
  await f.deliver(pNoLf, C, 'after', true, 'ma')
  eq(await f.actD(pNoLf, epLf), true)
  await f.app(pNoLf, wake(6, C, 'after'))
  eq(await f.actD(pNoLf, epLf), false)
})

test('openBrainTurn handoff preserves monotonic lastStep, pre-turn consumedMessages, and minStepIndex floor', async (t) => {
  const f = await mkFix(t)
  const [p1, p2, p3, p4] = ids(4)
  const base = {
    root: f.root,
    sessionId: 'p',
    onItem: () => {},
    autostart: false,
    pollIntervalMs: 5,
  }
  const open = (nativeId: string, ex: Partial<B.OpenBrainTurnOptions> = {}) =>
    B.openBrainTurn({ ...base, nativeId, ...ex })

  const s1: [number, boolean | undefined][] = []
  const h1 = open(p1, { onStep: (s, c) => s1.push([s, c]) })
  await f.put(p1, [usr(0, 'a')])
  await h1.poll()
  await f.app(p1, [runR(1)])
  await h1.poll()
  const r1 = await h1.settle({ readHiddenError: async () => 'hidden boom' })
  deq([r1.status, r1.error, s1.at(-1)?.[0]], ['failed', 'hidden boom', 1])

  const s2: [number, boolean | undefined][] = []
  const h2 = open(p2, { onStep: (s, c) => s2.push([s, c]) })
  await f.put(p2, [usr(0, 'a')])
  await h2.poll()
  await f.app(p2, [done(1)])
  deq([(await h2.settle()).status, s2.at(-1)?.[0]], ['completed', 1])

  const h3 = open(p3)
  const r3Rows = [
    usr(0, 't1'),
    doneU(1, 'o', 50, 5),
    err(2, 'old'),
    usr(3, 't2'),
  ]
  await f.put(p3, [...r3Rows, done(4)])
  await h3.poll()
  const r3 = await h3.settle({ minStepIndex: 2 })
  deq([r3.status, r3.lastStepUsage], ['completed', undefined])

  await f.deliver(p4, C, 'w1', true, 'm1')
  await f.put(p4, [usr(0, 't1'), done(1), msg(2, C, 'w1'), done(4)])
  const { obs } = f.mkObs()
  const h4 = open(p4, { minStepIndex: 4, reader: obs, pollIntervalMs: 1 })
  await h4.poll()
  const o4 = { transcriptGraceMs: 500, stallTimeoutMs: 250 }
  const p4Run = alive(h4.settle(o4)).finally(() => obs.finish())
  await obs.poll()
  await f.app(p4, [usr(5, 't2'), done(6)])
  await obs.poll()
  const r4 = await p4Run
  deq([r4.status, r4.stalled], ['completed', undefined])
})
