import assert from 'node:assert/strict'
import { EventEmitter, once } from 'node:events'
import { join } from 'node:path'
import { test, type TestContext } from 'node:test'
import type { ProviderEvent as Ev } from '@getpaseo/plugin/server/provider'
import * as B from '../server/brain.ts'
import * as BS from '../server/brain-store.ts'
import { Timeline } from '../server/mapping.ts'
import * as F from './brain-fixtures.ts'
import { allEq, deferred, deq, eq, writeFileAtomic } from './helpers.ts'

const { BrainNode } = B
const { RETRY_IDLE_TIMEOUT_MS: R_MS, StepDedupe, TranscriptReader } = BS
const { errorStep: err, genericStep: gen, plannerStep: pln } = F
const { systemStep: sys, userStep: usr, writeTranscript: wrT } = F
const { parent: P, child: C } = F
const T0 = 1_700_000_000_000
const mkIb = (c = 0): BS.InboxState => ({
  messages: [],
  readIds: new Set(),
  unconsumedHighPriority: [],
  consumedNonUserCount: c,
  stepCallIds: new Map(),
})
const ib0 = mkIb()
const sysE = (s: number, t: string, o?: Parameters<typeof err>[2]): F.Row =>
  err(s, t, { source: 'SYSTEM', status: 'DONE', field: 'error', ...o })
const warn = (s: number, n = 1, createdAt?: string): F.Row =>
  sysE(s, `API error (attempt ${n}): request failed: timeout`, { createdAt })
const quiet = (s: number, ex?: Partial<F.Row>): F.Row => ({
  ...pln(s, { thinking: 'No reply' }),
  source: 'MODEL',
  ...ex,
})
const cmd = (s: number, id: string): F.Row =>
  pln(s, { toolCalls: [{ id, name: 'run_command', args: {} }] })
const sp = (cid: string): F.Row[] => [
  usr(0, 's'),
  pln(1, { toolCalls: [{ id: 'inv', name: 'invoke_subagent', args: {} }] }),
  gen(2, JSON.stringify({ conversationId: cid })),
  quiet(3),
]
const ing = (n: B.BrainNode, rows: readonly F.Row[], at?: number) => {
  for (const r of rows) n.ingest(r, at)
}
const rIng = (n: B.BrainNode, r: readonly F.Row[]) => {
  n.reset(ib0, [])
  ing(n, r)
}
type W = { h: { isRunning(): boolean }; ev: Ev[] }
const chkW = (w: W, run: boolean, re?: RegExp) => {
  const f = w.ev.some(
    (e) =>
      e.type === 'session.turn' &&
      e.state === 'failed' &&
      (!re || re.test(e.error?.message ?? '')),
  )
  deq([w.h.isRunning(), f], [run, !run])
}
async function mkFix(t: TestContext) {
  const f = await F.fixture()
  t.after(() => f.close())
  const subO = { spawnStepIndex: 2, spawnCallId: 'inv', skipInit: true }
  const U = undefined
  return {
    root: f.root,
    addSub: (p: string, c: string) => F.writeSubagent(f.root, p, c, subO),
    watchC: async (cid: string, poll = 60_000, ms?: number) => {
      const ev: Ev[] = []
      const h = B.watchBrain(
        f.root,
        cid,
        'c',
        (e) => ev.push(e),
        poll,
        U,
        U,
        ms,
      )
      t.after(() => h())
      await h.ready
      return { h, ev }
    },
  }
}
function retryRes(row: F.Row) {
  const p = new BrainNode('p')
  p.project(cmd(0, 'p'))
  return [BS.isRetryWarning(row), p.project(row), p.hasPending()]
}
const fatalRes = (row: F.Row) => [
  BS.isRetryWarning(row),
  new BrainNode('p').project(row)[0].type,
]
function chkExp(
  t: TestContext,
  n: B.BrainNode,
  ms: number,
  re: RegExp,
  mid?: () => void,
) {
  t.mock.timers.tick(ms - 1)
  eq(n.failure(), undefined)
  mid?.()
  t.mock.timers.tick(1)
  assert.match(n.failure()!, re)
}
function chkProg(t: TestContext, row: F.Row) {
  const n = new BrainNode(P)
  ing(n, [cmd(1, 'p'), warn(2), row])
  eq(n.retryPending(), false)
  t.mock.timers.tick(R_MS + 1)
  eq(n.failure(), undefined)
}

test('quiet DONE completes and clears warnings while RUNNING/errors do not, and owns wakeup', () => {
  const n = new BrainNode(P)
  ing(n, [usr(1), quiet(2)])
  deq([n.foregroundIdleReached, n.isSettled(ib0)], [true, true])
  n.ingest(warn(3))
  deq([n.retryPending(), n.isSettled(ib0)], [true, false])
  n.ingest(quiet(4, { status: 'RUNNING' }))
  deq([n.retryPending(), n.isSettled(ib0)], [true, false])
  n.ingest(quiet(5))
  deq([n.retryPending(), n.isSettled(ib0)], [false, true])
  const e7 = err(7, 'Denied', { status: 'ERROR', field: 'content' })
  ing(n, [warn(6, 2), e7])
  deq([n.failure(), n.isSettled(ib0)], ['Denied', false])

  const w = new BrainNode(P)
  ing(w, [...sp(C), sys(5, C, 'rep')])
  const its = w.ingest(quiet(6, { content: 'Rep.' }))
  const hasMsg = its.some((i) => i.type === 'assistant_message')
  deq([w.wokeUp, hasMsg, w.isSettled(ib0)], [true, true, true])
})

test('retry classification accepts only observed system warning forms and explicit attempt prefixes', () => {
  const r3 = 'Your previous response bad\nRetries remaining: 3'
  const r1 = 'Your previous response blocked:\r\nRetries remaining: 1'
  const emp =
    'model output error: model output must contain either output text or tool calls, these cannot both be empty, please try again'
  const strm =
    'The stream was interrupted. Please continue the task you were working on.'
  const prob =
    'There was a problem. \nError Message: bad args \nRetries remaining: 2'
  const w2 = {
    ...warn(1),
    content: 'Error: API error (attempt 2): unavailable',
  }
  const okRows = [warn(1), w2, sysE(1, emp), sysE(1, strm)]
  const okRows2 = [
    { ...sysE(1, r3), content: null },
    sysE(1, r1, { source: null }),
    sysE(1, prob),
  ]
  allEq([...okRows, ...okRows2].map(retryRes), [true, [], true])
  const b0 = { ...warn(1), status: 'ERROR' }
  const b1 = { ...warn(1), source: 'MODEL' }
  const b2 = 'model output error: generic::unavailable: please try again'
  const b3 = 'Your previous response bad\nRetries remaining: 0'
  const b4 = 'Your previous response bad\nRetries remaining: 2 extra'
  const b5 = 'Quoted: Your previous response bad\nRetries remaining: 2'
  const bad1 = [
    b0,
    b1,
    sysE(1, 'API error (attempt 0): bad'),
    sysE(1, 'API error (attempt 1):'),
  ]
  const bad2 = ['quoted API error (attempt 1): net', b2, b3, b4, b5].map((s) =>
    sysE(1, s),
  )
  allEq([...bad1, ...bad2].map(fatalRes), [false, 'error'])
})

test('distinct attempts refresh bounded retry silence while duplicates and historical timestamps expire', (t) => {
  t.mock.timers.enable({ apis: ['Date'], now: 1_000_000 })
  const n = new BrainNode(P)
  n.ingest(warn(1, 1))
  t.mock.timers.tick(121_000)
  eq(n.failure(), undefined)
  n.ingest(warn(2, 2))
  t.mock.timers.tick(185_000)
  eq(n.failure(), undefined)
  n.ingest(warn(3, 3))
  chkExp(t, n, R_MS, /attempt 3.*No retry recovery/, () => n.ingest(warn(3, 3)))
  eq(n.isSettled(ib0), false)

  const h = new BrainNode(P)
  const iso = (d: number) => new Date(Date.now() - d).toISOString()
  ing(h, [warn(1, 1, iso(1_000_000)), warn(2, 2, iso(500_000))])
  eq(h.failure(), undefined)
  t.mock.timers.tick(400_000)
  assert.match(h.failure()!, /attempt 2/)
  h.ingest(quiet(3))
  deq([h.failure(), h.isSettled(ib0)], [undefined, true])
})

test('superseded tool calls cancel, progress releases retry, and denied wakeup tools settle', (t) => {
  t.mock.timers.enable({ apis: ['Date'], now: 1_000_000 })
  const p = new BrainNode('p')
  const tl = new Timeline('p')
  const first = p.project(cmd(1, 'old'))
  eq(first.length, 1)
  tl.track(first[0])
  p.project(warn(2))
  const repl = p.project(cmd(3, 'new'))
  const can = repl.find((i) => i.type === 'tool_call' && i.callId === 'old')
  assert.ok(can?.type === 'tool_call')
  deq([can.status, can.id], ['canceled', first[0].id])
  eq(repl.length, 2)
  tl.track(repl[0])
  tl.track(repl[1])
  const doneItem = p.project(gen(4, 'ok'))
  eq(doneItem.length, 1)
  tl.track(doneItem[0])
  deq(tl.terminalize('completed'), [])

  chkProg(t, cmd(3, 'new'))
  chkProg(t, gen(3, 'ok'))
  const u = new BrainNode(P)
  ing(u, [warn(1), gen(2, 'orphan')])
  eq(u.retryPending(), true)
  u.ingest(usr(3))
  eq(u.retryPending(), false)

  const w = new BrainNode(P)
  const mix = `<SYSTEM_MESSAGE>\nPlan mode is off: X.\n[Message] sender=${C} priority=MESSAGE_PRIORITY_HIGH content=r\n</SYSTEM_MESSAGE>`
  const s3 = { step_index: 3, type: 'SYSTEM_MESSAGE', content: mix }
  ing(w, [usr(1), quiet(2), s3])
  w.bindToolCallIds(['call-d'])
  w.ingest(cmd(5, 'call-d'))
  deq([w.promptPhase, w.wokeUp], ['woken', true])
  w.settleAbortedDenial(new Set(['call-d']))
  const got = [w.promptPhase, w.isWokenWorking(), w.isSettled(mkIb(1))]
  deq(got, ['foreground_idle', false, true])
})

test('observedAt clamps future mtimeMs, survives reset(), refreshes on mutation, and prunes deleted steps', (t) => {
  const t0 = 2_000_000
  t.mock.timers.enable({ apis: ['Date'], now: t0 })
  const n = new BrainNode(P)
  n.ingest(warn(1, 1), t0 + 600_000)
  chkExp(t, n, R_MS, /attempt 1.*No retry recovery/)

  const rw = new BrainNode(P)
  const r1 = [usr(1), warn(2, 1)]
  const r2 = [usr(1), warn(2, 2)]
  ing(rw, r1, t0 + R_MS - 300_000)
  const mid = () => (rIng(rw, r1), eq(rw.failure(), undefined))
  chkExp(t, rw, R_MS - 300_000, /attempt 1.*No retry recovery/, mid)
  rw.pruneRetrySteps(new Set())
  rIng(rw, r1)
  assert.match(rw.failure()!, /attempt 1.*No retry recovery/)
  rIng(rw, r2)
  chkExp(t, rw, R_MS, /attempt 2.*No retry recovery/)
  rw.pruneRetrySteps(new Set([1]))
  rIng(rw, r2)
  chkExp(t, rw, R_MS, /attempt 2.*No retry recovery/)
})

test('initial reads anchor timestamp-less warnings to file mtimeMs and O_TRUNC rewrites preserve deadlines', async (t) => {
  const { root, addSub, watchC } = await mkFix(t)
  const live = '33333333-3333-4333-8333-333333333333'
  const cRows = [sys(0, P, 'w'), warn(1, 1)]
  t.mock.timers.enable({ apis: ['Date'], now: T0 })
  await wrT(root, P, sp(C))
  await addSub(P, C)
  await wrT(root, C, cRows, { mtime: new Date(T0 - 20 * 60_000) })
  eq(await B.hasActiveBackgroundWork(root, P), false)

  const w1 = await watchC(C, 5)
  chkW(w1, false, /attempt 1.*No retry recovery/s)
  w1.h()
  const opts = { minStepIndex: -1, pollIntervalMs: 5 }
  const s = await B.settleBrainTurn(root, P, 'p', () => {}, opts)
  deq([s.status, s.stalled], ['failed', true])

  await wrT(root, live, cRows, { mtime: new Date(T0) })
  const w2 = await watchC(live, 60_000, 10_000)
  eq(w2.h.isRunning(), true)
  t.mock.timers.tick(6_000)
  await wrT(root, live, cRows)
  await w2.h.flush()
  eq(w2.h.isRunning(), true)
  t.mock.timers.tick(4_100)
  await w2.h.flush()
  chkW(w2, false)
})

function stepReader(n: number) {
  const arr = Array.from({ length: n }, () => deferred<void>())
  const rel = Array.from({ length: n }, () => deferred<void>())
  class R extends TranscriptReader {
    private i = 0
    override async read(r: string, s: string) {
      const k = this.i++
      if (k > 0 && k <= arr.length) {
        arr[k - 1].resolve()
        await rel[k - 1].promise
      }
      return super.read(r, s)
    }
  }
  const step = async (i: number, fn?: () => unknown) => (
    await arr[i].promise,
    await fn?.(),
    rel[i].resolve()
  )
  return { reader: new R(), step, rel }
}

test('settleChildren handles ENOENT -> appeared and torn initial reads without latching initialReadDone', async (t) => {
  const { root, addSub, watchC } = await mkFix(t)
  const pId = '55555555-5555-4555-8555-555555555555'
  const cId = '66666666-6666-4666-8666-666666666666'
  const torn = '77777777-7777-4777-8777-777777777777'
  const ac = new AbortController()
  let pend: Promise<unknown> | undefined
  t.after(async () => (ac.abort(), await pend?.catch(() => undefined)))
  t.mock.timers.enable({ apis: ['Date'], now: T0 })
  await wrT(root, pId, sp(cId))
  await addSub(pId, cId)
  const { reader, step, rel } = stepReader(4)
  const ev = new EventEmitter()
  const seen3 = once(ev, '3')
  const onStep = (s: number) => ev.emit(String(s))
  const o0 = { minStepIndex: -1, pollIntervalMs: 1, retryTimeoutMs: 10_000 }
  const o = { ...o0, reader, signal: ac.signal, onStep }
  const run = B.settleBrainTurn(root, pId, 'p', () => {}, o)
  pend = run
  await seen3
  const cRows = [sys(0, pId, 'w'), warn(1, 1)]
  await step(0, () => wrT(root, cId, cRows))
  await step(1, () => (t.mock.timers.tick(6_000), wrT(root, cId, cRows)))
  await step(2, () => t.mock.timers.tick(4_100))
  rel[3].resolve()
  const s = await run
  pend = undefined
  deq([s.status, s.stalled], ['failed', true])
  assert.match(s.error ?? '', new RegExp(`Subagent ${cId} failed`))

  const exp = new Date(T0 - 20 * 60_000)
  const tPath = join(root, torn, '.system_generated/logs/transcript_full.jsonl')
  const part = JSON.stringify(sys(0, pId, 'w')).slice(0, 20)
  await writeFileAtomic(tPath, part, exp)
  const w = await watchC(torn)
  eq(w.h.isRunning(), true)
  await wrT(root, torn, cRows, { mtime: exp })
  await w.h.flush()
  chkW(w, false, /attempt 1.*No retry recovery/s)
})

test('StepDedupe re-delivers in-place error/source mutations and turn floors fence retry/fatal state', (t) => {
  const d = new StepDedupe()
  const r3 = 'Your previous response bad\nRetries remaining: 3'
  const b = { ...sysE(4, r3), content: null }
  const f = { ...b, error: 'Fatal' }
  const rows = [b, { ...b }, f, { ...f }, { ...f, source: 'MODEL' }]
  const got = rows.map((r) => d.fresh(r))
  deq(got, [true, false, true, false, true])
  const now = 2_000_000
  t.mock.timers.enable({ apis: ['Date'], now })
  const drop = new BrainNode(P)
  drop.ingest(warn(2, 1), now - R_MS)
  assert.match(drop.failure()!, /No retry recovery/)
  drop.advanceTurnFloor(2)
  rIng(drop, [warn(2, 1)])
  eq(drop.failure(), undefined)

  const fat = new BrainNode(P)
  const e3 = { step_index: 3, type: 'ERROR_MESSAGE', content: 'fatal' }
  const s4 = { step_index: 4, type: 'SYSTEM_MESSAGE', content: 'bg' }
  ing(fat, [e3, s4])
  eq(fat.failure(), 'fatal')
  fat.advanceTurnFloor(4)
  eq(fat.failure(), undefined)

  const fr = new BrainNode(P)
  fr.advanceTurnFloor(4)
  fr.ingest(warn(5, 2))
  chkExp(t, fr, R_MS, /attempt 2.*No retry recovery/)
})

const openTurn = (
  root: string,
  nativeId: string,
  reader?: BS.TranscriptReader,
) =>
  B.openBrainTurn({
    root,
    nativeId,
    sessionId: 'p',
    onItem: () => {},
    reader,
    autostart: false,
    pollIntervalMs: 1,
  })

async function prepLong(t: TestContext, root: string, id: string) {
  const sr = stepReader(4)
  await wrT(root, id, [usr(0, 's')], { mtime: new Date(T0) })
  const h = openTurn(root, id, sr.reader)
  await h.poll()
  t.mock.timers.tick(R_MS + 60_000)
  await wrT(root, id, [warn(1, 1)], { append: true })
  return { h, ...sr }
}

async function settleLong(
  root: string,
  id: string,
  h: B.BrainTurnHandle,
  sr: ReturnType<typeof stepReader>,
  k: number,
  signal: AbortSignal,
) {
  let settled = false
  const p = h.settle({ signal }).then((r) => ((settled = true), r))
  await sr.step(k, () => {})
  await sr.step(
    k + 1,
    () => (eq(settled, false), wrT(root, id, [quiet(2)], { append: true })),
  )
  sr.rel[k + 2].resolve()
  eq((await p).status, 'completed')
}

test('openBrainTurn handoff keeps initial mtimeMs for historical warnings without backdating new ones', async (t) => {
  const { root } = await mkFix(t)
  const ac = new AbortController()
  t.after(() => ac.abort())
  t.mock.timers.enable({ apis: ['Date'], now: T0 })

  const l1 = await prepLong(t, root, P)
  l1.rel[0].resolve()
  await l1.h.poll()
  await settleLong(root, P, l1.h, l1, 1, ac.signal)

  const l2 = await prepLong(t, root, C)
  await settleLong(root, C, l2.h, l2, 0, ac.signal)

  const old = { mtime: new Date(T0 - 20 * 60_000) }
  await wrT(root, F.grandchild, [usr(0, 's'), warn(1, 1)], old)
  const h3 = openTurn(root, F.grandchild)
  await h3.poll()
  const s3 = await h3.settle()
  deq([s3.status, s3.stalled], ['failed', true])
})
