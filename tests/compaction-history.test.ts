import assert from 'node:assert/strict'
import { test, type TestContext as TCtx } from 'node:test'
import {
  ProviderEventSchema as EvSchema,
  type ProviderEvent as PEv,
  type ProviderTimelineItem as PItem,
} from '@getpaseo/plugin/server/provider'
import type { SessionNotification } from '@agentclientprotocol/sdk/unstable'
import { BrainNode, bindAcpTools } from '../server/brain.ts'
import { mergeCompactionHistory as merge } from '../server/history.ts'
import {
  checkpointStep as cpS,
  genericStep as gen,
  plannerStep as pln,
  systemStep as sys,
  userStep as usr,
  writeInbox as wrIb,
  writeSubagent as wrSub,
  writeTranscript as wr,
  type Row,
} from './brain-fixtures.ts'
import {
  createSessionHarness as mkH,
  deq,
  eq,
  eventsOf,
  toolCalls as allT,
} from './helpers.ts'

type Upd = SessionNotification['update']
type TC = Extract<Upd, { sessionUpdate: 'tool_call' }>
type TI = Extract<PItem, { type: 'tool_call' }>
type Spec = { id?: string; name: string; args?: unknown }
type Rec = Record<string, unknown>
type Meta = readonly { stepIndex: number; callId: string }[]
type RpO = { history?: 'replay' | 'skip'; child?: readonly Row[]; meta?: Meta }
type RdO = {
  fp?: string
  off?: number
  err?: string
  st?: 'completed' | 'failed'
}

const NATIVE = '11111111-1111-4111-8111-111111111111'
const CHILD = '22222222-2222-4222-8222-222222222222'
const CP_TS = '2026-01-01T00:00:01Z'
const RID = 'read-example'
const EX = '/example'
const BR = 'Brain recovered'
const cp = (s: number, ex: Row = {}) => cpS(s, { created_at: CP_TS, ...ex })
const ch = (
  k: 'agent_message' | 'user_message' | 'agent_thought',
  text: string,
) => ({ sessionUpdate: `${k}_chunk`, content: { type: 'text', text } }) as Upd
const txt = (t: string) => ch('agent_message', t)
const uCh = (t: string) => ch('user_message', t)
const thCh = (t: string) => ch('agent_thought', t)
const tc = (toolCallId: string, title: string, ex: Rec = {}): TC =>
  ({
    sessionUpdate: 'tool_call',
    toolCallId,
    title,
    status: 'completed',
    ...ex,
  }) as TC
const tcu = (toolCallId: string, ex: Rec): Upd =>
  ({ sessionUpdate: 'tool_call_update', toolCallId, ...ex }) as Upd
const rd = (id: string, Path: string, out?: unknown, ex: Rec = {}) =>
  tc(id, 'read_file', {
    rawInput: { Path },
    ...(out !== undefined && { rawOutput: out }),
    ...ex,
  })
const readCall = rd(RID, EX, 'read')
const wrap = (...m: Upd[]) => [txt('BEFORE'), ...m, txt('AFTER')]
const pC = (s: number, toolCalls: readonly Spec[], ex?: Row) =>
  pln(s, { toolCalls, ...ex })
const p1 = (s: number, name: string, args: unknown, ex?: Row) =>
  pC(s, [{ name, args }], ex)
const p1i = (
  s: number,
  id: string,
  name: string,
  args: unknown,
  content?: string,
) => pC(s, [{ id, name, args }], content ? { content } : undefined)
const pR = (s: number, id?: string, Path = '/brain') =>
  pC(s, [{ ...(id ? { id } : {}), name: 'read_file', args: { Path } }])
const sysM = (s: number, b: string): Row => ({
  step_index: s,
  type: 'SYSTEM_MESSAGE',
  status: 'DONE',
  content: `<SYSTEM_MESSAGE>\n${b}\n</SYSTEM_MESSAGE>`,
})
const uReq = (s: number, b: string, ex?: Row) =>
  usr(
    s,
    `<USER_REQUEST>\n${b}\n</USER_REQUEST>\n<ADDITIONAL_METADATA>\nt\n</ADDITIONAL_METADATA>`,
    {
      status: 'DONE',
      ...ex,
    },
  )
const bgRun = (s: number, id: string, st: 'RUNNING' | 'WAITING' = 'RUNNING') =>
  gen(s, `Tool is running as a background task with task id: ${id}`, st)
const bgFin = (s: number, id: string) =>
  sys(s, id, `Task id "${id}" finished with result:\npass`)
const bRead: Row[] = [pR(3, RID, EX), gen(4, 'read')]
const base: Row[] = [pln(1, 'BEFORE'), cp(2), ...bRead, pln(5, 'AFTER')]
const tl = (evs: readonly PEv[]) => eventsOf(evs, 'timeline.item', 's')
const byT = (it: readonly PItem[], k: string) => it.filter((i) => i.type === k)
const lbls = (evs: readonly PEv[]) =>
  tl(evs).map(({ item: i }) =>
    i.type === 'assistant_message' ? i.text : i.type,
  )
const eqL = (evs: readonly PEv[], exp: string) => eq(lbls(evs).join('|'), exp)
const rTools = (evs: readonly PEv[]): TI[] => allT(tl(evs))
const withB = (name: string, args: unknown, out?: unknown, repG = false) =>
  base.map((r) =>
    r.type === 'PLANNER_RESPONSE' && 'tool_calls' in r
      ? { ...r, tool_calls: [{ id: RID, name, args }] }
      : repG && r.type === 'GENERIC'
        ? { ...r, content: out }
        : r,
  )
const rRows = withB('read_file', { Path: '/brain', StartLine: 9 }, BR, true)

async function rp(
  t: TCtx,
  rows: readonly Row[],
  upds: readonly Upd[],
  o: RpO = {},
) {
  const h = await mkH(t, {
    prefix: 'agy-ch-',
    capabilities: ['session.subsession'],
    acp: {
      loadSessionHandler: async (p, rt) => {
        for (const u of upds) await rt.emitUpdate(u, p.sessionId)
        rt.emitCommands(undefined, p.sessionId)
        return { configOptions: structuredClone(rt.configOptions) }
      },
    },
  })
  await wr(h.brainRoot, NATIVE, rows)
  if (o.child) {
    await wr(h.brainRoot, CHILD, o.child)
    await wrSub(h.brainRoot, NATIVE, CHILD, {
      spawnStepIndex: 4,
      skipInit: true,
    })
  }
  for (const [i, e] of (o.meta ?? []).entries()) {
    const tool = { conversationId: NATIVE, ...e, name: 'read_file' }
    await wrIb(h.brainRoot, NATIVE, {
      id: `m-${i}`,
      sender: 'user',
      content: 'x',
      read: true,
      tool,
    })
  }
  const persistence = { version: 1 as const, data: { sessionId: NATIVE } }
  await h.open({ history: o.history ?? 'replay', persistence })
  return h.events
}

async function fb(
  t: TCtx,
  r: readonly Row[],
  u: readonly Upd[],
  txts: string[],
) {
  const it = tl(await rp(t, r, u)).map(({ item }) => item)
  deq([byT(it, 'compaction').length, byT(it, 'notification').length], [0, 1])
  deq(
    it.filter((i) => i.type === 'assistant_message').map((i) => i.text),
    txts,
  )
}

async function unvPos(t: TCtx, r: readonly Row[], meta?: Meta) {
  const it = tl(await rp(t, r, [rd('b', '/acp', 'ACP')], { meta })).map(
    (e) => e.item,
  )
  const tool = it.find((i) => i.type === 'tool_call')!
  assert.ok(tool.type === 'tool_call' && tool.detail.type === 'read')
  deq(
    [
      byT(it, 'compaction').length,
      byT(it, 'notification').length,
      tool.detail.content,
    ],
    [0, 1, 'ACP'],
  )
}

async function chkRd(t: TCtx, u: readonly Upd[], ct?: string, o: RdO = {}) {
  const {
    status,
    detail: d,
    error,
  } = rTools(await rp(t, rRows, wrap(...u))).at(-1)!
  assert.ok(d.type === 'read')
  deq(
    [status, d.content, d.filePath, d.offset, error],
    [o.st ?? 'completed', ct, o.fp ?? '/acp', o.off ?? 7, o.err ?? null],
  )
}

async function chkUnk(
  t: TCtx,
  u: readonly Upd[],
  inp: unknown,
  out: unknown,
  bIn: unknown = { from: 'Brain' },
  st: 'completed' | 'failed' = 'completed',
  err: string | null = null,
) {
  const rows = withB('Vendor.custom', bIn, null, true)
  const {
    detail: d,
    status,
    error,
  } = rTools(await rp(t, rows, wrap(...u))).at(-1)!
  assert.ok(d.type === 'unknown')
  deq([d.input, d.output, status, error], [inp, out, st, err])
}

async function mixed(t: TCtx, bgFirst: boolean, n: number) {
  const fg = { name: 'read_file', args: { Path: EX } }
  const bgs = Array.from({ length: n }, (_, i) => ({
    name: 'run_command',
    args: { CommandLine: `t-${i}`, WaitMsBeforeAsync: 500 },
  }))
  const calls = bgFirst ? [...bgs, fg] : [fg, ...bgs]
  const upds = calls.map((c, i) => {
    const ok = c.name === 'read_file'
    const st = ok ? 'completed' : 'failed'
    return tc(`c-${i}`, c.name, {
      status: st,
      rawInput: c.args,
      rawOutput: ok ? 'ok' : 'Tool failed',
    })
  })
  const steps = calls.flatMap((c, i) => [
    c.name === 'read_file'
      ? gen(4 + i * 2, 'ok')
      : bgRun(4 + i * 2, `t-${i}`, i % 2 ? 'WAITING' : 'RUNNING'),
    cp(5 + i * 2),
  ])
  const rows: Row[] = [
    pln(0, 'BEFORE'),
    cp(1),
    pC(2, calls),
    cp(3),
    ...steps,
    pln(4 + calls.length * 2, 'AFTER'),
  ]
  const evs = await rp(t, rows, wrap(...upds))
  const mid = calls.flatMap(() => ['tool_call', 'compaction'])
  deq(lbls(evs), ['BEFORE', 'compaction', 'compaction', ...mid, 'AFTER'])
  const exp = calls.map((c, i) => [
    `c-${i}`,
    c.name === 'read_file' ? 'completed' : 'failed',
  ])
  deq(
    rTools(evs).map((x) => [x.callId, x.status]),
    exp,
  )
}

function chkProv(
  runVer: boolean,
  id?: string,
  preP?: (p: BrainNode) => void,
  preG?: (p: BrainNode) => void,
) {
  const p = new BrainNode('s')
  preP?.(p)
  const items = p.project(pR(1, id, '/f'))
  preG?.(p)
  items.push(...p.project(gen(2, 'res')))
  const ts = items.filter((i) => i.type === 'tool_call')
  const got = ts.map((i) => [i.status, i.callId, p.isVerifiedItem(i)])
  deq(got, [
    ['running', ts[0].callId, runVer],
    ['completed', 'native', true],
  ])
  items.push(...p.project(cp(3)))
  const bIn = items.map((item) => ({
    item,
    verified: p.isVerifiedItem(item),
    anchor: item.type !== 'tool_call' || item.status !== 'running',
  }))
  const m = merge([{ item: ts[1], resultProvided: true }], bIn).map(
    (e) => e.item,
  )
  deq([byT(m, 'compaction').length, byT(m, 'notification').length], [1, 0])
}

function chkSup(setup?: (p: BrainNode) => void, id?: string) {
  const p = new BrainNode('s')
  setup?.(p)
  const all = [...p.project(pR(1, id, '/f')), ...p.project(pR(3, 'next', '/f'))]
  const can = all.filter(
    (i): i is TI => i.type === 'tool_call' && i.status === 'canceled',
  )
  deq(
    [can.length, can[0].callId, p.isVerifiedItem(can[0])],
    [1, 'native', true],
  )
}

test('exact anchors, history skip, ACP-only blocking, fallback notices, conflicts, unknown tools, and child checkpoints', async (t) => {
  const evs = await rp(t, base, wrap(readCall))
  const c0 = tl(evs).find(({ item }) => item.type === 'compaction')!
  const t0 = rTools(evs)[0]
  eqL(evs, 'BEFORE|compaction|tool_call|AFTER')
  deq(
    [c0.timestamp, c0.item.id, t0.callId],
    [CP_TS, 's:step:2:compaction', RID],
  )
  eq(t0.detail.type, 'read')
  deq(tl(await rp(t, base, wrap(readCall), { history: 'skip' })), [])

  const blk = await rp(t, [...base, cp(6)], wrap(thCh('ACP-only'), readCall))
  const bi = tl(blk).map(({ item }) => item)
  deq(
    bi.filter((i) => i.type === 'assistant_message').map((i) => i.text),
    ['BEFORE', 'AFTER'],
  )
  assert.ok(bi.some((i) => i.type === 'reasoning' && i.text === 'ACP-only'))
  deq(
    byT(bi, 'compaction').map((i) => i.id),
    ['s:step:6:compaction'],
  )
  const n0 = tl(blk).find(({ item }) => item.type === 'notification')!
  assert.ok(n0.item.type === 'notification')
  deq(
    [n0.item.id, n0.item.level, n0.timestamp],
    ['s:step:2:compaction:unlocated', 'info', undefined],
  )
  eq(EvSchema.safeParse(n0).success, true)
  assert.match(n0.item.message, /position is unknown/)

  const f = (u: Upd[], x: string[], r: readonly Row[] = base) => fb(t, r, u, x)
  const dupR = [
    pln(1, 'Same'),
    cp(2),
    pln(3, { content: 'Same', thinking: 'sep' }),
  ]
  await f([txt('Same'), thCh('sep'), txt('Same')], ['Same', 'Same'], dupR)
  await f(
    [txt('BE'), txt('FORE'), readCall, txt('AFTER')],
    ['BE', 'BEFORE', 'AFTER'],
  )
  const diffR = [
    pln(1, 'BEFORE'),
    cp(2),
    pR(3, undefined, '/diff'),
    bRead[1],
    pln(5, 'AFTER'),
  ]
  await f(wrap(readCall), ['BEFORE', 'AFTER'], diffR)
  await f([], [], [cp(1)])

  const shB = bRead.map((r) => ({ ...r, step_index: Number(r.step_index) + 1 }))
  eqL(
    await rp(
      t,
      [pln(1, 'BEFORE'), pln(2, 'AFTER'), cp(3), ...shB],
      wrap(readCall),
    ),
    'BEFORE|tool_call|AFTER|notification',
  )
  const idR = [
    pR(0, 'a', EX),
    gen(1, 'read'),
    pln(2, 'X'),
    cp(3),
    pR(4, 'b', EX),
    gen(5, 'read'),
  ]
  const byId = await rp(t, idR, [
    txt('X'),
    { ...readCall, toolCallId: 'a' },
    { ...readCall, toolCallId: 'b' },
  ])
  eqL(byId, 'X|tool_call|compaction|tool_call')
  deq(
    rTools(byId).map((i) => i.callId),
    ['a', 'b'],
  )

  const fOut = {
    structuredContent: { valid: false },
    content: [{ type: 'text', text: 'fail' }],
  }
  const fCall = tc(RID, 'Vendor.Lookup', {
    status: 'failed',
    rawInput: { d: ['x'] },
    rawOutput: fOut,
  })
  const uEvs = await rp(
    t,
    withB('Vendor.Lookup', { d: ['x'] }, 'diff', true),
    wrap(fCall),
  )
  eqL(uEvs, 'BEFORE|compaction|tool_call|AFTER')
  const uExp = {
    type: 'tool_call',
    id: `s:tool:${RID}`,
    callId: RID,
    name: 'Vendor.Lookup',
    status: 'failed',
    error: JSON.stringify(fOut),
    detail: { type: 'unknown', input: { d: ['x'] }, output: fOut },
  }
  deq(rTools(uEvs), [uExp])
  const dupCp = [cp(1, { content: 'A' }), cp(1, { content: 'B' })]
  eqL(await rp(t, dupCp, [txt('u')]), 'u|notification')

  const chR = [
    pln(1, 'BEFORE'),
    cp(2),
    p1i(3, 'sp', 'invoke_subagent', {}),
    gen(4, JSON.stringify({ conversationId: CHILD })),
    pln(5, 'AFTER'),
  ]
  const spU = tc('sp', 'invoke_subagent', {
    rawOutput: { conversationId: CHILD },
  })
  const chEvs = await rp(t, chR, wrap(spU), { child: [pln(0, 'ans'), cp(1)] })
  const sp = rTools(chEvs)[0]
  assert.ok(sp.detail.type === 'sub_agent')
  eqL(chEvs, 'BEFORE|compaction|tool_call|AFTER')
  assert.ok(
    eventsOf(chEvs, 'timeline.item', `s:child:${CHILD}`).some(
      ({ item }) => item.type === 'compaction',
    ),
  )
  eq(sp.detail.childSessionId, `s:child:${CHILD}`)
})

test('Brain result recovery, positional provenance guards, and result channel precedence', async (t) => {
  const noOut = {
    ...readCall,
    rawInput: { Path: '/acp-path', StartLine: 7 },
    rawOutput: undefined,
  }
  const rec = rTools(await rp(t, base, wrap(noOut)))
  const d1 = rec[1].detail
  assert.ok(d1.type === 'read')
  deq(
    [rec.length, d1.filePath, d1.offset, d1.content],
    [2, '/acp-path', 7, 'read'],
  )

  await unvPos(t, [pR(0), gen(1, 'anon'), cp(2), pR(3, 'b')])
  await unvPos(
    t,
    [pR(0), gen(1, 'anon'), cp(2), pR(3)],
    [{ stepIndex: 4, callId: 'b' }],
  )
  await unvPos(t, [pR(0, 'a'), gen(1, 'a'), cp(2), pR(3, 'b')])
  const tid = 'tool-0-0'
  const tidU = [{ ...readCall, toolCallId: tid }]
  eqL(
    await rp(t, [pR(0, tid), gen(1, 'r'), cp(2)], tidU),
    'tool_call|compaction',
  )
  eqL(
    await rp(t, [pR(0), gen(1, 'r'), cp(2)], tidU, {
      meta: [{ stepIndex: 1, callId: tid }],
    }),
    'tool_call|compaction',
  )

  const baseIn = {
    status: 'in_progress',
    rawInput: { Path: '/acp', StartLine: 7 },
  }
  const st0 = tc(RID, 'read_file', { ...baseIn, content: [] })
  const stN = tc(RID, 'read_file', { ...baseIn, rawOutput: null })
  const tmp = [{ type: 'content', content: { type: 'text', text: 'tmp' } }]
  const nul = { rawInput: null, rawOutput: null }
  const nu = { ...nul, content: [] }
  const u = (ex: Rec) => tcu(RID, ex)
  const s = (ex: Rec = {}) => u({ status: 'completed', ...ex })
  const fl = (rawOutput: string) => u({ status: 'failed', rawOutput })
  const c = u({ content: [] })
  const cR = (us: readonly Upd[], ct?: string, o?: RdO) => chkRd(t, us, ct, o)
  await cR([st0, u({ content: tmp }), c, s()], BR)
  await cR([st0, u({ rawOutput: 'ACP' }), u(nu), s(nul)], 'ACP')
  await cR([st0, s({ content: [] })], undefined)
  await cR([stN, s({ rawOutput: null })], BR)
  await cR([{ ...stN, status: 'failed' }], BR, {
    st: 'failed',
    err: 'Tool failed',
  })
  await cR([st0, fl('ACP error')], 'ACP error', {
    st: 'failed',
    err: 'ACP error',
  })
  await cR([st0, s({ rawOutput: '' })], '')
  await cR([tc(RID, 'read_file', nul)], BR, { fp: '/brain', off: 9 })

  const uk = (ex: Rec) => tc(RID, 'Vendor.custom', ex)
  const bN = { from: 'Brain', nested: null }
  await chkUnk(
    t,
    [uk({ rawInput: { old: true }, rawOutput: 'old' }), uk(nul)],
    bN,
    null,
    bN,
  )
  await chkUnk(t, [uk({ rawInput: false, rawOutput: null })], false, null)
  await chkUnk(t, [uk({ rawInput: null, rawOutput: false })], null, false)
  await chkUnk(
    t,
    [uk({ status: 'failed', rawInput: null, rawOutput: 'ACP fail' })],
    null,
    'ACP fail',
    undefined,
    'failed',
    'ACP fail',
  )
})

test('real AGY transcript shapes, bindAcpTools alignment, mixed batches, checkpoint shifts, and bg/planexecute handoffs', async (t) => {
  const cmdA = { WaitMsBeforeAsync: 500, CommandLine: 'npm test' }
  const realRows: Row[] = [
    uReq(10, 'run suite'),
    cp(11),
    p1(12, 'default_api:run_command', cmdA, { thinking: 'bp' }),
    bgRun(13, 'task-1'),
    cp(14),
    pln(15, { thinking: 'bp', content: 'Wait bg.' }),
    bgFin(16, 'task-1'),
    p1(17, ' edit_file', { Path: '/inv' }),
    gen(18, 'Error invalid tool call', 'INVALID'),
    p1(19, 'default_api:read_file', { Path: EX, StartLine: 1 }),
    gen(20, 'ok'),
    cp(21),
  ]
  const bgCmd = tc('c-bg', 'run_command', { rawInput: cmdA, rawOutput: 'pass' })
  const nxtRd = tc('c-next', 'read_file', {
    rawInput: { StartLine: 1, Path: EX },
    rawOutput: 'ok',
  })
  const realU = [
    rd('p-pre', '/parent', 'p'),
    uCh('run suite'),
    thCh('bp'),
    bgCmd,
    thCh('bp'),
    txt('Wait bg.'),
    nxtRd,
  ]
  const realEvs = await rp(t, realRows, realU, {
    meta: [{ stepIndex: 13, callId: 'c-bg' }],
  })
  const realExp =
    'tool_call|user_message|compaction|reasoning|tool_call|compaction|reasoning|Wait bg.|tool_call|tool_call|compaction'
  eqL(realEvs, realExp)
  eq(
    byT(
      tl(realEvs).map((e) => e.item),
      'notification',
    ).length,
    0,
  )

  const al = (rows: readonly Row[], ids: readonly string[]) =>
    bindAcpTools(new BrainNode('s'), rows, ids, undefined, { replay: true })
  const r2 = [pR(0, undefined, '/a'), pR(2, undefined, '/b')]
  deq(al(r2, ['c1', 'c2']), ['c1', 'c2'])
  deq(
    al([...r2, pR(4, undefined, '/c'), pR(6, undefined, '/d')], ['c1', 'c2']),
    ['c1', 'c2', undefined, undefined],
  )
  deq(al([pR(10, undefined, '/b')], ['p1', 'p2']), ['p2'])
  deq(
    al([pR(0, undefined, '/a'), pR(2, undefined, '/b')], ['c1', 'c2', 'c3']),
    ['c1', 'c2'],
  )
  const bad = (s: number) => gen(s, 'Error invalid tool call', 'INVALID')
  deq(al([pR(0, undefined, '/a'), bad(1), pR(2, undefined, '/b')], ['c1']), [
    undefined,
    'c1',
  ])
  deq(
    al(
      [
        pR(10, undefined, '/a'),
        pR(11, undefined, '/b'),
        bad(12),
        pR(13, undefined, '/c'),
      ],
      ['p1', 'p2', 'p3'],
    ),
    [undefined, 'p2', 'p3'],
  )

  await mixed(t, false, 1)
  await mixed(t, true, 2)
  const noCpR = base.filter((r) => r.type !== 'CHECKPOINT')
  const fU = {
    ...readCall,
    status: 'failed' as const,
    rawOutput: 'ACP failure',
  }
  eq(rTools(await rp(t, noCpR, wrap(fU))).at(-1)?.status, 'failed')

  const shC = [
    { name: 'read_file', args: { Path: '/a' } },
    { name: 'read_file', args: { Path: '/b' } },
  ]
  const shM = [
    { stepIndex: 2, callId: 'a' },
    { stepIndex: 3, callId: 'b' },
  ]
  const shR = [pC(0, shC), cp(1), gen(2, 'A'), gen(3, 'B')]
  const sh = rTools(
    await rp(t, shR, [rd('a', '/a'), rd('b', '/b')], { meta: shM }),
  )
  const lA = sh.findLast((x) => x.callId === 'a')?.detail
  const lB = sh.findLast((x) => x.callId === 'b')?.detail
  assert.ok(
    lA?.type === 'read' &&
      lA.content === 'A' &&
      lB?.type === 'read' &&
      lB.content === 'B',
  )
  const unvR = [
    pR(0, undefined, '/ba'),
    gen(1, 'A content'),
    cp(2),
    pR(3, 'b', '/b'),
  ]
  const unv = rTools(await rp(t, unvR, [rd('b', '/acp')]))
  eq(
    unv.some(
      (x) =>
        x.callId === 'b' &&
        x.detail.type === 'read' &&
        x.detail.content === 'A content',
    ),
    false,
  )

  const bgU = tc('bg', 'run_command', {
    rawInput: { CommandLine: 'npm test --acp' },
    rawOutput: null,
  })
  const chkBg = async (ex: Row[], exp: string) => {
    const rows = [
      p1i(0, 'bg', 'run_command', { CommandLine: 'npm test' }),
      bgRun(1, 'task-bg'),
      ...ex,
      pln(3, 'W'),
      bgFin(4, 'task-bg'),
    ]
    const evs = await rp(t, rows, [bgU, txt('W')])
    const rec = rTools(evs)[1]
    assert.ok(rec.detail.type === 'shell')
    eqL(evs, exp)
    deq([rec.detail.command, rec.detail.output], ['npm test --acp', 'pass'])
  }
  await chkBg([], 'tool_call|tool_call|W')
  await chkBg([cp(2)], 'tool_call|compaction|tool_call|W')

  const planMd = '# Plan\n- Patch\n'
  const plRows: Row[] = [
    p1i(0, 'exit-1', 'contrib:exit_plan_mode', { plan: planMd }, 'Plan'),
    gen(1, 'Off.'),
    sysM(2, 'Plan mode is off: this turn runs on the execution model.'),
    cp(3),
    p1i(4, 'enter-1', 'contrib:enter_plan_mode', { reason: 'Rev' }, 'Exec'),
    gen(5, 'On.'),
    sysM(
      6,
      '[plan review] Plan mode is on: this turn runs on the planning model.',
    ),
    pln(7, 'Done'),
  ]
  const exC = tc('exit-1', 'Run contrib:exit_plan_mode', {
    kind: 'other',
    rawInput: { plan: planMd },
    rawOutput: null,
  })
  const enC = tc('enter-1', 'Run contrib:enter_plan_mode', {
    kind: 'other',
    rawInput: { reason: 'Rev' },
    rawOutput: 'On.',
  })
  const plEvs = await rp(t, plRows, [
    txt('Plan'),
    exC,
    txt('Exec'),
    enC,
    txt('Done'),
  ])
  eqL(plEvs, 'Plan|tool_call|tool_call|compaction|Exec|tool_call|Done')
  const pT = rTools(plEvs)
  const planDet = { type: 'plan', text: planMd }
  deq(
    pT.filter((i) => i.callId === 'exit-1').map((i) => i.detail),
    [planDet, planDet],
  )
  eq(pT.findLast((i) => i.callId === 'enter-1')?.detail.type, 'unknown')
})

test('Brain [image] media dedupe and tool_id, step_metadata, verified ACP, and superseded provenance', () => {
  const pm = new BrainNode('s')
  const imgA = { mime_type: 'image/png', uri: '/a.png' }
  const imgB = { mime_type: 'image/jpeg', uri: '/b.jpg' }
  const imgOnly = pm.project(usr(0, '', { status: 'DONE', media: [imgA] }))
  deq(imgOnly, [{ type: 'user_message', id: 's:step:0', text: '[image]' }])
  const txtImg = pm.project(uReq(1, 'explain', { media: [imgA, imgB] }))
  const acp: PItem[] = [
    { type: 'user_message', id: 'acp:1', text: '[image]' },
    { type: 'user_message', id: 'acp:2', text: 'explain\n[image]\n[image]' },
  ]
  const merged = merge(
    acp.map((item) => ({ item })),
    [{ item: imgOnly[0] }, { item: txtImg[0] }],
  )
  deq(
    merged.map((e) => e.item),
    acp,
  )

  chkProv(true, 'native')
  const metaIb = {
    messages: [],
    readIds: new Set<string>(),
    unconsumedHighPriority: [],
    consumedNonUserCount: 0,
    stepCallIds: new Map([[2, 'native']]),
  }
  chkProv(false, undefined, undefined, (p) => p.syncMetadata(metaIb, []))
  chkProv(true, undefined, (p) =>
    p.bindToolCallIds(['native'], new Set(['native'])),
  )
  chkSup(undefined, 'native')
  chkSup((p) => p.bindToolCallIds(['native'], new Set(['native'])))
})
