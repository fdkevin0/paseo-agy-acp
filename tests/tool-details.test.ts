import assert from 'node:assert/strict'
import { test } from 'node:test'
import type { SessionNotification } from '@agentclientprotocol/sdk'
import { BrainNode } from '../server/brain.ts'
import {
  stripToolSummary as strip,
  Timeline,
  toolDetail as td,
} from '../server/mapping.ts'
import fx from './fixtures/mcp-tool-presentation.json' with { type: 'json' }
import { allEq, deq, eq } from './helpers.ts'

type Upd = SessionNotification['update']
type ToolIn = Parameters<typeof td>[0]
type Content = NonNullable<ToolIn['content']>
type ToolItem = Extract<
  NonNullable<ReturnType<Timeline['update']>>,
  { type: 'tool_call' }
>
type Rec = Record<string, unknown>

const { name: fn, input: fi, output: fo } = fx
const unk = <I, O>(input: I, output: O) => ({
  type: 'unknown' as const,
  input,
  output,
})
const txt = (text: string) => ({
  type: 'content' as const,
  content: { type: 'text' as const, text },
})
const rd = (fp: string, ct?: string, off?: number) => ({
  type: 'read' as const,
  filePath: fp,
  content: ct,
  offset: off,
  limit: undefined,
})
const sh = (cmd: string, out?: string) => ({
  type: 'shell' as const,
  command: cmd,
  cwd: undefined,
  output: out,
})
const asT = (it: ReturnType<Timeline['update']>): ToolItem => (
  assert.ok(it?.type === 'tool_call'),
  it
)
const eqU = (tool: ToolIn, out: unknown = null) =>
  deq(td(tool), unk(tool.rawInput ?? null, out))
const eqT = (tool: ToolIn, exp: string) => eq(td(tool).type, exp)
const mkT = (s = 's') => {
  const t = new Timeline(s)
  const send = (u: string, r: Rec, id = 'c1') =>
    asT(t.update({ sessionUpdate: u, toolCallId: id, ...r } as unknown as Upd))
  const add = (r: Rec, id = 'c1', title = fn) =>
    send('tool_call', { title, ...r }, id)
  const upd = (r: Rec, id = 'c1') => send('tool_call_update', r, id)
  return { t, add, upd }
}

function parity(
  i: unknown,
  o: unknown,
  st: 'completed' | 'failed' | 'cancelled' = 'completed',
  bSt = 'DONE',
) {
  const m = mkT()
  m.add({ status: 'in_progress', rawInput: i })
  const live = m.upd({ status: st, rawOutput: o })
  const p = new BrainNode('s')
  p.bindToolCallIds(['c1'])
  const [start] = p.project({
    step_index: 1,
    type: 'PLANNER_RESPONSE',
    status: 'DONE',
    tool_calls: [{ name: fn, args: i }],
  })
  const [done] = p.project({
    step_index: 2,
    type: 'GENERIC',
    status: bSt,
    content: o,
  })
  return { start: asT(start), live, done: asT(done) }
}

test('unknown tools ignore hints, retain JSON values, and keep ACP content when rawOutput is absent', () => {
  const names = [
    fn,
    'mcp_paseo_get_agent_activity',
    'Vendor.invoke_subagent',
    'Run send_message with extra text',
  ]
  const exp = unk(fi, fo)
  allEq(
    names.map((title) => td({ title, rawInput: fi, rawOutput: fo })),
    exp,
  )
  allEq(
    names.map((name) =>
      td({ name, title: 'File x', kind: 'edit', rawInput: fi, rawOutput: fo }),
    ),
    exp,
  )

  const vals: unknown[] = [
    null,
    '',
    false,
    0,
    [],
    {},
    '{"count":1}',
    { isError: true, content: [{ type: 'text', text: 'fail' }] },
  ]
  deq(
    vals.map((v) => td({ title: fn, rawInput: v, rawOutput: v })),
    vals.map((v) => unk(v, v)),
  )
  eqU({ title: fn })

  const content: Content = [
    txt('one'),
    {
      type: 'content',
      content: { type: 'image', mimeType: 'image/png', data: '' },
    },
  ]
  eqU({ title: fn, rawInput: fi, content }, content)
  const outs: unknown[] = [null, '', false, 0, fo]
  deq(
    outs.map((rawOutput) =>
      td({ title: fn, rawInput: fi, content, rawOutput }),
    ),
    outs.map((o) => unk(fi, o)),
  )
})

test('ACP calls merge start/update/completion, retain null/omitted fields, and match Brain history', () => {
  const m = mkT()
  const s = m.add({
    name: fn,
    title: 'Lookup',
    kind: 'other',
    status: 'in_progress',
    rawInput: fi,
  })
  const u = m.upd({ title: 'Done', name: null, rawOutput: fo })
  const d = m.upd({ status: 'completed' })
  const l = m.upd({ status: 'in_progress' })
  const full = unk(fi, fo)
  deq(s.detail, unk(fi, null))
  deq([u.id, u.name, d.id, d.name], [s.id, fn, s.id, fn])
  deq(
    [d.status, d.error, m.t.isRunning(s.id), l.status],
    ['completed', null, false, 'completed'],
  )
  deq([u.detail, d.detail, l.detail], [full, full, full])

  const m2 = mkT()
  m2.add({ rawInput: fi, rawOutput: fo })
  deq(
    m2.upd({ rawInput: null, rawOutput: null, status: 'completed' }).detail,
    full,
  )

  const checkLive = (i: unknown, o: unknown) => {
    const r = parity(i, o)
    deq(r.start.detail, unk(i, null))
    deq(r.live.detail, unk(i, o))
    deq(r.done, r.live)
    eq(r.done.id, r.start.id)
  }
  checkLive(fi, fo)
  checkLive(['array'], '{"json":"text"}')
  checkLive(null, null)
  checkLive(false, '')

  const fl = parity(fi, 'tool failed', 'failed', 'ERROR')
  const cn = parity(fi, 'tool failed', 'cancelled', 'CANCELED')
  deq([fl.live.status, fl.done.status], ['failed', 'failed'])
  deq(
    [fl.live.error, fl.done.error],
    ['tool failed', { message: 'tool failed' }],
  )
  deq(
    [cn.live.status, cn.done.status, cn.live.error, cn.done.error],
    ['canceled', 'canceled', null, null],
  )
})

test('ACP semantic hints, prototype keys, completion content merge, and ACP v1 channels behave accurately', () => {
  eqT(
    { title: 'default_api:Run_Command', rawInput: { CommandLine: 'echo x' } },
    'shell',
  )
  eqT({ title: 'Run invoke_subagent', rawInput: { Prompt: 'x' } }, 'sub_agent')
  eqT({ title: 'Run send_message', rawInput: { Message: 'x' } }, 'sub_agent')
  eqT(
    {
      title: 'Command example',
      kind: 'execute',
      rawInput: { command: 'echo x' },
    },
    'shell',
  )
  eqT(
    { name: 'read_file', kind: 'other', rawInput: { path: '/native' } },
    'read',
  )

  const rawInput = { path: '/x', offset: 7 }
  const pk = 'constructor __proto__ custom_read'.split(' ')
  allEq(
    pk.map((title) => td({ title, kind: 'read', rawInput, rawOutput: 'ok' })),
    rd('/x', 'ok', 7),
  )
  allEq(
    pk.map((t) =>
      td({ name: t, title: t, kind: 'read', rawInput, rawOutput: 'ok' }),
    ),
    unk(rawInput, 'ok'),
  )
  deq(
    pk.map((t) => {
      const it = mkT('p').add({ name: t, rawInput, rawOutput: 'ok' }, 'c', t)
      return [it.name, it.detail]
    }),
    pk.map((t) => [t, unk(rawInput, 'ok')]),
  )

  const act = [txt('ACTUAL')]
  const merge = (oldOut: unknown, inc: Rec) => {
    const m = mkT()
    m.add({ status: 'in_progress', rawInput: fi, rawOutput: oldOut })
    const d = m.upd({ status: 'completed', content: act, ...inc })
    deq(m.upd({ status: 'completed' }).detail, d.detail)
    return d.detail
  }
  deq(merge(null, {}), unk(fi, act))
  deq(merge(null, { rawOutput: null }), unk(fi, act))
  deq(merge(fo, {}), unk(fi, fo))
  deq(merge(null, { rawOutput: fo }), unk(fi, fo))

  const c = [txt('res')]
  const kept = { path: '/kept', nested: null }
  const nullOmit = (
    title: string,
    inp: unknown,
    st: 'completed' | 'failed',
    exp: unknown,
    init: Rec = {},
  ) => {
    const tl = mkT('v1')
    tl.add({ status: 'in_progress', ...init }, 'st', title)
    tl.upd({ rawInput: inp, content: c }, 'st')
    tl.upd({ rawInput: null, rawOutput: null, status: st }, 'st')
    const r = tl.upd({ rawInput: null }, 'st')
    deq([r.status, r.detail], [st, exp])
  }
  nullOmit(
    'run_command',
    { command: 'echo kept' },
    'completed',
    sh('echo kept', 'res'),
  )
  nullOmit('read_file', kept, 'completed', rd('/kept', 'res'), {
    rawInput: null,
    rawOutput: null,
  })
  nullOmit(fn, kept, 'failed', unk(kept, c))

  const checkCh = (
    k: 'rawInput' | 'rawOutput',
    expOf: (v: unknown) => ReturnType<typeof unk>,
  ) => {
    const vals = [false, 0, '', [], {}, { nested: null }, [null], 'null']
    const tl = mkT(k)
    tl.add({}, 'st')
    deq(
      vals.map((v) => [
        tl.upd({ [k]: v }, 'st').detail,
        tl.upd({}, 'st').detail,
        tl.upd({ [k]: null }, 'st').detail,
      ]),
      vals.map((v) => [expOf(v), expOf(v), expOf(v)]),
    )
  }
  checkCh('rawInput', (v) => unk(v, null))
  checkCh('rawOutput', (v) => unk(null, v))

  const cT = mkT('c1')
  cT.add({ rawInput: fi, rawOutput: null }, 'st')
  const seq: Content[] = [[], [txt('actual')], []]
  const gotC = seq.map(
    (content) =>
      cT.upd({ rawInput: null, rawOutput: null, content }, 'st').detail,
  )
  deq(
    gotC,
    seq.map((content) => unk(fi, content)),
  )
  eqU(
    {
      title: fn,
      rawInput: { nested: null },
      rawOutput: null,
      content: [txt('pres')],
    },
    null,
  )
})

test('unknown tool details sanitize non-JSON and cyclic values without throwing', () => {
  const sObj = { nil: null, flag: false, zero: 0, empty: '' }
  const sArr = [null, false, 0, '']
  const cycObj: Rec = { ok: 'yes', nested: { n: 1 } }
  cycObj.self = cycObj
  ;(cycObj.nested as Rec).root = cycObj
  const cycArr: unknown[] = ['head']
  cycArr.push(cycArr)
  const rawInput = {
    nan: Number.NaN,
    inf: Infinity,
    nInf: -Infinity,
    omitted: undefined,
    big: 42n,
    fn: () => 'x',
    sym: Symbol('x'),
    ...sObj,
    a: sObj,
    b: sObj,
    list: [sArr, sArr],
    arr: [Number.NaN, undefined, 7n, () => {}, Symbol('el'), false, 0, ''],
    cycObj,
    cycArr,
  }
  const rawOutput: Rec = {
    big: 9n,
    nan: Number.NaN,
    omitted: undefined,
    shared: [sObj, sObj],
  }
  rawOutput.self = rawOutput
  const expIn = {
    nan: null,
    inf: null,
    nInf: null,
    big: null,
    fn: null,
    sym: null,
    ...sObj,
    a: sObj,
    b: sObj,
    list: [sArr, sArr],
    arr: [null, null, null, null, null, false, 0, ''],
    cycObj: { ok: 'yes', nested: { n: 1, root: null }, self: null },
    cycArr: ['head', null],
  }

  const detail = td({ title: fn, rawInput, rawOutput })
  deq(
    detail,
    unk(expIn, { big: null, nan: null, shared: [sObj, sObj], self: null }),
  )
  assert.ok(
    detail.type === 'unknown' &&
      detail.input &&
      typeof detail.input === 'object',
  )
  eq(Object.hasOwn(detail.input, 'omitted'), false)
  deq(JSON.parse(JSON.stringify(detail)), detail)
  deq(td({ title: fn, rawInput: Number.NaN, rawOutput: 99n }), unk(null, null))
  deq(
    td({ title: fn, rawInput: () => {}, rawOutput: Symbol('out') }),
    unk(null, null),
  )
})

test('ACP Run titles, stripToolSummary, and update_steps map cards and preserve snapshots', () => {
  const pwd = { CommandLine: 'pwd' }
  const rIn = { Path: '/a.ts' }
  const wIn = { Path: '/a.ts', Content: 'hi' }
  deq(td({ title: 'Run run_command', rawInput: pwd }), sh('pwd'))
  deq(td({ title: 'Run read_file', rawInput: rIn }), rd('/a.ts'))
  const eIn = { Path: '/a.ts', Target: 'o', Replacement: 'n' }
  deq(td({ title: 'run default_api:edit_file', rawInput: eIn }), {
    type: 'edit',
    filePath: '/a.ts',
    oldString: 'o',
    newString: 'n',
  })
  deq(td({ title: 'Run default_api:write_file', rawInput: wIn }), {
    type: 'write',
    filePath: '/a.ts',
    content: 'hi',
  })

  eqU({
    name: 'custom_tool',
    title: 'Run run_command',
    kind: 'execute',
    rawInput: pwd,
  })
  eqU({ name: 'Run run_command', title: 'Run run_command', rawInput: pwd })
  eqU({ title: 'Running run_command', rawInput: pwd })
  eqU({ title: 'Run read_file?', rawInput: rIn })
  eqU({ name: 'fs/write_text_file', rawInput: wIn })
  eqU({ name: 'write_text_file', rawInput: wIn })
  eqU({ title: 'Run mcp_srv_read_file', rawInput: rIn })
  eqU({ title: 'Run read_file with extra', rawInput: rIn })

  const withSum = { toolSummary: 'Inspect', target: 'a.json' }
  deq(
    [strip(withSum), withSum.toolSummary, strip({ toolSummary: '' })],
    [{ target: 'a.json' }, 'Inspect', {}],
  )
  const refs = [
    { toolSummary: 42 },
    { nested: { toolSummary: 'keep' } },
    Object.create({ toolSummary: 'inh' }),
    ['toolSummary'],
    null,
    'toolSummary',
  ]
  allEq(
    refs.map((v) => Object.is(strip(v), v)),
    true,
  )

  const sumIn = { toolSummary: 'Lookup', id: 7 }
  const m = mkT('sum')
  const sIt = m.add({ status: 'in_progress', rawInput: sumIn })
  deq(td({ title: fn, rawInput: sumIn, rawOutput: null }), unk({ id: 7 }, null))
  eq(sumIn.toolSummary, 'Lookup')
  deq(sIt.detail, unk({ id: 7 }, null))
  deq(m.t.toolCallSnapshot('c1')?.rawInput, sumIn)

  const st = (title: string, status: string) => ({ title, status })
  const pt = (text: string) => ({
    type: 'plain_text' as const,
    label: 'Steps',
    text,
  })
  const allSt = {
    steps: [
      st('Inspect', 'done'),
      st('Apply', 'in_progress'),
      st('Check', 'pending'),
      st('Clean', 'skipped'),
      st('Verify', 'failed'),
    ],
  }
  const expSt = pt('[x] Inspect\n[-] Apply\n[ ] Check\n[~] Clean\n[!] Verify')
  allEq(
    ['update_steps', 'Run update_steps', 'default_api:update_steps'].map(
      (title) => td({ title, rawInput: allSt }),
    ),
    expSt,
  )
  deq(
    td({
      name: 'default_api:update_steps',
      title: 'Checklist',
      rawInput: allSt,
    }),
    expSt,
  )
  const badSteps = [
    { steps: [] },
    {},
    { steps: 'bad' },
    { steps: [st('   ', 'done')] },
    { steps: [st('Ok', 'done'), st('Bad', 'bogus')] },
  ]
  deq(
    badSteps.map((rawInput) => td({ title: 'update_steps', rawInput })),
    badSteps.map((rawInput) => unk(rawInput, null)),
  )
  eqU({
    name: 'mcp__srv__update_steps',
    title: 'Run update_steps',
    rawInput: allSt,
  })

  const proj = new BrainNode('steps')
  const pr = (step_index: number, r: Rec) =>
    proj.project({ step_index, status: 'DONE', ...r })
  const calls = [
    {
      id: 's',
      name: 'update_steps',
      args: { steps: [st('One', 'done'), st('Two', 'in_progress')] },
    },
    { id: 'r', name: 'read_file', args: { Path: '/demo.ts' } },
  ]
  pr(1, { type: 'PLANNER_RESPONSE', tool_calls: calls })
  const [sItem] = pr(2, { type: 'GENERIC', content: 'Steps updated' }).map(asT)
  const [rItem] = pr(3, {
    type: 'GENERIC',
    content: 'export const ok = true',
  }).map(asT)
  deq(
    [sItem.callId, sItem.status, sItem.detail],
    ['s', 'completed', pt('[x] One\n[-] Two')],
  )
  deq(
    [rItem.callId, rItem.status, rItem.detail],
    ['r', 'completed', rd('/demo.ts', 'export const ok = true')],
  )
})
