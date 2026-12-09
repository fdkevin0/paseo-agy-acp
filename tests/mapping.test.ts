import assert from 'node:assert/strict'
import { test } from 'node:test'
import {
  configState as cfg,
  contextUsage as cu,
  currentModelId as curMod,
  currentNativeMode as curMode,
  hasPositivePromptUsage as hasU,
  promptContent as pc,
  promptUsage as pu,
  Timeline,
  toolDetail as td,
  type SessionMetadata,
} from '../server/mapping.ts'
import { allEq, deq, eq } from './helpers.ts'

type Upd = Parameters<Timeline['update']>[0]
type ToolIn = Parameters<typeof td>[0]
type ToolItem = Extract<
  NonNullable<ReturnType<Timeline['update']>>,
  { type: 'tool_call' }
>
type Rec = Record<string, unknown>

const blk = (text: string) => ({
  type: 'content' as const,
  content: { type: 'text' as const, text },
})
const diff = (path: string, oldText: string | null, newText: string) => ({
  type: 'diff' as const,
  path,
  oldText,
  newText,
})
const opt = (v: string, name = v, description?: string) => ({
  value: v,
  name,
  description,
})
const sel = (
  id: string,
  cur: string,
  o: ReturnType<typeof opt>[],
  c?: string,
) => ({
  type: 'select' as const,
  id,
  name: id,
  currentValue: cur,
  options: o,
  category: c,
})
const rd = (fp: string, ct?: string, off?: number, lim?: number) => ({
  type: 'read' as const,
  filePath: fp,
  content: ct,
  offset: off,
  limit: lim,
})
const ed = (fp: string, o: string, n: string) => ({
  type: 'edit' as const,
  filePath: fp,
  oldString: o,
  newString: n,
})
const sh = (cmd: string, out?: string) => ({
  type: 'shell' as const,
  command: cmd,
  cwd: undefined,
  output: out,
})
const sub = (t: string, d?: string, id?: string, log = '') => ({
  type: 'sub_agent' as const,
  subAgentType: t,
  description: d,
  childSessionId: id,
  log,
})
const ids = (xs?: readonly { id: string }[]) => xs?.map((x) => x.id)
const asT = (it: ReturnType<Timeline['update']>): ToolItem => (
  assert.ok(it?.type === 'tool_call'),
  it
)
const mkT = (s = 's') => {
  const t = new Timeline(s)
  const send = (u: string, id: string, r: Rec, d?: Set<string>, cf?: boolean) =>
    asT(
      t.update(
        { sessionUpdate: u, toolCallId: id, ...r } as unknown as Upd,
        d,
        cf,
      ),
    )
  const add = (id: string, r: Rec, d?: Set<string>) =>
    send('tool_call', id, r, d)
  const upd = (id: string, r: Rec, d?: Set<string>, cf?: boolean) =>
    send('tool_call_update', id, r, d, cf)
  const cmd = (id: string, CommandLine: string, r?: Rec, d?: Set<string>) =>
    add(
      id,
      {
        title: 'run_command',
        status: 'in_progress',
        rawInput: { CommandLine },
        ...r,
      },
      d,
    )
  return { t, add, upd, cmd }
}

test('Timeline chunks retain identity, split across boundaries, project [image], and terminalize/cancelFailed', () => {
  const txt = (
    u: 'user_message_chunk' | 'agent_message_chunk',
    text: string,
  ): Upd => ({
    sessionUpdate: u,
    content: { type: 'text', text },
  })
  const img = { type: 'image' as const, data: 'AQID', mimeType: 'image/png' }
  const uImg: Upd = { sessionUpdate: 'user_message_chunk', content: img }
  const t = new Timeline('s')
  const a = t.update(txt('agent_message_chunk', 'a'))
  const b = t.update(txt('agent_message_chunk', 'b'))
  assert.ok(
    a && b?.type === 'assistant_message' && a.id === b.id && b.text === 'ab',
  )
  t.boundary()
  assert.notEqual(t.update(txt('agent_message_chunk', 'c'))?.id, a.id)

  deq(new Timeline('s1').update(uImg), {
    id: 's1:message:1',
    type: 'user_message',
    text: '[image]',
  })
  const t2 = new Timeline('s2')
  t2.update(txt('user_message_chunk', 'check'))
  eq((t2.update(uImg) as { text: string }).text, 'check\n[image]')
  const t3 = new Timeline('s3')
  t3.update(uImg)
  eq(
    (t3.update(txt('user_message_chunk', 'desc')) as { text: string }).text,
    '[image]\ndesc',
  )
  eq(
    t3.update({ sessionUpdate: 'agent_message_chunk', content: img }),
    undefined,
  )

  const checkTerm = (
    st: 'completed' | 'canceled' | 'failed',
    err: string | null,
  ) => {
    const m = mkT()
    m.cmd('p', 'echo x')
    const it = asT(m.t.terminalize(st, 'crashed')[0])
    deq([it.status, it.error, m.t.terminalize(st)], [st, err, []])
  }
  checkTerm('completed', null)
  checkTerm('canceled', null)
  checkTerm('failed', 'crashed')

  const c = mkT('sc')
  c.cmd('sw', 'sleep 30', { kind: 'execute' })
  const sw = c.upd('sw', { status: 'failed' }, undefined, true)
  c.cmd('fl', 'false', { kind: 'execute' })
  const fl = c.upd('fl', { status: 'failed', rawOutput: 'exit 1' })
  deq([sw.status, sw.error, c.t.isRunning(sw.id)], ['canceled', null, false])
  deq([fl.status, fl.error, c.t.isRunning(fl.id)], ['failed', 'exit 1', false])
})

test('usage rejects invalid context, ignores foreign currency, filters zero placeholders, and computes lastStep occupancy', () => {
  const st = (i: number, o: number, r: number, w?: number) => ({
    inputTokens: i,
    outputTokens: o,
    cachedReadTokens: r,
    cachedWriteTokens: w,
  })
  const uo = (i: number, o: number, c: number) => ({
    inputTokens: i,
    outputTokens: o,
    cachedInputTokens: c,
  })
  const ux = (i: number, o: number, c: number, w: number) => ({
    ...uo(i, o, c),
    contextWindowUsedTokens: w,
  })
  const cw = (u: number, m = 100) => ({
    contextWindowUsedTokens: u,
    contextWindowMaxTokens: m,
  })

  eq(cu({ size: 0, used: 10 }), undefined)
  eq(cu({ size: 100, used: -1 }), undefined)
  eq(cu({ size: Infinity, used: 1 }), undefined)
  deq(cu({ size: 100, used: 0 }), cw(0))
  deq(cu({ size: 100, used: 10, cost: { amount: 3, currency: 'EUR' } }), cw(10))

  const u = { ...st(120, 9, 40, 20), totalTokens: 189 }
  const z = { ...st(0, 0, 0), thoughtTokens: 0, totalTokens: 0 }
  const u1 = {
    totalTokens: 6,
    inputTokens: 4,
    outputTokens: 2,
    cachedReadTokens: 3,
  }
  const u2 = { totalTokens: 60, inputTokens: 50, outputTokens: 10 }
  deq([pu(null), pu(z)], [{}, {}])
  deq(pu(u1), uo(4, 2, 3))
  deq(pu(u, { lastStep: st(40, 9, 20) }), ux(120, 9, 40, 69))
  deq(pu(u, { preserveContext: true }), uo(120, 9, 40))
  deq(pu(null, { lastStep: st(7, 1, 3, 2) }), ux(7, 1, 3, 13))
  deq(
    pu(u2, { wakeup: st(10, 2, 0), lastStep: st(60, 12, 15) }),
    ux(60, 12, 15, 87),
  )
  deq(pu(z, { lastStep: st(20, 3, 40) }), ux(20, 3, 40, 63))
  eq(pu(null, { lastStep: st(0, 0, 0) }).contextWindowUsedTokens, undefined)
  eq(
    pu({ inputTokens: -1, outputTokens: NaN, totalTokens: 30 })
      .contextWindowUsedTokens,
    undefined,
  )
  eq(pu(u).contextWindowUsedTokens, undefined)
  eq(pu(u, { lastStep: st(40, 9, 20, 5) }).contextWindowUsedTokens, 74)
  allEq([hasU(undefined), hasU(null), hasU(z)], false)
  eq(hasU({ ...z, cachedReadTokens: 12 }), true)
  eq(hasU({ ...z, cachedWriteTokens: 7 }), true)
  eq(hasU({ ...z, thoughtTokens: 5 }), true)
})

test('attachments preserve file paths, issue context, review comments, and external resources', () => {
  const f = pc({
    type: 'uploaded_file',
    id: 'f',
    fileName: 'f.txt',
    mimeType: 'text/plain',
    size: 3,
    path: '/tmp/f.txt',
  })
  const i = pc({
    type: 'github_issue',
    mimeType: 'application/github-issue',
    number: 12,
    title: 'Bug',
    body: 'Details',
    url: 'https://x.com/12',
  })
  const tl = {
    oldLineNumber: null,
    newLineNumber: 3,
    type: 'add' as const,
    content: 'x',
  }
  const cm = {
    filePath: 'a.ts',
    side: 'new' as const,
    lineNumber: 3,
    body: 'Fix',
    context: { hunkHeader: '@@ -1 +1 @@', targetLine: tl, lines: [] },
  }
  const r = pc({
    type: 'review',
    mimeType: 'application/paseo-review',
    cwd: '/r',
    mode: 'uncommitted',
    comments: [cm],
  })
  assert.ok(f.type === 'text' && f.text.includes('/tmp/f.txt'))
  assert.ok(
    i.type === 'text' && i.text.includes('Details') && i.text.includes('#12'),
  )
  assert.ok(
    r.type === 'text' && r.text.includes('a.ts:3') && r.text.includes('Fix'),
  )
  const ext = {
    provider: 'linear',
    providerLabel: 'Linear',
    resourceType: 'issue',
    id: '1',
    identifier: 'ENG-42',
    title: 'Auth',
    url: 'https://linear.app/42',
  }
  deq(
    pc({
      type: 'text',
      mimeType: 'text/plain',
      title: 'Notes',
      text: 'Timeout',
      externalResource: ext,
    }),
    {
      type: 'text',
      text: 'Linear ENG-42: Auth\nNotes\nhttps://linear.app/42\nTimeout',
    },
  )
  deq(pc({ type: 'text', text: 'plain' }), { type: 'text', text: 'plain' })
})

test('toolDetail maps native tools, subagents, multi-hunk edits, gutters, plans, search, and non-write guards', () => {
  const id = 'b3bbd901-0d20-4a21-aa53-99f4072fb378'
  const rec = '22222222-2222-4222-8222-222222222222'
  const subOut = `Created: {"conversationId": "${id}"}`
  const shOut = 'Command exited with code 2.\n\nCommand output:\nfail'
  const rOut =
    'Created At: 2026-11-09T10:00:00Z\nCompleted At: 2026-11-09T10:00:01Z\nShowing lines 10-12 of 50\n10: const a = 1\n11: const b = 2\n12: export { a, b }'
  const eIn = {
    Path: '/r/a.ts',
    Edits: [
      { Target: 'oldA', Replacement: 'newA' },
      { Target: 'oldB', Replacement: 'newB' },
    ],
  }
  const mEd = ed('/r/a.ts', 'oldA\n...\noldB', 'newA\n...\nnewB')
  const d = (
    title: string,
    rawInput: unknown,
    exp: unknown,
    rawOutput?: unknown,
    extra: ToolIn = {},
  ) => deq(td({ ...extra, title, rawInput, rawOutput }), exp)
  const eqT = (t: ToolIn, exp: string) => eq(td(t).type, exp)

  d(
    'invoke_subagent',
    { Role: 'rev' },
    sub('rev', undefined, id, subOut),
    subOut,
  )
  d(
    'read_file',
    { Path: '/a', StartLine: 3, EndLine: 7 },
    rd('/a', undefined, 3, 5),
  )
  d(
    'view_file',
    { AbsolutePath: '/a', ContentOffset: 8 },
    rd('/a', undefined, 8),
  )
  d(
    'write_file',
    { Path: '/a', Content: 'new' },
    { type: 'write', filePath: '/a', content: 'new' },
  )
  d(
    'read_url_content',
    { Url: 'https://x.com' },
    { type: 'fetch', url: 'https://x.com', result: 'p' },
    'p',
  )
  d('send_message', { Recipient: rec, Message: 'Go' }, sub(rec, 'Go', rec))
  d('send_message', { Recipient: '../out' }, sub('../out'))
  d(
    'run_command',
    { CommandLine: 'false' },
    { ...sh('false', shOut), exitCode: 2 },
    shOut,
  )
  d(
    'read_file',
    { Path: '/i.ts' },
    rd('/i.ts', 'const a = 1\nconst b = 2\nexport { a, b }', 10, 3),
    rOut,
  )
  const art = { Summary: 'P', UserFacing: true, RequestFeedback: true }
  d(
    'write_file',
    { Path: '/p.md', Content: '# Plan', ArtifactMetadata: art },
    { type: 'plan', text: '# Plan' },
  )
  const chunks = [
    { TargetContent: 'o1', ReplacementContent: 'n1' },
    { TargetContent: 'o2', ReplacementContent: 'n2' },
  ]
  d(
    'multi_replace_file_content',
    { TargetFile: '/app.ts', ReplacementChunks: chunks },
    ed('/app.ts', 'o1\n...\no2', 'n1\n...\nn2'),
  )
  const diffs = [
    diff('/r/a.ts', 'oldA', 'newA'),
    diff('/r/a.ts', 'oldB', 'newB'),
  ]
  d('edit_file', eIn, mEd, undefined, { kind: 'edit', content: diffs })
  d('edit_file', eIn, mEd, undefined, { kind: 'edit' })
  const nulDiffs = [
    diff('/r/a.ts', null, 'top'),
    diff('/r/a.ts', 'oldB', 'newB'),
  ]
  d(
    'File edit',
    undefined,
    ed('/r/a.ts', '\n...\noldB', 'top\n...\nnewB'),
    undefined,
    { kind: 'edit', content: nulDiffs },
  )
  d(
    'Edit src/write_buffer.ts',
    { Path: '/wb.ts', Target: 'o', Replacement: 'n' },
    ed('/wb.ts', 'o', 'n'),
    undefined,
    { kind: 'edit' },
  )
  const gExp = {
    type: 'search',
    query: 'Timeline',
    toolName: 'grep',
    filePaths: ['/r/m.ts'],
    content: 'm.ts:25',
  }
  d('grep_search', { Query: 'Timeline' }, gExp, 'm.ts:25', {
    locations: [{ path: '/r/m.ts' }],
  })
  d(
    'find_by_name',
    { SearchDirectory: '/r', Pattern: '*.ts' },
    { type: 'search', query: '*.ts', toolName: 'glob', content: 'm.ts' },
    'm.ts',
  )
  eqT({ content: [diff('/t', 'a', 'b')] }, 'edit')
  eqT(
    {
      title: 'Read src/write_buffer.ts',
      kind: 'read',
      locations: [{ path: '/wb.ts' }],
    },
    'read',
  )
  eqT(
    {
      title: 'mcp__git__rewrite_history',
      rawInput: { path: '/f.ts', content: 'n' },
    },
    'unknown',
  )
  eqT({ title: 'save_memory', rawInput: { content: 'x' } }, 'unknown')
  eqT(
    {
      title: 'custom_replace',
      kind: 'edit',
      rawInput: {
        file_path: '/a.ts',
        oldString: 'a',
        newString: 'b',
        content: 'x',
      },
    },
    'edit',
  )
})

test('Timeline maps plans, errors, cancellations, ask_question, write_file diffs, orphan/late updates, and native-over-Brain', () => {
  const pe = (
    content: string,
    status: 'completed' | 'in_progress' | 'pending',
  ) => ({ content, status, priority: 'medium' as const })
  const ti = (text: string, completed: boolean, status: string) => ({
    text,
    completed,
    status,
  })
  const plan = new Timeline('s1').update({
    sessionUpdate: 'plan',
    entries: [
      pe('Explore', 'completed'),
      pe('Implement', 'in_progress'),
      pe('Verify', 'pending'),
    ],
  })
  deq(plan, {
    type: 'todo',
    id: 's1:plan',
    items: [
      ti('Explore', true, 'completed'),
      ti('Implement', false, 'in_progress'),
      ti('Verify', false, 'pending'),
    ],
  })

  const { t, add, upd, cmd } = mkT()
  eq(
    cmd('e1', 'bad', { status: 'failed', content: [blk('stderr')] }).error,
    'stderr',
  )
  const can = upd('c1', { title: 'run_command', status: 'cancelled' })
  deq([can.status, can.error], ['canceled', null])
  cmd('d1', 'rm')
  eq(
    asT(t.terminalize('completed', undefined, new Set(['d1']))[0]).status,
    'canceled',
  )

  const qIn = {
    questions: [
      { question: 'Pick?', options: ['A', 'B'], is_multi_select: false },
    ],
  }
  const ask = add('a1', {
    title: 'default_api:ask_question',
    status: 'in_progress',
    rawInput: qIn,
  })
  eq(ask.name, 'ask_question')
  deq(ask.detail, {
    type: 'plain_text',
    label: 'ask_question',
    text: 'Pick?\n  1. A\n  2. B',
  })
  deq(upd('a1', { status: 'completed', rawOutput: 'A' }).detail, {
    type: 'plain_text',
    label: 'ask_question',
    text: 'Pick?\n  1. A\n  2. B\n\nAnswer:\nA',
  })

  const wr = add('w', {
    name: 'write_file',
    title: 'File ../h.txt',
    kind: 'edit',
    status: 'completed',
    content: [diff('/h.txt', null, 'HI\n')],
    locations: [{ path: '/h.txt' }],
    rawInput: { Path: '/h.txt', Content: 'HI' },
    rawOutput: {},
  })
  eq(wr.name, 'write_file')
  deq(wr.detail, { type: 'write', filePath: '/h.txt', content: 'HI' })

  const denied = new Set(['d'])
  cmd('d', 'echo x', { kind: 'execute' }, denied)
  const dDone = upd(
    'd',
    { status: 'failed', rawOutput: { output: '' } },
    denied,
  )
  const dLate = upd('d', { content: [blk('denied')] }, denied)
  deq([dDone.status, dDone.error], ['canceled', null])
  deq(
    [dLate.status, dLate.detail.type, t.isRunning(dLate.id)],
    ['canceled', 'shell', false],
  )

  const rec = mkT()
  const run = rec.add('r', {
    title: 'read_file',
    status: 'in_progress',
    rawInput: { Path: '/f' },
    content: [],
  })
  const brain = { ...run, status: 'completed' as const, error: null }
  const j = (x: unknown) => JSON.stringify(x)
  rec.t.recoverToolResult(brain, 'Brain result')
  assert.match(j(rec.upd('r', { status: 'completed' })), /Brain result/)
  const cOnly = j(rec.upd('r', { content: [blk('Native content')] }))
  assert.match(cOnly, /Native content/)
  assert.doesNotMatch(cOnly, /Brain result/)
  assert.match(j(rec.upd('r', { rawOutput: 'Native raw' })), /Native raw/)
  assert.match(j(rec.t.recoverToolResult(brain, 'other').detail), /Native raw/)

  const tl = mkT()
  eq(
    tl.t.update({
      sessionUpdate: 'tool_call_update',
      toolCallId: 'orphan',
      content: [blk('stray')],
    } as unknown as Upd),
    undefined,
  )
  tl.cmd('a', 'ls')
  tl.upd('a', { status: 'completed' })
  const late = tl.upd('a', { content: [blk('out')] })
  deq(
    [late.name, late.status, tl.t.isRunning(late.id)],
    ['run_command', 'completed', false],
  )
  deq(late.detail, sh('ls', 'out'))
  deq(tl.t.terminalize('failed', 'boom'), [])
})

test('exit_plan_mode renders as a Markdown plan card across ACP variants and partial updates', () => {
  const md = '# Plan\n\n- Step 1\n'
  const pIn = { plan: md }
  const plan = { type: 'plan' as const, text: md }
  const sw = (title: string): ToolIn => ({
    title,
    kind: 'switch_mode',
    rawInput: pIn,
  })
  const ok: ToolIn[] = [
    { name: 'exit_plan_mode', rawInput: pIn },
    { name: 'contrib:exit_plan_mode', rawInput: pIn },
    { title: 'Run contrib:exit_plan_mode', kind: 'other', rawInput: pIn },
    { title: 'Run default_api:exit_plan_mode', kind: 'other', rawInput: pIn },
  ]
  allEq(ok.map(td), plan)
  const badSw = [
    'Run mcp__srv__switch_mode',
    'Run default_api:mcp_srv_switch_mode',
    'srv:switch_mode',
    'Run default_api:call_mcp_tool',
  ]
  const bad: ToolIn[] = [
    { title: 'Run contrib:exit_plan_mode', rawInput: { plan: '   ' } },
    { title: 'Run contrib:enter_plan_mode', rawInput: { reason: 'Replan' } },
    { name: 'mcp__srv__other', title: 'exit_plan_mode', rawInput: pIn },
    ...badSw.map(sw),
  ]
  allEq(
    bad.map((i) => td(i).type),
    'unknown',
  )

  const m = mkT()
  deq(
    m.add('ex', {
      title: 'Run contrib:exit_plan_mode',
      kind: 'other',
      status: 'in_progress',
      rawInput: pIn,
    }).detail,
    plan,
  )
  deq(m.upd('ex', { title: 'Exiting...' }).detail, plan)
  const f = m.upd('ex', {
    kind: 'other',
    status: 'completed',
    rawOutput: 'Off.',
  })
  deq([f.status, f.detail], ['completed', plan])
  m.add('en', {
    title: 'Run contrib:enter_plan_mode',
    kind: 'other',
    status: 'in_progress',
    rawInput: { plan: md, reason: 'Review' },
  })
  eq(
    m.upd('en', { title: 'Entered', status: 'completed' }).detail.type,
    'unknown',
  )
})

test('configState resolves grouped choices, per-model efforts, Orchestrator/auto mode, and fast selectors', () => {
  const grp = [{ group: 'g', name: 'G', options: [{ name: 'M', value: 'm' }] }]
  const gSel = {
    id: 'model',
    name: 'M',
    type: 'select' as const,
    currentValue: 'm',
    options: grp,
  }
  eq(cfg({ configOptions: [gSel] }).models[0]?.id, 'm')

  const avail =
    'orch hyd-low hyd-medium hyd-high hyd-xhigh pro-high pro-max lite-low-effort gpt-medium'
      .split(' ')
      .map((modelId) => ({ modelId }))
  const mSel = sel('model', 'orch', [
    opt('orch', 'Orch', 'Desc'),
    ...'hyd pro lite gpt-medium'.split(' ').map((v) => opt(v)),
  ])
  const orch = cfg({
    configOptions: [mSel],
    models: { availableModels: avail },
  })
  const byId = new Map(orch.models.map((m) => [m.id, m]))
  const g = (k: string) => byId.get(k)
  const thOpts = [
    opt('low', 'Low'),
    opt('medium', 'Medium'),
    opt('high', 'High'),
    opt('xhigh', 'Extra'),
    opt('extra-high', 'Ultra'),
  ]
  deq(
    [orch.model, orch.thinkingOptions, orch.thinkingOption],
    ['orch', [], undefined],
  )
  deq(
    orch.modes.map((m) => [m.id, m.colorTier, m.isUnattended]),
    [['full-access', 'dangerous', true]],
  )
  const mo = g('orch')
  const mg = g('gpt-medium')
  deq(
    [mo?.description, mo?.contextWindowMaxTokens, mo?.thinkingOptions],
    ['Desc', undefined, []],
  )
  deq([mg?.thinkingOptions, mg?.defaultThinkingOptionId], [[], undefined])
  deq(
    g('hyd')?.thinkingOptions,
    thOpts.slice(0, 4).map(({ value: id, name: label }) => ({ id, label })),
  )
  eq(g('hyd')?.defaultThinkingOptionId, 'medium')
  deq(
    [ids(g('pro')?.thinkingOptions), g('pro')?.defaultThinkingOptionId],
    [['high', 'max'], 'high'],
  )
  deq(
    [ids(g('lite')?.thinkingOptions), g('lite')?.defaultThinkingOptionId],
    [['low'], 'low'],
  )

  const onHyd = cfg({
    configOptions: [
      { ...mSel, currentValue: 'hyd' },
      sel('thought_level', 'xhigh', thOpts),
    ],
    models: { availableModels: [...avail, { modelId: 'hyd-extra-high' }] },
  })
  const hyd = onHyd.models.find((m) => m.id === 'hyd')
  eq(hyd?.defaultThinkingOptionId, 'xhigh')
  deq(ids(hyd?.thinkingOptions), 'low medium high xhigh extra-high'.split(' '))
  const sup = cfg({
    configOptions: [{ ...mSel, currentValue: 'hyd' }],
    models: { availableModels: avail },
  })
  deq([sup.thinkingOptions, sup.thinkingOption], [[], undefined])

  const baseModes = [
    opt('default', 'Default', 'Ask'),
    opt('accept-edits', 'Accept Edits'),
    opt('plan', 'Plan'),
  ]
  const autoOpts = [
    baseModes[0],
    opt('auto', 'Auto', 'Safe'),
    baseModes[1],
    baseModes[2],
  ]
  const withAuto = cfg({
    configOptions: [sel('mode', 'auto', autoOpts, 'mode')],
  })
  eq(withAuto.mode, 'auto')
  deq(
    withAuto.modes.map((m) => [m.id, m.icon, m.colorTier, m.isUnattended]),
    [
      ['default', 'Shield', 'safe', undefined],
      ['auto', 'ShieldCheck', 'moderate', undefined],
      ['accept-edits', 'ShieldPlus', 'moderate', undefined],
      ['plan', 'ShieldEllipsis', 'planning', undefined],
      ['full-access', 'ShieldOff', 'dangerous', true],
    ],
  )
  const bModeCfg = cfg({
    configOptions: [sel('mode', 'default', baseModes, 'mode')],
  })
  deq(ids(bModeCfg.modes), ['default', 'accept-edits', 'plan', 'full-access'])

  const chk = (meta: SessionMetadata, model?: string, m?: string) => {
    const s = cfg(meta)
    deq([curMod(meta), curMode(meta), s.model, s.mode], [model, m, model, m])
  }
  const byIdM = {
    configOptions: [
      sel('model', 'c', [opt('c')]),
      sel('mode', 'plan', [opt('plan')]),
    ],
  }
  const byCatM = [
    sel('m1', 'h', [opt('h')], 'model'),
    sel('m2', 'accept-edits', [opt('accept-edits')], 'mode'),
  ]
  const models = {
    currentModelId: 'legacy',
    availableModels: [{ modelId: 'legacy' }],
  }
  const bool = (id: string, currentValue: boolean) => ({
    type: 'boolean' as const,
    id,
    category: id,
    name: id,
    currentValue,
  })
  const bools = [bool('model', true), bool('mode', false)]
  chk({}, undefined, undefined)
  chk({ ...byIdM, models }, 'c', 'plan')
  chk({ configOptions: [...bools, ...byCatM], models }, 'h', 'accept-edits')
  chk({ configOptions: bools, models }, 'legacy', undefined)
  eq(curMode({ ...byIdM, fullAccess: true }), 'plan')
  eq(cfg({ ...byIdM, fullAccess: true }).mode, 'full-access')
})
