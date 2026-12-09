import assert from 'node:assert/strict'
import { test } from 'node:test'
import { BrainNode } from '../server/brain.ts'
import { Timeline, toolDetail as td } from '../server/mapping.ts'
import {
  extractSecurityWarning as warn,
  isPreapprovedMcpTool as mcpOk,
  permissionKind,
  pickPermissionOption as pick,
  RequestPermissionRequestSchema as PermSchema,
  resolveMcpToolIdentity as mcpId,
  toolDisplayName as disp,
} from '../server/permissions.ts'
import {
  buildElicitationResponse as resp,
  formatQuestionAnswersText as fmtA,
  normalizeAskQuestionInput as normQ,
  normalizeElicitationQuestions as normE,
  sameNormalizedQuestions as sameQ,
  toQuestionPermissionInput as toQIn,
} from '../server/questions.ts'
import fx from './fixtures/elicitation-form.json' with { type: 'json' }
import { allEq, deq, eq } from './helpers.ts'

type PermTC = Parameters<typeof permissionKind>[0]['toolCall'] & {
  name?: string
}
type PermD = Parameters<typeof permissionKind>[1]

const bin = [{ kind: 'allow_once' }, { kind: 'reject_once' }]
const chs = [{ kind: 'allow_once' }, { kind: 'allow_once' }]
const planD = { type: 'plan' as const, text: 'p' }
const txtD = (label: string) => ({ type: 'plain_text' as const, label })
const pol = (server: string, tool: string) => ({
  preapproved: [{ kind: 'mcp' as const, server, tool }],
})
const mid = (server: string, tool: string) => ({ server, tool })
const srvPol = pol('srv', 'lookup')
const srvIn = { ServerName: 'srv', ToolName: 'lookup', Arguments: { q: 'x' } }
const allow = (answers: Record<string, string>) => ({
  behavior: 'allow' as const,
  updatedInput: { answers },
})
const acc = (content: Record<string, unknown>) => ({
  action: 'accept',
  content,
})
const wm = (w: unknown) => ({ _meta: { 'agy.security.warning': w } })
const ow = (optionId: string, w: unknown) => ({ optionId, ...wm(w) })
const pKind = (tc: PermTC, d: PermD = txtD(tc.title ?? ''), o = bin) =>
  permissionKind({ options: o, toolCall: tc }, d)
const eqK = (tc: PermTC, exp: string, d?: PermD, o?: typeof bin) =>
  eq(pKind(tc, d, o), exp)
const reqSchema = (properties: Record<string, unknown>) => ({
  requestedSchema: { type: 'object', properties },
})
const qItem = (
  q: string,
  o: unknown[],
  m = false,
  ao = true,
  h = 'Question 1',
) => ({
  header: h,
  question: q,
  options: o,
  multiSelect: m,
  allowOther: ao,
})
const qOpt = (id: string, label = id) => ({ id, label })
const lbl = (label: string) => ({ label })

function checkMcpParity(name: string) {
  const out = { isError: true, content: [{ type: 'text', text: 'err' }] }
  const t = new Timeline('s', ['srv'])
  const s = t.update({
    sessionUpdate: 'tool_call',
    toolCallId: 'c',
    name,
    title: 'L',
    rawInput: srvIn,
    status: 'in_progress',
  })
  const live = t.update({
    sessionUpdate: 'tool_call_update',
    toolCallId: 'c',
    title: 'Done',
    rawOutput: out,
    status: 'completed',
  })
  const p = new BrainNode('s', 's', { mcpServerNames: ['srv'] })
  p.bindToolCallIds(['c'])
  p.project({
    step_index: 1,
    type: 'PLANNER_RESPONSE',
    tool_calls: [{ name, args: srvIn }],
  })
  const [rep] = p.project({
    step_index: 2,
    type: 'GENERIC',
    status: 'DONE',
    content: out,
  })
  assert.ok(s?.type === 'tool_call' && live?.type === 'tool_call')
  deq([s.name, live.status, rep], ['srv.lookup', 'completed', live])
  deq(live.detail, { type: 'unknown', input: srvIn, output: out })
}

test('pickPermissionOption prefers one-shot options and honors selected actions', () => {
  const opts = [
    { optionId: 'always', kind: 'allow_always' },
    { optionId: 'yes', kind: 'allow_once' },
    { optionId: 'never', kind: 'reject_always' },
    { optionId: 'no', kind: 'reject_once' },
  ]
  eq(pick(opts, 'allow')?.optionId, 'yes')
  eq(pick(opts, 'deny')?.optionId, 'no')
  eq(pick(opts, 'allow', 'always')?.optionId, 'always')
  eq(pick(opts, 'deny', 'yes'), undefined)
  eq(pick([{ optionId: 'a', kind: 'allow_always' }], 'allow')?.optionId, 'a')
})

test('permissionKind classifies questions, interaction_* IDs, mode switches, plans and tools', () => {
  eqK({ title: 'run_command', kind: 'execute' }, 'question', undefined, chs)
  eqK({ title: 'default_api:ask_question' }, 'question')
  eqK({ title: 'Run default_api:ask_question' }, 'question')
  eqK(
    { toolCallId: 'interaction_42', title: 'run_command', kind: 'execute' },
    'question',
  )
  eqK(
    {
      toolCallId: 'interaction_plan_confirm',
      title: 'exit_plan_mode',
      kind: 'switch_mode',
    },
    'question',
    planD,
  )

  const modeT = [
    'exit_plan_mode',
    'enter_plan_mode',
    'contrib:enter_plan_mode',
    'Run enter_plan_mode',
  ]
  allEq(
    modeT.map((title) => pKind({ title })),
    'mode',
  )
  eqK({ title: 'contrib:exit_plan_mode' }, 'mode', planD)
  eqK({ title: 'Run default_api:exit_plan_mode' }, 'mode', planD)
  eqK(
    { name: 'contrib:exit_plan_mode', title: 'Exit', kind: 'other' },
    'mode',
    { type: 'plan', text: '# P' },
  )
  eqK({ title: 'x', kind: 'switch_mode' }, 'mode')

  const swBad = [
    'Run mcp__srv__switch_mode',
    'Run default_api:mcp_srv_switch_mode',
    'srv:switch_mode',
    'call_mcp_tool',
    'Run default_api:call_mcp_tool',
  ]
  allEq(
    swBad.map((title) => pKind({ title, kind: 'switch_mode' })),
    'tool',
  )
  eqK({ title: 'ask_user' }, 'tool')
  eqK({ name: 'mcp__srv__other', title: 'exit_plan_mode' }, 'tool')
  eqK({ name: 'mcp__srv__other', title: 'ask_question' }, 'tool')
  eqK({ title: 'run_command', kind: 'execute' }, 'tool')
  eqK(
    {
      toolCallId: 'call_interaction_42',
      title: 'run_command',
      kind: 'execute',
    },
    'tool',
  )
  eqK({ title: 'write_to_file', kind: 'edit' }, 'plan', planD)
})

test('MCP resolver drives display, exact grants, precedence, underscore uniqueness, and paseo fallback', () => {
  const resOk = (title: string, servers: readonly string[]) => {
    const c = { title, rawInput: srvIn }
    return [
      mcpId(c, servers),
      disp(c, servers),
      mcpOk(c, srvPol, servers),
      td(c),
    ]
  }
  const expOk = [
    mid('srv', 'lookup'),
    'srv.lookup',
    true,
    { type: 'unknown' as const, input: srvIn, output: null },
  ]
  allEq(
    [
      'mcp_srv_lookup',
      'default_api:mcp_srv_lookup',
      'Run mcp_srv_lookup',
      'Run default_api:mcp_srv_lookup',
    ].map((t) => resOk(t, ['srv'])),
    expOk,
  )
  allEq(
    ['call_mcp_tool', 'Run default_api:call_mcp_tool'].map((t) => resOk(t, [])),
    expOk,
  )

  allEq(
    'mcp__srv__lookup srv:lookup swarm:spawn'
      .split(' ')
      .map((name) => mcpId({ name })),
    undefined,
  )
  eq(
    mcpOk({ title: 'mcp_srv_lookup', rawInput: {} }, undefined, ['srv']),
    false,
  )
  eq(mcpOk({ name: 'mcp_srv_lookup', title: 'Look up' }, srvPol, ['srv']), true)
  eq(disp({ title: 'contrib:switch_mode' }), 'contrib:switch_mode')

  const callMcp = (rawInput: unknown) => ({ title: 'call_mcp_tool', rawInput })
  const badSrv: Parameters<typeof mcpOk>[0][] = [
    { name: 'mcp__srv__lookup' },
    { name: 'srv:lookup' },
    { title: 'mcp_srv_close', rawInput: {} },
    { name: 'native_tool', title: 'Run mcp_srv_lookup' },
    { name: '', title: 'mcp_srv_lookup' },
    { name: 'mcp_srv_other', title: 'mcp_srv_lookup' },
    { title: 'Run mcp_srv_lookup extra' },
    { title: 'srv.lookup' },
  ]
  const badEmpty: Parameters<typeof mcpOk>[0][] = [
    { title: 'contrib:switch_mode' },
    { title: 'untrusted:call_mcp_tool', rawInput: srvIn },
    callMcp({ ServerName: 'srv', ToolName: 'close' }),
    callMcp({ ServerName: 'srv', ToolName: 1 }),
    callMcp(null),
    callMcp({ ServerName: 'srv', ToolName: 'Lookup' }),
  ]
  allEq(
    badSrv.map((c) => mcpOk(c, srvPol, ['srv'])),
    false,
  )
  allEq(
    badEmpty.map((c) => mcpOk(c, srvPol, [])),
    false,
  )
  eq(mcpOk({ title: 'Run mcp_other_lookup' }, srvPol, ['srv', 'other']), false)
  checkMcpParity('default_api:mcp_srv_lookup')
  checkMcpParity('default_api:call_mcp_tool')

  const uCall = { title: 'Run default_api:mcp_srv_one_lookup_item' }
  const uGrant = pol('srv_one', 'lookup_item')
  deq(mcpId(uCall, ['srv_one']), mid('srv_one', 'lookup_item'))
  deq(
    [disp(uCall, ['srv_one']), mcpOk(uCall, uGrant, ['srv_one'])],
    ['srv_one.lookup_item', true],
  )
  allEq(
    [[], ['other'], ['srv', 'srv_one']].map((s) => [
      mcpId(uCall, s),
      mcpOk(uCall, uGrant, s),
      disp(uCall, s),
    ]),
    [undefined, false, uCall.title],
  )
  deq(mcpId({ name: 'mcp__srv_lookup' }, ['_srv']), mid('_srv', 'lookup'))
  eq(mcpOk({ name: 'mcp_srv_one_lookup_Item' }, uGrant, ['srv_one']), false)

  const pCall = { title: 'Run default_api:mcp_paseo_get_agent_activity' }
  const cCall = { name: 'mcp_paseo_custom_run' }
  const pId = mid('paseo', 'get_agent_activity')
  deq(
    [mcpId(pCall), mcpId(pCall, ['other']), mcpId({ name: 'mcp_paseo_' })],
    [pId, pId, undefined],
  )
  deq(
    [disp(pCall), mcpOk(pCall, pol('paseo', 'get_agent_activity'))],
    ['paseo.get_agent_activity', true],
  )
  const cGrant = pol('paseo_custom', 'run')
  deq(mcpId(cCall, ['paseo_custom']), mid('paseo_custom', 'run'))
  deq(
    [disp(cCall, ['paseo_custom']), mcpOk(cCall, cGrant, ['paseo_custom'])],
    ['paseo_custom.run', true],
  )
  deq(
    mcpId({ name: 'mcp_paseo_status' }, ['paseo_custom']),
    mid('paseo', 'status'),
  )
  deq(
    [
      mcpId(cCall, ['paseo', 'paseo_custom']),
      mcpOk(cCall, cGrant, ['paseo', 'paseo_custom']),
    ],
    [undefined, false],
  )
})

test('elicitation forms, raw ask_question normalization, answers, and Brain matching', () => {
  const qs = normE(fx.foreground)
  const enumQs = normE(
    reqSchema({
      env: { type: 'string', title: 'Deploy', enum: ['staging', 'prod'] },
    }),
  )
  const otherQs = normE(
    reqSchema({ q1_other: { type: 'string', title: 'Extra?' } }),
  )
  const optA = ['(Recommended) Option A: Direct fix', 'Option B: Full refactor']
  const optB = ['Linux, x86_64', 'macOS']
  deq(toQIn(qs), {
    questions: [
      qItem('Which implementation path?', optA.map(lbl)),
      qItem('Select target platforms', optB.map(lbl), true, true, 'Question 2'),
    ],
  })
  deq(toQIn(otherQs), { questions: [qItem('Extra?', [])] })
  deq(
    [normE({ message: '  Go?  ' }).map((q) => q.question), normE({})],
    [['Go?'], []],
  )
  deq(enumQs, [
    {
      id: 'env',
      ...qItem('Deploy', [qOpt('staging'), qOpt('prod')], false, false),
    },
  ])

  deq(resp(enumQs, allow({ 'Question 1': 'canary' })), acc({ env: 'canary' }))
  const multi = allow({
    'Question 1': optA[0],
    'Question 2': 'Linux, x86_64, Windows ARM64',
  })
  deq(resp(qs, multi), acc({ q1: '1', q2: ['1'], q2_other: 'Windows ARM64' }))
  deq(resp(qs, allow({ 'Question 1': 'Custom' })), acc({ q1_other: 'Custom' }))
  deq(resp(qs, { behavior: 'deny' }), { action: 'decline' })

  const ans = allow({
    'Question 1': optA[1],
    'Question 2': 'Linux, x86_64, macOS',
  })
  eq(fmtA(qs.slice(0, 1), ans), optA[1])
  eq(
    fmtA(qs, ans),
    `Which implementation path?\nAnswer: ${optA[1]}\n\nSelect target platforms\nAnswer: Linux, x86_64, macOS`,
  )
  eq(fmtA(qs, { behavior: 'deny' }), 'Declined')

  const yn = normQ({
    questions: [
      { question: 'Go?', options: ['Yes', 'No'], is_multi_select: false },
    ],
  })
  deq(yn, [{ id: 'q1', ...qItem('Go?', [qOpt('0', 'Yes'), qOpt('1', 'No')]) }])
  deq(normQ({ question: 'Name?' }), [{ id: 'q1', ...qItem('Name?', []) }])
  const dup = normQ({
    questions: [
      { header: 'Target', question: 'Primary?', options: ['Linux', 'macOS'] },
      {
        header: 'Target',
        question: 'Fallback?',
        options: ['Linux', 'Windows'],
      },
    ],
  })
  const dupRes = allow({ Target: 'Linux', 'Target (2)': 'Windows' })
  deq(
    dup.map((q) => q.header),
    ['Target', 'Target (2)'],
  )
  deq(resp(dup, dupRes), acc({ q1: '0', q2: '1' }))
  eq(fmtA(dup, dupRes), 'Primary?\nAnswer: Linux\n\nFallback?\nAnswer: Windows')

  const wokenQ = {
    header: 'Choice',
    question: 'Background check finished. Which option?',
    options: ['(Recommended) Option 1', 'Option 2'],
    is_multi_select: false,
  }
  const woken = normQ({ questions: [wokenQ] })
  const wokenRep = normE(fx.wokenReplay)
  const asked = normQ({
    questions: [
      { header: 'Env', question: 'Which implementation path?', options: optA },
      {
        header: 'Plat',
        question: 'Select target platforms',
        is_multi_select: true,
        options: optB,
      },
    ],
  })
  eq(sameQ(woken, wokenRep), true)
  eq(sameQ(asked, qs), true)
  eq(sameQ(asked, wokenRep), false)
  eq(sameQ([], []), false)
})

test('RequestPermissionRequestSchema preserves _meta and extractSecurityWarning formats, dedupes, and truncates', () => {
  const top = { 'agy.security.warning': 'Top', custom: true }
  const tW = wm({ title: 'Tool', message: 'Caution' })
  const oW = wm({ title: 'Net', message: 'Out' })
  const parsed = PermSchema.safeParse({
    sessionId: 's1',
    _meta: top,
    toolCall: { toolCallId: 'interaction_1', title: 'Confirm', ...tW },
    options: [
      { optionId: 'allow', name: 'Allow', kind: 'allow_once', ...oW },
      { optionId: 'deny', name: 'Deny', kind: 'reject_once', _meta: null },
    ],
  })
  eq(parsed.success, true)
  deq(parsed.data?._meta, top)
  deq(parsed.data?.toolCall._meta, tW._meta)
  deq(parsed.data?.options[0]._meta, oW._meta)
  eq(parsed.data?.options[1]._meta, null)

  const eqW = (r: ReturnType<typeof warn>, desc: string, ids: string[]) =>
    deq([r?.description, [...(r?.warnedOptionIds ?? [])]], [desc, ids])
  eq(
    warn({ options: [{ optionId: 'a' }, { optionId: 'd', _meta: null }] }),
    undefined,
  )
  eq(
    warn({
      ...wm('  '),
      toolCall: wm({ title: ' ', message: '' }),
      options: [ow('a', 123)],
    }),
    undefined,
  )

  const ded = warn({
    options: [
      ow('a1', { title: '  Destructive  ', message: '  Deletes  ' }),
      ow('a2', { title: 'Destructive', message: 'Deletes' }),
      { optionId: 'r1', _meta: {} },
    ],
  })
  eqW(ded, 'Destructive: Deletes', ['a1', 'a2'])
  eqW(
    warn({
      ...wm('Req'),
      toolCall: wm({ title: 'Tool' }),
      options: [ow('o1', { message: 'Opt' })],
    }),
    'Req\nTool\nOpt',
    ['o1'],
  )
  eqW(warn({ ...wm('Global'), options: [{ optionId: 'a' }] }), 'Global', [])

  const f512 = '🔥'.repeat(512)
  const ex = warn({ options: [ow('a', f512)] })
  const tr = warn({ options: [ow('a', `${f512}🔥`)] })
  deq([ex?.description, [...(ex?.description ?? '')].length], [f512, 512])
  deq(
    [tr?.description, [...(tr?.description ?? '')].length],
    [`${'🔥'.repeat(511)}…`, 512],
  )
})
