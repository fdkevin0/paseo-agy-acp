import { mkdtemp, mkdir, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { test } from 'node:test'
import { readInboxState, readSubagents } from '../server/brain-store.ts'
import { BrainNode } from '../server/brain.ts'
import { isNativeToolName as isNat } from '../server/common.ts'
import { toolDetail as td } from '../server/mapping.ts'
import { isSubagentMessage, SubagentRegistry } from '../server/subagents.ts'
import { allEq, deq, eq } from './helpers.ts'

type Native = Parameters<typeof isNat>[1]
const parent = '11111111-1111-4111-8111-111111111111'
const child = '22222222-2222-4222-8222-222222222222'
const alive = {
  conversationId: child,
  state: 'SUBAGENT_STATE_ALIVE',
  spawnStepIndex: 1,
}
const call = (i: number, name: string, args: object) => ({
  step_index: i,
  type: 'PLANNER_RESPONSE',
  tool_calls: [{ name, args }],
})
const res = (i: number, content = 'done', status = 'DONE') => ({
  step_index: i,
  type: 'GENERIC',
  status,
  content,
})
const wrap4 = (n: string) => [
  n,
  `default_api:${n}`,
  `Run ${n}`,
  `Run default_api:${n}`,
]
const wf = (p: string, v: unknown) => writeFile(p, JSON.stringify(v))
const bgMsg = (id: string) =>
  `Tool is running as a background task with task id: ${id}`

function checkManage(
  isDaemon: boolean,
  foreign: string,
  nativeKill: string,
  ck: (p: BrainNode) => boolean,
) {
  const p = new BrainNode('ex')
  p.project(
    call(1, 'run_command', {
      CommandLine: 'ex',
      IsDaemon: isDaemon,
      MaxIterations: 3,
    }),
  )
  p.project(res(2, bgMsg('t1'), 'RUNNING'))
  eq(ck(p), true)
  p.project(call(3, foreign, { Action: 'kill', TaskId: 't1' }))
  p.project(res(4, 'external'))
  eq(ck(p), true, foreign)
  p.project(call(5, nativeKill, { Action: 'kill', TaskId: 't1' }))
  p.project(res(6))
  eq(ck(p), false, nativeKill)
}

function checkAct(name: string) {
  const p = new BrainNode('ex')
  p.project(call(10, name, { Recipient: child }))
  const before = p.activeChildIds([alive], 9)
  p.project(res(11, JSON.stringify({ conversationId: child })))
  return [before, isSubagentMessage(name), p.activeChildIds([alive], 9)]
}

async function readSpawn(name: string) {
  const root = await mkdtemp(join(tmpdir(), 'agy-id-'))
  try {
    const subD = join(root, parent, '.system_generated/subagents')
    const msgD = join(root, child, '.system_generated/messages')
    await Promise.all([
      mkdir(subD, { recursive: true }),
      mkdir(msgD, { recursive: true }),
    ])
    const tool = {
      conversationId: parent,
      stepIndex: 23,
      toolCall: { id: 'spawn-ex', name, argumentsJson: '{}' },
    }
    const init = {
      id: 'init',
      sender: parent,
      recipient: child,
      priority: 'MESSAGE_PRIORITY_HIGH',
      content: 'work',
      sourceMetadata: { tool },
    }
    await Promise.all([
      wf(join(subD, `${child}.json`), alive),
      wf(join(msgD, 'init.json'), init),
      wf(join(msgD, 'read.json'), { init: true }),
    ])
    const [ib, [sub]] = await Promise.all([
      readInboxState(root, child),
      readSubagents(root, parent),
    ])
    return [ib.consumedNonUserCount, sub.spawnStepIndex, sub.spawnCallId]
  } finally {
    await rm(root, { recursive: true, force: true })
  }
}

test('native identity boundary accepts documented wrappers and rejects foreign collisions', () => {
  const ok: [string, Native][] = [
    ['invoke_subagent', 'invoke_subagent'],
    ['default_api:send_message', 'send_message'],
    ['Run manage_subagents', 'manage_subagents'],
    ['Run default_api:manage_task', 'manage_task'],
    ['schedule', 'schedule'],
    ['run invoke_subagent', 'invoke_subagent'],
    ['RUN default_api:send_message', 'send_message'],
    ['Run  manage_subagents', 'manage_subagents'],
    ['Run\tmanage_task', 'manage_task'],
  ]
  const bad: [string, Native][] = [
    ['Run INVOKE_SUBAGENT', 'invoke_subagent'],
    ['default_api:SCHEDULE', 'schedule'],
    ['mcp__ex__invoke_subagent', 'invoke_subagent'],
    ['Run mcp__ex__manage_task', 'manage_task'],
    ['mcp_ex_send_message', 'send_message'],
    ['Vendor.manage_subagents', 'manage_subagents'],
    ['default_api:Vendor.schedule', 'schedule'],
    ['schedule_archive', 'schedule'],
    ['Run invoke_subagent extra', 'invoke_subagent'],
    ['send_message', 'invoke_subagent'],
  ]
  allEq(
    ok.map(([n, e]) => isNat(n, e)),
    true,
  )
  allEq(
    bad.map(([n, e]) => isNat(n, e)),
    false,
  )
})

test('foreign manage_task, message, spawn, and schedule calls cannot trigger native lifecycle effects', async () => {
  const bg = (p: BrainNode) => p.hasBackground()
  const dm = (p: BrainNode) => p.hasDaemons()
  checkManage(false, 'mcp__ex__manage_task', 'manage_task', bg)
  checkManage(false, 'Vendor.manage_task', 'default_api:manage_task', bg)
  checkManage(false, 'Run manage_task extra', 'Run default_api:manage_task', bg)
  checkManage(true, 'mcp__ex__manage_task', 'manage_task', dm)
  checkManage(true, 'mcp_ex_manage_task', 'Run manage_task', dm)
  checkManage(
    true,
    'default_api:Vendor.manage_task',
    'Run default_api:manage_task',
    dm,
  )

  const foreign = [
    'mcp__ex__send_message',
    'Vendor.send_message',
    'Run send_message extra',
    'mcp__ex__invoke_subagent',
    'Vendor.invoke_subagent',
  ]
  allEq(foreign.map(checkAct), [[], false, []])
  allEq(wrap4('send_message').map(checkAct), [[child], true, [child]])
  allEq(wrap4('invoke_subagent').map(checkAct), [[], false, [child]])
  allEq(await Promise.all(wrap4('invoke_subagent').map(readSpawn)), [
    0,
    23,
    'spawn-ex',
  ])
  deq(await readSpawn('mcp__ex__invoke_subagent'), [1, 1, undefined])

  const sys = `<SYSTEM_MESSAGE>\n[Message] timestamp=2026-11-11T00:00:00Z sender=${child} priority=MESSAGE_PRIORITY_HIGH content=r\n</SYSTEM_MESSAGE>`
  const projSched = (name: string) => {
    const p = new BrainNode('ex')
    p.project(call(1, name, { TimerCondition: 'any' }))
    p.project(res(2, bgMsg('tm'), 'WAITING'))
    const items = p.project({
      step_index: 3,
      type: 'SYSTEM_MESSAGE',
      content: sys,
    })
    return [
      p.hasBackground(),
      items.some((i) => i.type === 'tool_call' && i.status === 'canceled'),
    ]
  }
  allEq(wrap4('schedule').map(projSched), [false, true])
  deq(projSched('Vendor.schedule'), [true, false])
})

test('foreign spawn cards cannot acquire ownership and foreign management does not trigger kill sync', async () => {
  const events: unknown[] = []
  let syncReads = 0
  const no = () => false
  const reg = new SubagentRegistry({
    sessionId: 'ex',
    cwd: '/ex',
    brainRoot: '/ex',
    capabilities: ['session.subsession'],
    emit: (e) => events.push(e),
    getNativeId: () => parent,
    isParentTurnActive: no,
    isLoading: no,
    isUnavailable: no,
    readSubagents: async () => (syncReads++, []),
  })
  const link = (n: string) => reg.canLinkChild(child, parent, n)
  const mkCard = <D>(callId: string, name: string, detail: D) => ({
    id: `ex:tool:${callId}`,
    type: 'tool_call' as const,
    callId,
    name,
    status: 'completed' as const,
    error: null,
    detail,
  })
  const linkMgmt = (name: string) =>
    reg.linkSubsession(
      'ex',
      parent,
      mkCard('c', name, { type: 'plain_text', text: 'done' }) as never,
    )

  const fSpawns = ['mcp__ex__invoke_subagent', 'Vendor.invoke_subagent']
  allEq(fSpawns.map(link), false)
  allEq(
    fSpawns.map(
      (title) => td({ title, rawOutput: { conversationId: child } }).type,
    ),
    'unknown',
  )

  const crafted = mkCard('x', 'foreign:invoke_subagent', {
    type: 'sub_agent' as const,
    childSessionId: child,
    log: '',
  })
  reg.linkSubsession('ex', parent, crafted)
  deq(
    [crafted.detail.childSessionId, reg.hasChild(child), events],
    [undefined, false, []],
  )

  allEq(wrap4('invoke_subagent').map(link), true)
  eq(link('send_message'), false)
  reg.rememberSubagents([alive])
  deq(
    [
      link('send_message'),
      link('mcp__ex__send_message'),
      link('Vendor.send_message'),
    ],
    [true, false, false],
  )

  linkMgmt('mcp__ex__manage_subagents')
  linkMgmt('Vendor.manage_subagents')
  linkMgmt('Run manage_subagents extra')
  await Promise.resolve()
  eq(syncReads, 0)
  linkMgmt('manage_subagents')
  linkMgmt('default_api:manage_subagents')
  linkMgmt('Run manage_subagents')
  linkMgmt('Run default_api:manage_subagents')
  await Promise.resolve()
  eq(syncReads, 4)
})
