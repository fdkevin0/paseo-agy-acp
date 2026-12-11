import assert from 'node:assert/strict'
import { test, type TestContext } from 'node:test'
import type * as acp from '@agentclientprotocol/sdk/unstable'
import type { ProviderEvent } from '@getpaseo/plugin/server/provider'
import { readSubagents, TranscriptReader } from '../server/brain-store.ts'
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
  acpMsg as msg,
  acpUser as uMsg,
  createFakeAcp,
  createProviderHarness,
  createSessionHarness,
  defaultConfigOptions,
  deferred,
  deq,
  END,
  eq,
  eventsOf,
  promptText,
  type FakeAcpHarness,
  type FakeAcpRuntime,
} from './helpers.ts'

const NATIVE = '33333333-3333-4333-8333-333333333333'
const STALE = '44444444-4444-4444-8444-444444444444'
const PERS = { version: 1 as const, data: { sessionId: NATIVE } }
type PH = Awaited<ReturnType<typeof createProviderHarness>>
type MgrOpts = NonNullable<
  Parameters<typeof createSessionHarness>[1]
>['managerOptions']

const baseCfg = () =>
  defaultConfigOptions({
    model: 'small',
    models: [
      ['small', 'small'],
      ['large', 'large'],
    ],
  })
const bgStep = (i: number, tid: string) =>
  gen(i, `Tool is running as a background task with task id: ${tid}`, 'RUNNING')
const waitA = (h: PH, text: string) =>
  h.waitForEvent(
    (e) =>
      e.type === 'timeline.item' &&
      e.item.type === 'assistant_message' &&
      e.item.text === text,
  )
const turnIs =
  (sid: string, state: string, nth = 1, evs?: readonly ProviderEvent[]) =>
  (e: ProviderEvent) =>
    e.type === 'session.turn' &&
    e.sessionId === sid &&
    e.state === state &&
    (!evs ||
      eventsOf(evs, 'session.turn', sid).filter((x) => x.state === state)
        .length === nth)
const reqDone = (id: string) => (e: ProviderEvent) =>
  e.type === 'request.completed' && e.requestId === id
const hasM = (a: FakeAcpHarness, ...ms: string[]) =>
  a.calls.some((c) => ms.includes(c.method))
const cntM = (a: FakeAcpHarness, ...ms: string[]) =>
  a.calls.filter((c) => ms.includes(c.method)).length
const rtSt = (a: FakeAcpHarness) =>
  a.runtimes.map((r) => [r.closed, r.fullAccess])
const noFail = (evs: readonly ProviderEvent[]) =>
  eq(
    evs.some(
      (e) =>
        e.type === 'session.runtime_failed' ||
        e.type === 'request.failed' ||
        (e.type === 'session.turn' && e.state === 'failed'),
    ),
    false,
  )

async function canStop(h: PH, sid: string, rid: string, want: boolean) {
  await h.send({
    type: 'session.can_stop_runtime',
    requestId: rid,
    sessionId: sid,
  })
  const ev = await h.waitForEvent(
    (e) => e.type === 'session.can_stop_runtime' && e.requestId === rid,
  )
  deq(ev, {
    type: 'session.can_stop_runtime',
    requestId: rid,
    sessionId: sid,
    canStop: want,
  })
}

async function seedBg(
  root: string,
  text: string,
  id: string | undefined,
  cmd: string,
  tid: string,
  reply: string,
) {
  const call = {
    ...(id ? { id } : {}),
    name: 'run_command',
    args: { CommandLine: cmd },
  }
  await wr(root, NATIVE, [
    usr(0, text),
    pln(1, { toolCalls: [call] }),
    bgStep(2, tid),
    pln(3, reply),
  ])
}

async function seedStale(root: string) {
  await wrSub(root, NATIVE, STALE, {
    spawnStepIndex: 1,
    spawnCallId: 'inv-stale',
    initRead: false,
  })
  await wr(root, STALE, [
    sys(0, NATIVE, 'stale'),
    pln(1, { status: 'RUNNING' }),
  ])
  await wrInbox(root, NATIVE, {
    id: 'm1',
    sender: STALE,
    content: 'unread',
    read: false,
  })
  await wrInbox(root, NATIVE, {
    id: 'm2',
    sender: STALE,
    content: 'deficit',
    read: true,
  })
  const calls = [
    { id: 'bg-stale', name: 'run_command', args: { CommandLine: 'bg' } },
    {
      id: 'cron-stale',
      name: 'schedule',
      args: { CronExpression: '0 * * * *', IsDaemon: true, Prompt: 't' },
    },
    { id: 'inv-stale', name: 'invoke_subagent', args: { Role: 'R' } },
  ]
  await wr(root, NATIVE, [
    usr(0, 'stale-everything'),
    pln(1, { toolCalls: calls }),
    bgStep(2, `${NATIVE}/task-stale\n`),
    bgStep(3, `${NATIVE}/cron-stale\n`),
    gen(4, `Launched subagent conversationId=${STALE}`),
    pln(5, 'WAITING_STALE'),
  ])
}

type AcpOpts = {
  loadSession?: boolean
  resume?: boolean
  failReload?: boolean
  reloadGate?: { entered: (k: string) => void; wait: Promise<void> }
  onPerm?: (r: acp.RequestPermissionResponse) => void
}

function makeAcp(getRoot: () => string, opts: AcpOpts = {}) {
  let seq = 10
  const cancels = new Map<number, () => void>()
  const prompts: Array<{
    runtimeId: number
    text: string
    fullAccess: boolean
    config: Record<string, string>
  }> = []
  const snap = (rt: FakeAcpRuntime) =>
    Object.fromEntries(
      rt.configOptions.map((o) => [
        o.id,
        o.type === 'select' ? o.currentValue : '',
      ]),
    )
  const reload =
    (kind: 'load' | 'resume') => async (_p: unknown, rt: FakeAcpRuntime) => {
      opts.reloadGate?.entered(kind)
      if (opts.reloadGate) await opts.reloadGate.wait
      if (opts.failReload) throw new Error('Simulated reload failure')
      if (kind === 'load') {
        await rt.emitUpdate(uMsg('old'))
        await rt.emitUpdate(msg('HISTORY_REPLAY'))
      }
      rt.emitCommands([])
      return { configOptions: structuredClone(rt.configOptions) }
    }
  const acp = createFakeAcp({
    nativeId: NATIVE,
    loadSession: opts.loadSession ?? true,
    resume: opts.resume ?? false,
    configOptions: baseCfg,
    availableCommands: [],
    loadSessionHandler: reload('load'),
    resumeSession: reload('resume'),
    cancel: async (_p, rt) => {
      cancels.get(rt.id)?.()
      cancels.delete(rt.id)
      await rt.emitUpdate({
        sessionUpdate: 'available_commands_update',
        availableCommands: [{ name: 'cancel-ack', description: 'ack' }],
      })
    },
    prompt: async (params, rt) => {
      const text = promptText(params)
      const root = getRoot()
      prompts.push({
        runtimeId: rt.id,
        text,
        fullAccess: rt.fullAccess,
        config: snap(rt),
      })
      await rt.emitUpdate(uMsg(text))
      if (text === 'background' || text === 'settle-bg') {
        const s = text === 'settle-bg'
        const reply = s ? 'WAITING_SETTLE' : 'WAITING'
        await seedBg(
          root,
          text,
          s ? 'call-settle' : undefined,
          'bg',
          s ? 'task-settle' : 'task-1',
          reply,
        )
        await rt.emitUpdate({
          sessionUpdate: 'tool_call',
          toolCallId: s ? 'call-settle' : 'call-background',
          title: 'bg',
          rawInput: { CommandLine: 'bg' },
          status: 'in_progress',
        })
        await rt.emitUpdate(msg(reply))
      } else if (text === 'stale-everything') {
        await seedStale(root)
        await rt.emitUpdate(msg('WAITING_STALE'))
      } else if (text === 'enter-plan-bg') {
        const m = rt.configOptions.find((o) => o.id === 'mode')!
        if (m.type === 'select') m.currentValue = 'plan'
        await rt.emitUpdate({
          sessionUpdate: 'config_option_update',
          configOptions: structuredClone(rt.configOptions),
        })
        await seedBg(
          root,
          text,
          'bg-plan',
          'bg plan',
          `${NATIVE}/task-plan\n`,
          'ENTERED_PLAN_BG',
        )
        await rt.emitUpdate(msg('ENTERED_PLAN_BG'))
      } else if (text === 'ignore-cancel' || text === 'hang') {
        await app(root, NATIVE, [usr(seq++, text)])
        await rt.emitUpdate(msg(text === 'hang' ? 'HANGING' : 'IGNORE_CANCEL'))
        if (text === 'ignore-cancel') await new Promise<void>(() => {})
        await new Promise<void>((r) => cancels.set(rt.id, r))
        return { stopReason: 'cancelled' as const }
      } else {
        if (rt.fullAccess) {
          const optsP = [
            { optionId: 'allow', name: 'Allow', kind: 'allow_once' as const },
          ]
          opts.onPerm?.(
            await rt.requestPermission({
              toolCall: { toolCallId: 'p', title: 'probe', rawInput: {} },
              options: optsP,
            }),
          )
        }
        await app(root, NATIVE, [usr(seq, text), pln(seq + 1, 'NEW_REPLY')])
        seq += 2
        await rt.emitUpdate(msg('NEW_REPLY'))
      }
      return END
    },
  })
  return { acp, prompts }
}

async function setupP(t: TestContext, opts: AcpOpts = {}) {
  let root = ''
  const { acp, prompts } = makeAcp(() => root, opts)
  const h = await createProviderHarness(t, { acp })
  root = h.brainRoot
  return { h, acp, prompts }
}

async function setupS(t: TestContext, opts: AcpOpts = {}, mgr?: MgrOpts) {
  let root = ''
  const { acp, prompts } = makeAcp(() => root, opts)
  const h = await createSessionHarness(t, { acp, managerOptions: mgr })
  root = h.brainRoot
  return { h, acp, prompts }
}

async function intCancel(h: PH, sid: string, rid: string, nth = 1) {
  await h.interrupt({ sessionId: sid, requestId: rid })
  await h.waitForEvent(reqDone(rid))
  await h.waitForEvent(turnIs(sid, 'canceled', nth, h.events))
}

async function startGated(
  t: TestContext,
  opts: AcpOpts & {
    sid?: string
    config?: Record<string, unknown>
    wantKind: string
  },
) {
  const ent = deferred<string>()
  const rel = deferred<void>()
  t.after(() => rel.resolve())
  const sid = opts.sid ?? 's'
  const res = await setupP(t, {
    ...opts,
    reloadGate: { entered: ent.resolve, wait: rel.promise },
  })
  await res.h.openReady({ sessionId: sid, config: opts.config })
  await res.h.prompt('stale-everything', { sessionId: sid })
  await waitA(res.h, 'WAITING_STALE')
  await intCancel(res.h, sid, 'int-1')
  eq(await ent.promise, opts.wantKind)
  return { ...res, release: rel }
}

function makeGate<A extends unknown[], R>(
  t: TestContext,
  fb: (...a: A) => Promise<R>,
  gated: () => Promise<R>,
) {
  let armed = false
  const ent = deferred<void>()
  const gate = deferred<void>()
  t.after(() => gate.resolve())
  return {
    arm: () => (armed = true),
    entered: ent.promise,
    release: () => gate.resolve(),
    fn: async (...a: A): Promise<R> => {
      if (!armed) return fb(...a)
      armed = false
      ent.resolve()
      await gate.promise
      return gated()
    },
  }
}

class GatedReader extends TranscriptReader {
  private readonly match: string
  private readonly onMatch: () => Promise<void>
  constructor(match: string, onMatch: () => Promise<void>) {
    super()
    this.match = match
    this.onMatch = onMatch
  }
  override async read(root: string, id: string) {
    const res = await super.read(root, id)
    if (res.rows.some((r) => r.content === this.match)) await this.onMatch()
    return res
  }
}

async function assertStopsBg(
  t: TestContext,
  mode: 'plan' | 'full-access',
  nativeMode: 'plan' | 'accept-edits',
  full: boolean,
) {
  let perm: acp.RequestPermissionResponse | undefined
  const { h, acp, prompts } = await setupP(t, { onPerm: (r) => (perm = r) })
  await h.openReady({
    history: 'replay',
    config: {
      mcpServers: { test: { type: 'stdio', command: 'test-mcp', args: ['p'] } },
      model: 'large',
      thinkingOption: 'high',
      mode,
      systemPrompt: 'preserve system prompt',
    },
  })
  await h.prompt('background')
  await waitA(h, 'WAITING')
  await intCancel(h, 's', 'interrupt')
  await h.prompt('next')
  await h.waitForEvent(turnIs('s', 'completed'))
  deq(rtSt(acp), [
    [true, full],
    [false, full],
  ])
  const newCall = acp.calls.find((c) => c.method === 'newSession')!
  const loadParams = acp.calls.find((c) => c.method === 'loadSession')!
    .params as Record<string, unknown>
  const { sessionId, ...loadRest } = loadParams
  eq(sessionId, acp.runtimes[0].sessionId)
  deq(loadRest, newCall.params)
  deq(
    prompts.map((p) => p.runtimeId),
    [1, 2],
  )
  deq(prompts[1].config, {
    model: 'large',
    thought_level: 'high',
    mode: nativeMode,
  })
  deq(h.assistantTexts(), ['WAITING', 'NEW_REPLY'])
  noFail(h.events)
  assert.ok(
    h
      .tools()
      .some((x) => x.callId === 'call-background' && x.status === 'canceled'),
  )
  return perm
}

test('interrupt stops native background owner and restores plan and full-access sessions without history replay', async (t) => {
  await assertStopsBg(t, 'plan', 'plan', false)
  const perm = await assertStopsBg(t, 'full-access', 'accept-edits', true)
  deq(perm?.outcome, { outcome: 'selected', optionId: 'allow' })
})

test('closing during interruption or epoch update never spawns a replacement runtime', async (t) => {
  const { h, acp } = await setupP(t)
  await h.openReady()
  await h.prompt('background')
  await waitA(h, 'WAITING')
  await h.interrupt({ requestId: 'int' })
  await h.closeSession('s', 'close')
  await h.waitForEvent((e) => e.type === 'session.closed')
  await h.waitForEvent(reqDone('int'))
  deq(rtSt(acp), [[true, false]])
  eq(hasM(acp, 'loadSession', 'resumeSession'), false)

  const epGate = makeGate(t, readSubagents, async () => [])
  const ep = await setupS(
    t,
    {},
    { hasActiveBackgroundWork: async () => true, readSubagents: epGate.fn },
  )
  await ep.h.open({ sessionId: 's-ep' })
  epGate.arm()
  const intP = ep.h.interrupt({ sessionId: 's-ep' })
  await epGate.entered
  await ep.h.closeSession('s-ep')
  epGate.release()
  await intP
  eq(eventsOf(ep.h.events, 'session.closed', 's-ep').length, 1)
  deq(rtSt(ep.acp), [[true, false]])
})

test('interrupt without active background work uses native session/cancel fast path without relaunching', async (t) => {
  const { h, acp } = await setupP(t)
  await h.openReady()
  await h.interrupt({ requestId: 'int' })
  await h.waitForEvent(reqDone('int'))
  await h.waitForEvent(
    (e) =>
      e.type === 'session.commands' &&
      e.commands.some((c) => c.name === 'cancel-ack'),
  )
  deq(rtSt(acp), [[false, false]])
  eq(hasM(acp, 'cancel'), true)
  eq(hasM(acp, 'loadSession', 'resumeSession'), false)
})

test('interrupt returns while reload is gated, serializes queued configure/prompt, fences stale artifacts, and uses in-place cancel afterwards', async (t) => {
  const { h, acp, prompts, release } = await startGated(t, {
    config: { model: 'small', thinkingOption: 'low', mode: 'plan' },
    wantKind: 'load',
  })
  await h.configure(
    { mode: 'full-access', model: 'large', thinkingOption: 'high' },
    { requestId: 'cfg' },
  )
  await h.prompt('next')
  await h.waitForEvent(turnIs('s', 'started', 2, h.events))
  eq(h.events.some(reqDone('cfg')), false)

  release.resolve()
  await h.waitForEvent(reqDone('cfg'))
  await h.waitForEvent(turnIs('s', 'completed'))
  eq(prompts[1].text, 'next')
  eq(prompts[1].fullAccess, true)
  deq(prompts[1].config, {
    model: 'large',
    thought_level: 'high',
    mode: 'accept-edits',
  })
  await canStop(h, 's', 'can-stop', true)

  const rtId = prompts[1].runtimeId
  const rtCount = acp.runtimes.length
  await h.prompt('hang')
  await waitA(h, 'HANGING')
  await intCancel(h, 's', 'int-hang', 2)
  eq(acp.runtimes.length, rtCount)
  eq(acp.runtimes[rtId - 1].closed, false)
  assert.ok(
    acp.calls.some((c) => c.method === 'cancel' && c.runtimeId === rtId),
  )
})

test('interrupt prefers session/resume, cancels queued prompt before reload finishes, and reopen fences stale Brain state', async (t) => {
  const {
    h: first,
    acp: acp1,
    prompts,
    release,
  } = await startGated(t, {
    sid: 's1',
    resume: true,
    wantKind: 'resume',
  })
  await first.prompt('aborted-queued', { sessionId: 's1' })
  await first.waitForEvent(turnIs('s1', 'started', 2, first.events))
  await intCancel(first, 's1', 'int-2', 2)

  release.resolve()
  await first.prompt('after-resume', { sessionId: 's1' })
  await first.waitForEvent(turnIs('s1', 'completed'))
  eq(hasM(acp1, 'resumeSession'), true)
  eq(hasM(acp1, 'loadSession'), false)
  eq(
    prompts.some((p) => p.text === 'aborted-queued'),
    false,
  )
  eq(
    prompts.some((p) => p.text === 'after-resume'),
    true,
  )
  await first.close()

  const env = { HOME: first.home }
  const second = await createProviderHarness(t, {
    cwd: first.home,
    env,
    acp: makeAcp(() => first.brainRoot, { resume: true }).acp,
  })
  await second.openReady({ sessionId: 's2', persistence: PERS })
  await canStop(second, 's2', 'cs-reopen', true)
  await second.prompt('reopened-next', { sessionId: 's2' })
  await second.waitForEvent(turnIs('s2', 'completed'))
  await second.close()

  const { acp: acp3 } = makeAcp(() => first.brainRoot)
  const third = await createProviderHarness(t, {
    cwd: first.home,
    env,
    acp: acp3,
  })
  await third.openReady({
    sessionId: 's3',
    history: 'replay',
    persistence: PERS,
  })
  assert.ok(third.events.some(turnIs(`s3:child:${STALE}`, 'canceled')))
  await canStop(third, 's3', 'cs-replay', true)
  const loads = cntM(acp3, 'loadSession', 'resumeSession')
  const cancels = cntM(acp3, 'cancel')
  await third.prompt('hang', { sessionId: 's3' })
  await waitA(third, 'HANGING')
  await intCancel(third, 's3', 'int-hang')
  eq(cntM(acp3, 'loadSession', 'resumeSession'), loads)
  eq(cntM(acp3, 'cancel'), cancels + 1)
})

test('ignore-cancel fast-path timeout falls back to retire and reload, and non-reloadable ignore-cancel fails cleanly', async (t) => {
  const { h: ok, acp } = await setupP(t)
  await ok.openReady({ sessionId: 's-ok' })
  await ok.prompt('ignore-cancel', { sessionId: 's-ok' })
  await waitA(ok, 'IGNORE_CANCEL')
  await intCancel(ok, 's-ok', 'int-1')
  await ok.prompt('after-ignore', { sessionId: 's-ok' })
  await ok.waitForEvent(turnIs('s-ok', 'completed'))
  await canStop(ok, 's-ok', 'cs-1', true)
  eq(hasM(acp, 'loadSession'), true)

  const { h: nr } = await setupP(t, { loadSession: false })
  await nr.openReady({ sessionId: 's-nr' })
  await nr.prompt('ignore-cancel', { sessionId: 's-nr' })
  await waitA(nr, 'IGNORE_CANCEL')
  await nr.interrupt({ sessionId: 's-nr', requestId: 'int-2' })
  await nr.waitForEvent(
    (e) => e.type === 'request.failed' && e.requestId === 'int-2',
  )
  await nr.waitForEvent((e) => e.type === 'session.runtime_failed')
  await nr.waitForEvent(turnIs('s-nr', 'failed'))
  await canStop(nr, 's-nr', 'cs-2', true)
})

test('reload failure fails queued configure and prompt with root-cause diagnostic once', async (t) => {
  const { h, release } = await startGated(t, {
    sid: 's-fail',
    failReload: true,
    wantKind: 'load',
  })
  await h.configure(
    { model: 'large' },
    { sessionId: 's-fail', requestId: 'cfg-q' },
  )
  await h.prompt('prompt-q', { sessionId: 's-fail' })
  await h.waitForEvent(turnIs('s-fail', 'started', 2, h.events))

  release.resolve()
  const rtF = await h.waitForEvent((e) => e.type === 'session.runtime_failed')
  const cfgF = await h.waitForEvent(
    (e) => e.type === 'request.failed' && e.requestId === 'cfg-q',
  )
  const turnF = await h.waitForEvent(turnIs('s-fail', 'failed'))
  eq(eventsOf(h.events, 'session.runtime_failed').length, 1)
  assert.ok(rtF.type === 'session.runtime_failed')
  assert.match(rtF.error.message, /Simulated reload failure/)
  assert.ok(cfgF.type === 'request.failed')
  assert.match(
    cfgF.error.message,
    /ACP runtime has exited; reopen the session.*Simulated reload failure/,
  )
  assert.ok(turnF.type === 'session.turn' && turnF.state === 'failed')
  assert.match(turnF.error?.message ?? '', /Simulated reload failure/)
})

test('retireAndRecover after native plan switch does not resurrect full-access skipPermissions', async (t) => {
  const { h, acp, prompts } = await setupP(t)
  await h.openReady({ sessionId: 's-plan', config: { mode: 'full-access' } })
  await h.prompt('enter-plan-bg', { sessionId: 's-plan' })
  await waitA(h, 'ENTERED_PLAN_BG')
  await intCancel(h, 's-plan', 'int-plan')
  await h.prompt('after-plan', { sessionId: 's-plan' })
  await h.waitForEvent(turnIs('s-plan', 'completed'))
  deq(rtSt(acp), [
    [true, true],
    [false, false],
  ])
  const after = prompts.find((p) => p.text === 'after-plan')!
  eq(after.runtimeId, 2)
  eq(after.fullAccess, false)
  eq(after.config.mode, 'plan')
})

test('concurrent idle interrupt and full-access configure serialize cleanly across fast-path cancel and background-probe relaunch', async (t) => {
  const fast = await setupS(t)
  await fast.h.open({ sessionId: 's-f', config: { mode: 'plan' } })
  await Promise.all([
    fast.h.interrupt({ sessionId: 's-f' }),
    fast.h.configure({ mode: 'full-access' }, { sessionId: 's-f' }),
  ])
  await fast.h.prompt('after-fast', { sessionId: 's-f' })
  deq(rtSt(fast.acp), [
    [true, false],
    [false, true],
  ])
  eq(fast.prompts.find((p) => p.text === 'after-fast')?.fullAccess, true)
  noFail(fast.h.events)

  const pGate = makeGate(
    t,
    async () => false,
    async () => true,
  )
  const probe = await setupS(t, {}, { hasActiveBackgroundWork: pGate.fn })
  await probe.h.open({ sessionId: 's-p', config: { mode: 'plan' } })
  pGate.arm()
  const intP = probe.h.interrupt({ sessionId: 's-p' })
  await pGate.entered
  const cfgP = probe.h.configure({ mode: 'full-access' }, { sessionId: 's-p' })
  const prmP = probe.h.prompt('after-probe', { sessionId: 's-p' })
  pGate.release()
  await Promise.all([intP, cfgP, prmP])
  deq(rtSt(probe.acp), [
    [true, false],
    [true, false],
    [false, true],
  ])
  eq(probe.prompts.find((p) => p.text === 'after-probe')?.fullAccess, true)
  noFail(probe.h.events)
})

test('failed interrupt relaunch during post-RPC settleBrainTurn emits failed turn instead of canceled', async (t) => {
  const gate = makeGate(
    t,
    async () => {},
    async () => {},
  )
  const reader = () => new GatedReader('WAITING_SETTLE', gate.fn)
  const { h } = await setupS(
    t,
    { loadSession: false },
    { observationPollIntervalMs: 60_000, createTranscriptReader: reader },
  )
  await h.open({ sessionId: 's-settle' })
  gate.arm()
  const prompting = h.prompt('settle-bg', { sessionId: 's-settle' })
  await gate.entered
  await assert.rejects(
    h.interrupt({ sessionId: 's-settle' }),
    /cannot reload after interruption/,
  )
  gate.release()
  await prompting
  eq(eventsOf(h.events, 'session.runtime_failed', 's-settle').length, 1)
  const turnEnd = eventsOf(h.events, 'session.turn', 's-settle').find(
    (e) => e.state !== 'started',
  )
  assert.ok(turnEnd?.state === 'failed')
  assert.match(turnEnd.error?.message ?? '', /cannot reload after interruption/)
  eq(h.events.some(turnIs('s-settle', 'canceled')), false)
})
