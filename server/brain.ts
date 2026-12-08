import { stat } from 'node:fs/promises'
import { join } from 'node:path'
import type { ToolCall } from '@agentclientprotocol/sdk/unstable'
import type {
  ProviderEvent,
  ProviderTimelineItem,
} from '@getpaseo/plugin/server/provider'
import * as c from './common.ts'
import * as mp from './mapping.ts'
import {
  sameNormalizedQuestions,
  type NormalizedQuestion,
} from './questions.ts'
import * as io from './brain-io.ts'
import { BrainNode, type PendingTool } from './brain-projector.ts'

type Row = Record<string, unknown>
type ToolItem = Extract<ProviderTimelineItem, { type: 'tool_call' }>
type QAns = { answerText: string | null; declined: boolean; callId?: string }
type Sub = io.SubagentRecord
type Inbox = io.InboxState
type StepUsage = mp.StepUsage
type TaggedWakeup = Inbox['messages'][number] & {
  tool: { conversationId: string; stepIndex: number; name?: string }
}
type TurnSt = 'completed' | 'failed' | 'canceled'
type Unread = { sender: string; content: string }
export type RuntimeEpoch = {
  afterStepIndex: number
  ignoredMessageIds: ReadonlySet<string>
  ignoredUnreadMessages: ReadonlyMap<string, Unread>
  ignoredSubagentIds: ReadonlySet<string>
}

const tsOf = (r: Row) =>
  typeof r.created_at === 'string' ? r.created_at : undefined
const spawnTool = (ib: Inbox) =>
  ib.messages.find((m) =>
    c.isNativeToolName(m.tool?.name ?? '', 'invoke_subagent'),
  )?.tool
const adjustInbox = (ib: Inbox, ep?: RuntimeEpoch): Inbox => {
  if (!ep) return ib
  const ok = (m: io.BrainMessageRecord) => !ep.ignoredMessageIds.has(m.id)
  const n = ib.messages.filter(
    (m) => io.isWakeupMessage(m) && ib.readIds.has(m.id) && ok(m),
  ).length
  return {
    ...ib,
    unconsumedHighPriority: ib.unconsumedHighPriority.filter(ok),
    consumedNonUserCount: n,
  }
}
const subIgnored = (n: BrainNode, r: Row, ib: Inbox, ep?: RuntimeEpoch) => {
  if (!ep?.ignoredUnreadMessages.size || r.type !== 'SYSTEM_MESSAGE') return
  const txt = String(r.content ?? '')
  for (const [id, m] of ep.ignoredUnreadMessages) {
    const hit =
      ib.readIds.has(id) &&
      txt.includes(`sender=${m.sender}`) &&
      (!m.content || txt.includes(`content=${m.content}`))
    if (hit) n.consumedMessages = Math.max(0, n.consumedMessages - 1)
  }
}

export function computeRuntimeEpoch(
  rows: readonly Row[],
  ib: Inbox,
  subs: readonly Sub[],
  minStep = -1,
  prev?: RuntimeEpoch,
): RuntimeEpoch | undefined {
  let after = Math.max(minStep, prev?.afterStepIndex ?? -1)
  for (const r of rows) {
    const s = Number(r.step_index)
    if (Number.isInteger(s) && s > after) after = s
  }
  const ids = new Set(prev?.ignoredMessageIds)
  const unread = new Map(prev?.ignoredUnreadMessages)
  for (const m of ib.messages) {
    if (!io.isWakeupMessage(m)) continue
    ids.add(m.id)
    if (!ib.readIds.has(m.id))
      unread.set(m.id, { sender: m.sender, content: m.content ?? '' })
  }
  const igSubs = new Set(prev?.ignoredSubagentIds)
  for (const s of subs)
    if (s.state === io.SUBAGENT_ALIVE) igSubs.add(s.conversationId)
  if (after < 0 && !ids.size && !igSubs.size) return
  return {
    afterStepIndex: after,
    ignoredMessageIds: ids,
    ignoredUnreadMessages: unread,
    ignoredSubagentIds: igSubs,
  }
}

export async function captureRuntimeEpoch(
  root: string,
  id: string,
  o?: {
    minAfterStep?: number
    previous?: RuntimeEpoch
    readSubagents?: typeof io.readSubagents
  },
) {
  if (!c.sessionIdPattern.test(id)) return
  const [rows, ib, subs, tail] = await Promise.all([
    io.readTranscriptRows(root, id),
    io.readInboxState(root, id),
    (o?.readSubagents ?? io.readSubagents)(root, id),
    io.readLastStepIndex(root, id).catch(() => -1),
  ])
  const min = Math.max(o?.minAfterStep ?? -1, tail)
  return computeRuntimeEpoch(rows, ib, subs, min, o?.previous)
}

export class ModelUsageObserver {
  private cand?: [number, StepUsage]
  private pub?: StepUsage
  private floor = -1
  latest?: StepUsage
  latestStep = -1
  private readonly minStep: number
  private readonly publish: (u: StepUsage) => boolean | void
  constructor(minStep: number, publish: (u: StepUsage) => boolean | void) {
    this.minStep = minStep
    this.publish = publish
  }
  observe(r: {
    rows: readonly Row[]
    reset: boolean
    snapshotStepIndices?: ReadonlySet<number>
  }) {
    if (r.reset)
      ((this.floor = Math.max(this.floor, this.latestStep)),
        (this.cand = undefined))
    for (const row of r.rows) {
      const s = Number(row.step_index)
      if (
        Number.isInteger(s) &&
        s > this.minStep &&
        s >= (this.cand?.[0] ?? -1)
      ) {
        const u = io.extractStepUsage(row)
        if (u) this.cand = [s, u]
      }
    }
    if (r.snapshotStepIndices) {
      this.floor = -1
      if (!this.cand)
        ((this.latest = this.pub = undefined), (this.latestStep = -1))
    }
    const x = this.cand
    if (!x || x[0] < this.floor) return
    ;[this.latestStep, this.latest] = x
    if (!io.sameJson(this.pub, x[1]) && this.publish(x[1]) !== false)
      this.pub = x[1]
  }
}

export type ForegroundWatcher = {
  poll: () => Promise<void>
  stop: () => void
  drain: () => Promise<void>
  usage: ModelUsageObserver
  seenCheckpoints: Set<number>
}

export function watchForegroundTranscript(o: {
  root: string
  nativeId: string
  sessionId: string
  minStepIndex: number
  pollIntervalMs?: number
  reader?: io.TranscriptReader
  isCurrent: () => boolean
  onUsage: (u: StepUsage) => boolean | void
  onItem: (item: ProviderTimelineItem, ts?: string) => void
  onStep?: (step: number, confirmed?: boolean) => void
}): ForegroundWatcher {
  const reader = o.reader ?? new io.TranscriptReader()
  const usage = new ModelUsageObserver(o.minStepIndex, (u) =>
    o.isCurrent() ? o.onUsage(u) : false,
  )
  const seen = new Set<number>()
  let stopped = false
  let inflight: Promise<void> | undefined
  const poll = () =>
    (inflight ??= (async () => {
      const r = await reader.read(o.root, o.nativeId).catch(() => undefined)
      if (!r || !o.isCurrent()) return
      const snap = r.snapshotStepIndices
      if (snap) for (const s of seen) if (!snap.has(s)) seen.delete(s)
      const rows = r.rows.filter((x) => Number(x.step_index) > o.minStepIndex)
      let max = -1
      for (const s of snap ?? r.rows.map((x) => Number(x.step_index)))
        if (Number.isInteger(s) && s > max) max = s
      if (max >= 0) o.onStep?.(max, !!snap)
      usage.observe({ ...r, rows })
      for (const row of rows) {
        const s = Number(row.step_index)
        const cp = seen.has(s) ? undefined : io.checkpointItem(o.sessionId, row)
        if (cp) (seen.add(s), o.onItem(cp, tsOf(row)))
      }
    })().finally(() => (inflight = undefined)))
  const timer = setInterval(
    () => !stopped && void poll(),
    o.pollIntervalMs ?? 200,
  ).unref()
  void poll()
  const stop = () => ((stopped = true), clearInterval(timer))
  const drain = async () => (stop(), await inflight, await poll())
  return { poll, usage, seenCheckpoints: seen, stop, drain }
}

const selectWakeups = (ib: Inbox, pid?: string): TaggedWakeup[] =>
  !pid
    ? []
    : ib.messages
        .filter(
          (m): m is TaggedWakeup =>
            m.sender === pid &&
            io.isWakeupMessage(m) &&
            m.tool?.conversationId === pid &&
            m.tool.stepIndex !== undefined,
        )
        .sort((a, b) => a.tool.stepIndex - b.tool.stepIndex)

const reWokenStep = (
  tag: TaggedWakeup[],
  st: readonly number[],
  b: number,
  init: number,
) => {
  if (b < 0 || init > b) return -2
  const n = Math.min(tag.length, st.length)
  const k = tag.slice(0, n).filter((m) => m.tool.stepIndex > b).length
  return k ? st[n - k] : -1
}

export function resolveChildTurnState(
  parent: BrainNode,
  pMin: number,
  sub: Sub | undefined,
  child: BrainNode,
  ib: Inbox,
) {
  const f = child.currentTurnFloor()
  if (!sub || sub.spawnStepIndex > pMin)
    return {
      status: 'active' as const,
      minStepIndex: f,
      awaitingTurnWakeup: false,
    }
  const tag = selectWakeups(ib, parent.nativeId)
  if (!tag.some((m) => m.tool.stepIndex > pMin))
    return { status: 'pending' as const }
  const st = child.wakeupStepsFrom(parent.nativeId)
  const start = reWokenStep(tag, st, pMin, sub.spawnStepIndex)
  if (start < 0) return { status: 'pending' as const }
  return {
    status: 'active' as const,
    minStepIndex: Math.max(f, start - 1),
    awaitingTurnWakeup: st.length < tag.length,
  }
}

export async function readTurnBoundaryBefore(
  root: string,
  id: string,
  before: number,
  visiting = new Set<string>(),
): Promise<{ boundary: number; ready: boolean }> {
  if (!c.sessionIdPattern.test(id) || visiting.has(id))
    return { boundary: -1, ready: true }
  visiting.add(id)
  try {
    const [ib, rows] = await Promise.all([
      io.readInboxState(root, id),
      io.readTranscriptRows(root, id),
    ])
    if (!rows.length) return { boundary: -1, ready: false }
    const init = spawnTool(ib)
    const gid = init?.conversationId
    const node = new BrainNode(id, id, { allowInitialSpawnPrompt: !!init })
    for (const r of rows) {
      const s = Number(r.step_index)
      if (Number.isInteger(s) && s < before) node.ingest(r)
    }
    let boundary = node.turnStartStep
    const tag = selectWakeups(ib, gid)
    const st = gid ? node.wakeupStepsFrom(gid) : []
    if (!gid || init?.stepIndex === undefined || !tag.length || !st.length)
      return { boundary, ready: true }
    const step = tag[Math.min(tag.length, st.length) - 1].tool.stepIndex
    const g = await readTurnBoundaryBefore(root, gid, step, visiting)
    const start = reWokenStep(tag, st, g.boundary, init.stepIndex)
    if (start >= 0) boundary = Math.max(boundary, start)
    return { boundary, ready: g.ready }
  } finally {
    visiting.delete(id)
  }
}

type EvalRes = {
  settled: boolean
  error?: string
  stalled?: boolean
  hasKids?: boolean
}
type EvalCtx = {
  root: string
  retryMs: number
  probe?: boolean
  daemons?: boolean
  visiting?: Set<string>
  epoch?: RuntimeEpoch
}

async function evalKids(
  parent: BrainNode,
  ib: Inbox,
  subs: readonly Sub[],
  o: EvalCtx,
  min = parent.currentTurnFloor(),
): Promise<EvalRes> {
  const ids = parent.activeChildIds(subs, min, o.epoch?.ignoredSubagentIds)
  const vis = o.visiting ?? new Set([parent.nativeId])
  const co: EvalCtx = { ...o, visiting: vis, epoch: undefined }
  let settled = true
  for (const cid of ids) {
    let ch = o.probe ? new BrainNode(cid) : parent.children.get(cid)
    if (!ch) parent.children.set(cid, (ch = new BrainNode(cid)))
    const sub = subs.find((s) => s.conversationId === cid)
    const res = await evalNode(cid, ch, co, { parent, pMin: min, sub })
    if (res.error) return res
    if (o.probe && !res.settled) return { settled: false }
    const unread = ib.unconsumedHighPriority.some((m) => m.sender === cid)
    if (
      !res.settled ||
      unread ||
      parent.consumedMessages < ib.consumedNonUserCount
    )
      settled = false
  }
  return { settled, hasKids: ids.length > 0 }
}

async function evalNode(
  id: string,
  node: BrainNode,
  o: EvalCtx,
  ctx?: { parent: BrainNode; pMin: number; sub?: Sub },
): Promise<EvalRes> {
  const vis = o.visiting ?? new Set<string>()
  if (!c.sessionIdPattern.test(id) || vis.has(id)) return { settled: true }
  vis.add(id)
  try {
    const r = await node.pollTranscript(o.root, { retryEmptyReset: o.probe })
    const ep = ctx ? undefined : o.epoch
    const epStep = ep && ep.afterStepIndex >= 0 ? ep.afterStepIndex : -1
    if (epStep >= 0)
      ((node.turnStartStep = epStep), (node.promptPhase = 'foreground_idle'))
    if (!r.missing)
      for (const row of r.rows) {
        if (epStep >= 0 && Number(row.step_index) <= epStep) continue
        if (o.probe && io.isRestartNotice(row)) node.resetPhase()
        node.ingest(row, r.observedAt)
        subIgnored(node, row, r.inbox, ep)
      }
    const ib = adjustInbox(r.inbox, ep)
    const fail = (m: number, err?: string) =>
      err
        ? {
            settled: false,
            error: `Subagent ${id} failed: ${err}`,
            stalled: node.retryPending(m),
          }
        : undefined
    const busy =
      (ctx && !r.rows.length) ||
      ib.unconsumedHighPriority.length > 0 ||
      node.hasBackground() ||
      (o.daemons && node.hasDaemons())
    if (o.probe && busy) return { settled: false }
    const turn = ctx
      ? resolveChildTurnState(ctx.parent, ctx.pMin, ctx.sub, node, ib)
      : null
    if ((ctx && r.missing) || turn?.status === 'pending') {
      const m = turn?.status === 'active' ? turn.minStepIndex : -1
      const e =
        !o.probe && r.missing && m >= 0 ? node.failure(o.retryMs, m) : undefined
      return fail(m, e) ?? { settled: false }
    }
    const min = turn ? turn.minStepIndex : node.currentTurnFloor()
    const retry = node.retryPending(min)
    const wait =
      !retry && (!!turn?.awaitingTurnWakeup || node.hasUnprocessedMessages(ib))
    const err = node.failure(o.retryMs, min)
    let settled = true
    if (!o.probe) {
      const f = fail(min, wait ? undefined : err)
      if (f) return f
      if (wait || !node.isSettled(ib, min)) settled = false
    } else if (!err) {
      const active = ctx
        ? retry || wait || !node.isSettled(ib, min)
        : retry ||
          (node.foregroundIdleReached && node.hasUnprocessedMessages(ib)) ||
          node.isWokenActive()
      if (active) return { settled: false }
    }
    const nested = await evalKids(
      node,
      ib,
      r.subagents,
      { ...o, visiting: vis },
      min,
    )
    return nested.error ? nested : { settled: settled && nested.settled }
  } finally {
    vis.delete(id)
  }
}

export async function hasActiveBackgroundWork(
  root: string,
  id: string,
  o: {
    includeDaemons?: boolean
    retryTimeoutMs?: number
    runtimeEpoch?: RuntimeEpoch
  } = {},
) {
  const retryMs = o.retryTimeoutMs ?? io.RETRY_IDLE_TIMEOUT_MS
  const ctx: EvalCtx = {
    root,
    retryMs,
    probe: true,
    daemons: o.includeDaemons,
    epoch: o.runtimeEpoch,
  }
  const n = new BrainNode(id, id, { allowInitialSpawnPrompt: false })
  return !(await evalNode(id, n, ctx)).settled
}

const sleepAbortable = (ms: number, sig?: AbortSignal) =>
  sig?.aborted
    ? Promise.resolve()
    : new Promise<void>((res) => {
        const done = () => (
          clearTimeout(t),
          sig?.removeEventListener('abort', done),
          res()
        )
        const t = setTimeout(done, ms).unref()
        sig?.addEventListener('abort', done, { once: true })
      })

const aborted = (sig?: AbortSignal) => {
  if (!sig?.aborted) return false
  if (sig.reason instanceof Error && sig.reason.name !== 'AbortError')
    throw sig.reason
  return true
}

export interface SettleBrainOptions {
  signal?: AbortSignal
  minStepIndex?: number
  foregroundText?: string
  foregroundToolCallIds?: Iterable<string>
  hasPostRpcAcp?: () => boolean
  pollIntervalMs?: number
  acpToolCallIds?: Iterable<string>
  drainAcp?: () => Promise<void>
  toolSnapshot?: (callId: string) => Readonly<ToolCall> | undefined
  hasToolResult?: (callId: string) => boolean
  deniedToolCallIds?: ReadonlySet<string>
  shouldUpdateTool?: (item: ToolItem) => boolean
  onStep?: (step: number, confirmed?: boolean) => void
  onUsage?: (u: StepUsage, wokeUp: boolean) => boolean | void
  onSubagents?: (subs: readonly Sub[]) => void
  seenCheckpoints?: Set<number>
  mcpServerNames?: readonly string[]
  reader?: io.TranscriptReader
  runtimeEpoch?: RuntimeEpoch
  readHiddenError?: () => Promise<string | undefined>
  transcriptGraceMs?: number
  stallTimeoutMs?: number
  wokenStallTimeoutMs?: number
  retryTimeoutMs?: number
  isWaitingOnUser?: () => boolean
  takeQuestionAnswer?: (
    qs: NormalizedQuestion[],
    wokeUp: boolean,
    callId: string,
  ) => QAns | undefined
  isWakeupQuestionDeclined?: () => boolean
}

type SettleResult = {
  status: TurnSt
  stalled?: boolean
  error?: string
  lastStepUsage?: StepUsage
  wokeUp?: true
  wakeupUsage?: StepUsage
}
type OnItem = (
  item: ProviderTimelineItem,
  ts?: string,
  toolResult?: { rawOutput: unknown },
) => void

export async function settleBrainTurn(
  root: string,
  nativeId: string,
  sessionId: string,
  onItem: OnItem,
  o: SettleBrainOptions = {},
): Promise<SettleResult> {
  if (!c.sessionIdPattern.test(nativeId)) return { status: 'completed' }
  const pollMs = o.pollIntervalMs ?? 200
  const minStep = o.minStepIndex ?? -1
  const fgText = o.foregroundText ?? ''
  const fgTools = new Set(o.foregroundToolCallIds)
  const ep = o.runtimeEpoch
  const effMin = Math.max(minStep, ep?.afterStepIndex ?? -1)
  const stallMs = o.stallTimeoutMs ?? 120_000
  const wStallMs = o.wokenStallTimeoutMs ?? io.RETRY_IDLE_TIMEOUT_MS
  const retryMs = o.retryTimeoutMs ?? io.RETRY_IDLE_TIMEOUT_MS
  const waitUser = () => o.isWaitingOnUser?.() === true
  const declined = () => o.isWakeupQuestionDeclined?.() === true
  const ansByTool = new WeakMap<PendingTool, QAns>()
  const ansById = new Map<string, [NormalizedQuestion[], QAns]>()
  let lastCovered = false
  let postRpc = false
  const isWoke = () => postRpc || (node.wokeUp && !lastCovered)
  const answerFor = (qs: NormalizedQuestion[], t: PendingTool) => {
    const cid = t.verified ? t.callId : ''
    const hit = cid ? ansById.get(cid) : undefined
    if (hit && sameNormalizedQuestions(hit[0], qs)) return hit[1]
    const loc = ansByTool.get(t)
    const ok = loc && (!cid || !loc.callId || cid === loc.callId)
    const ans = ok ? loc : o.takeQuestionAnswer?.(qs, isWoke(), cid)
    if (ans) cid ? ansById.set(cid, [qs, ans]) : ansByTool.set(t, ans)
    return ans
  }
  const node = new BrainNode(nativeId, sessionId, {
    onQuestionSettled: answerFor,
    reader: o.reader,
    allowInitialSpawnPrompt: false,
    mcpServerNames: o.mcpServerNames,
    turnFloor: minStep,
  })
  const usageObs = new ModelUsageObserver(effMin, (u) =>
    o.onUsage?.(u, isWoke()),
  )
  const dedupe = new io.StepDedupe()
  const wakeUsage = new Map<number, StepUsage>()
  const startedAt = Date.now()
  let lastAct = startedAt
  let lastTick = startedAt
  let fp = ''
  let initial = true
  let anchored = false
  let lastStep = -1
  let lastHidden = 0
  let fgPos = 0
  const slots: [unknown, boolean, boolean][] = []
  const slotQ: number[] = []

  const recStep = (s: number, confirmed?: boolean) => {
    if (Number.isInteger(s) && s >= 0 && (confirmed || s > lastStep))
      ((lastStep = s), o.onStep?.(s, confirmed))
  }
  const emitCp = (r: Row, item?: ProviderTimelineItem) => {
    const s = Number(r.step_index)
    const cp = item ?? io.checkpointItem(sessionId, r)
    if (cp && !o.seenCheckpoints?.has(s))
      (o.seenCheckpoints?.add(s), onItem(cp, tsOf(r)))
  }
  const align = (rows: readonly Row[]) => {
    for (const r of rows)
      if (r.type === 'PLANNER_RESPONSE' && Array.isArray(r.tool_calls))
        for (const raw of r.tool_calls) {
          const t = c.record(raw)
          slotQ.push(slots.length)
          slots.push([t.args, false, typeof t.id === 'string' && !!t.id])
        }
      else if (r.type === 'GENERIC' && slotQ.length) {
        const i = slotQ.shift()!
        if (r.status === 'INVALID') slots[i][1] = true
      }
    const acp = [...(o.acpToolCallIds ?? [])]
    const ver = new Set<string>()
    let ai = 0
    const ids = slots.map(([args, bad, nat]) => {
      if (bad) return
      const id = acp[ai++]
      if (!id || nat) return id
      const sn = o.toolSnapshot?.(id)
      if (!sn || sn.rawInput == null || io.sameJson(args, sn.rawInput))
        return (ver.add(id), id)
    })
    node.bindToolCallIds(ids, ver)
  }
  const finish = (
    status: TurnSt,
    error?: string,
    stalled?: boolean,
  ): SettleResult => {
    let wakeupUsage: StepUsage | undefined
    for (const u of wakeUsage.values())
      wakeupUsage = mp.addStepUsage(wakeupUsage, u)
    return {
      status,
      ...(stalled && { stalled: true }),
      ...(error !== undefined && { error }),
      lastStepUsage: usageObs.latest,
      ...(isWoke() && { wokeUp: true as const }),
      ...(wakeupUsage && { wakeupUsage }),
    }
  }
  const stall = (limit: number) => {
    const message = `Stopped waiting for agy: transcript_full.jsonl was idle for ${Math.round(limit / 1000)}s without a final response.`
    onItem({
      type: 'error',
      id: `${sessionId}:step:${lastStep}:stalled`,
      message,
    })
    return finish('failed', message, true)
  }
  const emitTool = (item: ProviderTimelineItem, ts?: string, bg = false) => {
    if (item.type !== 'tool_call' || item.status === 'running' || !item.callId)
      return
    if (o.acpToolCallIds !== undefined && !node.isVerifiedItem(item)) return
    const cid = item.callId
    if (o.deniedToolCallIds?.has(cid)) {
      if (o.shouldUpdateTool?.(item))
        onItem({ ...item, status: 'canceled', error: null }, ts, {
          rawOutput: null,
        })
      return
    }
    const sn = o.toolSnapshot?.(cid)
    const hasRes = o.hasToolResult
      ? o.hasToolResult(cid)
      : !!sn && (sn.rawOutput != null || (sn.content?.length ?? 0) > 0)
    const ok =
      bg ||
      o.shouldUpdateTool?.(item) ||
      (sn ? !hasRes : item.detail.type !== 'sub_agent')
    if (ok) onItem(item, ts, { rawOutput: node.toolRawOutput(item) })
  }

  while (true) {
    if (aborted(o.signal)) return finish('canceled')
    await o.drainAcp?.()
    const wasWait = waitUser()
    let r: Awaited<ReturnType<BrainNode['pollTranscript']>>
    try {
      r = await node.pollTranscript(root, {
        onReset: () => {
          initial = true
          fgPos = slots.length = slotQ.length = 0
          lastCovered = postRpc = false
        },
        onSnapshot: (s) => {
          dedupe.prune(s)
          for (const k of wakeUsage.keys()) if (!s.has(k)) wakeUsage.delete(k)
          for (const k of o.seenCheckpoints ?? [])
            if (!s.has(k)) o.seenCheckpoints!.delete(k)
        },
      })
    } catch (e) {
      if (declined()) return finish('canceled')
      if (wasWait || waitUser()) {
        await sleepAbortable(pollMs, o.signal)
        continue
      }
      throw e
    }
    const ib = adjustInbox(r.inbox, ep)
    const subs = r.subagents
    o.onSubagents?.(subs)
    const nextFp = `${r.inbox.messages.length}:${r.inbox.readIds.size}:${subs.map((s) => `${s.conversationId}=${s.state}`).join(',')}`
    if (nextFp !== fp) ((fp = nextFp), (lastAct = Date.now()))
    const elig = r.rows.filter((x) => Number(x.step_index) > effMin)
    if (elig.length) lastAct = Date.now()

    let slice = elig
    if (initial) {
      const start = r.rows.findIndex(
        (x) => x.type === 'USER_INPUT' && Number(x.step_index) > effMin,
      )
      if (start < 0) {
        for (const x of elig) (emitCp(x), recStep(Number(x.step_index)))
        const grace = Date.now() - startedAt < (o.transcriptGraceMs ?? 0)
        const dirOk =
          !r.missing ||
          node.retryPending() ||
          (grace &&
            !!(
              await stat(join(root, nativeId)).catch(() => null)
            )?.isDirectory())
        if (!dirOk || (!anchored && !grace)) return { status: 'completed' }
        if (anchored && Date.now() - lastAct >= stallMs) {
          const h = await o.readHiddenError?.()
          return h ? finish('failed', h) : stall(stallMs)
        }
        await sleepAbortable(pollMs, o.signal)
        continue
      }
      initial = false
      anchored = true
      for (const x of r.rows.slice(0, start))
        if (Number(x.step_index) > (ep?.afterStepIndex ?? -1)) {
          node.consumedMessages += io.countRowMessages(x, false)
          subIgnored(node, x, r.inbox, ep)
        }
      slice = r.rows.slice(start)
    }
    align(slice)

    for (const row of slice) {
      const step = Number(row.step_index)
      const items = node.ingest(row, r.observedAt)
      subIgnored(node, row, r.inbox, ep)
      if (row.type === 'PLANNER_RESPONSE') {
        const txt = typeof row.content === 'string' ? row.content : ''
        const ti = txt ? fgText.indexOf(txt, fgPos) : -1
        const hasT = Array.isArray(row.tool_calls) && row.tool_calls.length > 0
        const tools = items.filter((i) => i.type === 'tool_call')
        const tOk =
          !hasT ||
          (tools.length > 0 && tools.every((i) => fgTools.has(i.callId)))
        const eOk =
          !(typeof row.thinking === 'string' && row.thinking) &&
          lastCovered &&
          !o.hasPostRpcAcp?.()
        if (!node.wokeUp || (hasT || txt ? tOk && (!txt || ti >= 0) : eOk)) {
          if (ti >= 0) fgPos = ti + txt.length
          if (node.wokeUp) lastCovered = true
          wakeUsage.delete(step)
        } else {
          lastCovered = false
          postRpc = true
          const u = row.status === 'DONE' ? io.extractStepUsage(row) : undefined
          u ? wakeUsage.set(step, u) : wakeUsage.delete(step)
        }
      }
      recStep(step)
      if (!dedupe.fresh(row)) continue
      const ts = tsOf(row)
      for (const it of items)
        if (it.type === 'compaction') emitCp(row, it)
        else if (it.type === 'tool_call')
          emitTool(it, ts, row.type === 'SYSTEM_MESSAGE')
        else if (it.type === 'error') onItem(it, ts)
    }
    usageObs.observe({ ...r, rows: elig })
    if (aborted(o.signal)) return finish('canceled')
    if (r.snapshotStepIndices)
      recStep(Math.max(-1, ...r.snapshotStepIndices), true)
    if (declined()) return finish('canceled')

    const err = node.failure(retryMs)
    if (err) {
      const to = node.retryPending()
      const h = to ? await o.readHiddenError?.() : undefined
      return finish('failed', h ?? err, !h && to)
    }
    node.settleAbortedDenial(o.deniedToolCallIds)
    while (o.takeQuestionAnswer) {
      const q = node.consumePendingQuestion(answerFor)
      if (!q) break
      if (node.wokeUp) (node.markQuestionAnswered(), (lastAct = Date.now()))
      else {
        const { tool, answer: a } = q
        const st = a.declined ? 'canceled' : 'completed'
        emitTool(node.completePendingQuestion(tool, a.answerText, st))
        node.questionSettled = true
      }
    }
    const cs = await evalKids(node, ib, subs, { root, retryMs, epoch: ep })
    if (cs.error) return finish('failed', cs.error, cs.stalled)
    const done =
      cs.settled &&
      node.isSettled(ib) &&
      !node.hasPendingQuestion() &&
      !waitUser()
    if (done) {
      await o.drainAcp?.()
      if (o.signal?.aborted || waitUser() || declined()) continue
      const lat = cs.hasKids
        ? adjustInbox(await io.readInboxState(root, nativeId), ep)
        : undefined
      if (lat && node.hasUnprocessedMessages(lat)) continue
      return finish('completed')
    }
    const now = Date.now()
    if (now - lastTick > pollMs + 10_000) lastAct = now
    lastTick = now
    const track = node.hasBackground() || !cs.settled || waitUser()
    const lim = node.isWokenWorking() ? wStallMs : stallMs
    const exp = !track && !node.retryPending() && now - lastAct >= lim
    const chkHide =
      o.readHiddenError &&
      !track &&
      (!node.hasPendingQuestion() || exp) &&
      (exp || now - lastHidden >= 1000)
    if (chkHide) {
      lastHidden = now
      const h = await o.readHiddenError!()
      if (h) {
        const latest = await io
          .readLastStepIndex(root, nativeId)
          .catch(() => -1)
        if (latest > lastStep) continue
        return finish('failed', h)
      }
    }
    if (track || node.retryPending()) lastAct = now
    else if (exp) return stall(lim)
    await sleepAbortable(pollMs, o.signal)
  }
}

export type BrainWatchHandle = (() => void) & {
  cancel: () => Promise<void>
  resume: () => void
  flush: () => Promise<void>
  forceCancel: () => void
  isRunning: () => boolean
  isStopped: () => boolean
  ready: Promise<void>
}

const START_TYPES = new Set(
  'USER_INPUT SYSTEM_MESSAGE PLANNER_RESPONSE'.split(' '),
)

export function watchBrain(
  root: string,
  nativeId: string,
  sessionId: string,
  emit: (event: ProviderEvent) => void,
  pollMs = 1000,
  isParentActive?: () => boolean,
  onSubagents?: (subs: readonly Sub[]) => void,
  retryMs = io.RETRY_IDLE_TIMEOUT_MS,
  mcpNames: readonly string[] = [],
  reader?: io.TranscriptReader,
): BrainWatchHandle {
  if (!c.sessionIdPattern.test(nativeId))
    throw new Error('Invalid Brain session ID')
  const timeline = new mp.Timeline(sessionId, mcpNames)
  const node = new BrainNode(nativeId, sessionId, {
    mcpServerNames: mcpNames,
    reader,
  })
  const dedupe = new io.StepDedupe()
  let stopped = false
  let inflight: Promise<void> | undefined
  let cancelling: Promise<void> | undefined
  let warned = false
  let running = true
  let resumed = false
  let started = false
  let seq = 1
  let lastStep = -1
  let timer: ReturnType<typeof setInterval> | undefined

  const tid = () => `${sessionId}:turn:${seq}`
  const emitItem = (item: ProviderTimelineItem, timestamp?: string) =>
    emit({
      type: 'timeline.item',
      sessionId,
      item,
      ...(timestamp && { timestamp }),
    })
  const emitTurn = (state: 'started' | TurnSt, error?: string) =>
    emit({
      type: 'session.turn',
      sessionId,
      turnId: tid(),
      state,
      ...(state === 'failed' && error && { error: { message: error } }),
    })
  const usage = new ModelUsageObserver(-1, (u) =>
    stopped
      ? false
      : void emit({
          type: 'session.usage',
          sessionId,
          turnId: running ? tid() : undefined,
          usage: { contextWindowUsedTokens: mp.stepContextTokens(u) },
        }),
  )
  const startTurn = () => {
    if (running && !started && !stopped) ((started = true), emitTurn('started'))
  }
  const finishTurn = (state: TurnSt, error?: string) => {
    if (!running || stopped || (cancelling && state !== 'canceled')) return
    startTurn()
    running = resumed = false
    for (const item of timeline.terminalize(state, error)) emitItem(item)
    emitTurn(state, error)
  }
  const poll = () =>
    stopped
      ? Promise.resolve()
      : (inflight ??= pollOnce().finally(() => (inflight = undefined)))

  async function pollOnce() {
    try {
      const r = await node.pollTranscript(root, {
        onSnapshot: (s) => dedupe.prune(s),
      })
      onSubagents?.(r.subagents)
      if (r.missing) {
        const err = node.retryPending() ? node.failure(retryMs) : undefined
        if (err) finishTurn('failed', err)
        else if (!node.retryPending() && isParentActive?.() === false)
          finishTurn('completed')
        return
      }
      for (const row of r.rows) {
        if (stopped) return
        const s = Number(row.step_index)
        const replayed = !dedupe.fresh(row)
        if (Number.isInteger(s) && s > lastStep) lastStep = s
        const items = node.ingest(row, r.observedAt)
        if (replayed) continue
        if (
          !running &&
          !io.isRestartNotice(row) &&
          START_TYPES.has(String(row.type))
        ) {
          if (Number.isInteger(s)) node.advanceTurnFloor(s - 1)
          running = started = true
          resumed = false
          seq++
          emitTurn('started')
        } else if (running && items.length) startTurn()
        const ts = tsOf(row)
        for (const item of items) (timeline.track(item), emitItem(item, ts))
      }
      usage.observe(r)
      const init = spawnTool(r.inbox)
      const pid = init?.conversationId
      const tag = selectWakeups(r.inbox, pid)
      const wSteps = pid ? node.wakeupStepsFrom(pid) : []
      const pActive = isParentActive?.() !== false
      if (pid && init?.stepIndex !== undefined && tag.length) {
        const step = tag.at(-1)!.tool.stepIndex
        const res = await readTurnBoundaryBefore(root, pid, step)
        if (!res.ready && pActive) return
        if (res.ready) {
          const st = reWokenStep(tag, wSteps, res.boundary, init.stepIndex)
          if (st >= 0) node.advanceTurnFloor(st - 1)
          else if (st === -1 && pActive && tag.length > wSteps.length) return
        }
      }
      const cs = await evalKids(node, r.inbox, r.subagents, { root, retryMs })
      if (cs.error) finishTurn('failed', cs.error)
      const waitTag = tag.length > wSteps.length && pActive
      const canFinish =
        node.retryPending() ||
        (!waitTag && !node.hasUnprocessedMessages(r.inbox))
      if (running && canFinish) {
        const err = node.failure(retryMs)
        if (err) finishTurn('failed', err)
        else if (cs.settled && node.isSettled(r.inbox)) {
          const lat = cs.hasKids
            ? await io.readInboxState(root, nativeId)
            : r.inbox
          if (!node.hasUnprocessedMessages(lat)) finishTurn('completed')
        }
      }
    } catch (e) {
      if (warned || stopped) return
      warned = true
      const message = `Cannot read child transcript: ${c.formatErrorMessage(e)}`
      emitItem({ type: 'error', id: `${sessionId}:brain-error`, message })
    }
  }

  const startTimer = () => {
    clearInterval(timer)
    timer = setInterval(() => void poll(), pollMs).unref()
  }
  const stopNow = (cancel?: boolean) => {
    if (stopped) return
    clearInterval(timer)
    if (cancel) finishTurn('canceled')
    resumed = false
    stopped = true
  }
  const drain = async (forFlush?: boolean) => {
    await inflight?.catch(() => undefined)
    if (!forFlush || (!stopped && !cancelling))
      await poll().catch(() => undefined)
  }
  const ready = (startTimer(), poll())
  return Object.assign(() => stopNow(), {
    ready,
    isRunning: () => (running || resumed) && !stopped,
    isStopped: () => stopped,
    resume() {
      if (!stopped) return
      stopped = running = started = false
      cancelling = undefined
      resumed = true
      node.advanceTurnFloor(lastStep)
      startTimer()
      void poll()
    },
    flush: () => (stopped || cancelling ? Promise.resolve() : drain(true)),
    cancel: () =>
      stopped
        ? Promise.resolve()
        : (clearInterval(timer),
          (cancelling ??= drain().then(() => stopNow(true)))),
    forceCancel: () => stopNow(true),
  })
}
