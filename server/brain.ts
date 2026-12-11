import { stat } from 'node:fs/promises'
import { join } from 'node:path'
import type { ToolCall } from '@agentclientprotocol/sdk/unstable'
import type {
  ProviderEvent,
  ProviderTimelineItem,
} from '@getpaseo/plugin/server/provider'
import * as io from './brain-store.ts'
import type { Row } from './brain-store.ts'
import * as c from './common.ts'
import {
  addStepUsage,
  stepContextTokens,
  toolDetail,
  type StepUsage,
} from './mapping.ts'
import { toolDisplayName } from './permissions.ts'
import {
  normalizeAskQuestionInput,
  type NormalizedQuestion,
} from './questions.ts'

export type PendingTool = {
  id: string
  callId: string
  verified: boolean
  hasNativeId?: boolean
  slot: number
  name: string
  args: Record<string, unknown>
  rawInput: unknown
  stepIndex: number
  isQuestion?: boolean
  questions?: NormalizedQuestion[]
  questionConsumed?: boolean
  questionCompleted?: boolean
}
type ToolItem = Extract<ProviderTimelineItem, { type: 'tool_call' }>
type Sub = io.SubagentRecord
type Inbox = io.InboxState
type Task = { p: PendingTool; daemon: boolean; cron: boolean; rem: number }
type QCb = (q: NormalizedQuestion[], t: PendingTool) => void
type QAns = { answerText: string | null; declined: boolean; callId?: string }
type TurnSt = 'completed' | 'failed' | 'canceled'
type Phase = 'foreground' | 'foreground_active' | 'foreground_idle' | 'woken'
type ToolSlot = [args: unknown, invalid: boolean, native: boolean, step: number]
type NodeOpts = {
  mcpServerNames?: readonly string[]
  onQuestionSettled?: QCb
  reader?: io.TranscriptReader
  allowInitialSpawnPrompt?: boolean
  turnFloor?: number
}
type TaggedWakeup = Inbox['messages'][number] & {
  tool: { conversationId: string; stepIndex: number; name?: string }
}
export type RuntimeEpoch = {
  afterStepIndex: number
  ignoredMessageIds: ReadonlySet<string>
  ignoredUnreadMessages: ReadonlyMap<
    string,
    { sender: string; content: string }
  >
  ignoredSubagentIds: ReadonlySet<string>
}

const bgRe = /Tool is running as a background task with task id:\s*(\S+)/
const sysTaskRe =
  /\bsender=(\S+)[^\n]*\scontent=Task id "([^"]+)" (finished|was canceled|failed) with result:\n([\s\S]*?)(?:\nLog: file:\/\/\S+)?(?=\n(?:\d+\.\s+)?\[Message\]\s+|\s*<\/SYSTEM_MESSAGE>|\s*$)/g
const spawnRe =
  /\bcontent=([\s\S]*?)(?=\n(?:\d+\.\s+)?\[Message\]\s+|\s*<\/SYSTEM_MESSAGE>|\s*$)/
const runSt = new Set(['RUNNING', 'WAITING'])
const cancelSt = new Set(['CANCELED', 'INTERRUPTED'])
const knownGen = new Set(
  'DONE RUNNING WAITING ERROR CANCELED INTERRUPTED'.split(' '),
)
const START_TYPES = new Set(
  'USER_INPUT SYSTEM_MESSAGE PLANNER_RESPONSE'.split(' '),
)
const genSt = (s: string): TurnSt =>
  s === 'ERROR' ? 'failed' : cancelSt.has(s) ? 'canceled' : 'completed'
const taskOut = (s: string): TurnSt =>
  s === 'failed' ? 'failed' : s === 'was canceled' ? 'canceled' : 'completed'
const isTool = c.isNativeToolName
const tsOf = (r: Row) =>
  typeof r.created_at === 'string' ? r.created_at : undefined
const maxStep = (xs: Iterable<number>) => {
  let m = -1
  for (const x of xs) if (Number.isInteger(x) && x > m) m = x
  return m
}
const EMPTY_READ = {
  rows: [] as Row[],
  reset: false,
  snapshotStepIndices: undefined as Set<number> | undefined,
  mtimeMs: undefined as number | undefined,
  missing: true,
}

export class BrainNode {
  readonly sessionId: string
  readonly nativeId: string
  readonly reader: io.TranscriptReader
  readonly children = new Map<string, BrainNode>()
  lastBackgroundAnchor?: { item: ProviderTimelineItem; verified: boolean }
  consumedMessages = 0
  turnStartStep = -1
  turnFloor = -1
  promptPhase: Phase = 'foreground'
  wokeUp = false
  questionSettled = false
  abortedByDenial = false
  answeredQuestionStep = -1
  initialReadDone = false
  lastStep?: Row

  private pending: PendingTool[] = []
  private rawOutputs = new WeakMap<ProviderTimelineItem, unknown>()
  private verifiedIds = new Set<string>()
  private verifiedItems = new WeakSet<ProviderTimelineItem>()
  private tasks = new Map<string, Task>()
  private touches: [string, number][] = []
  private wakeups = new Map<number, string>()
  private stepCallIds = new Map<number, string>()
  private subs: readonly Sub[] = []
  private acpIds: readonly (string | undefined)[] = []
  private initStep: number
  private slotIndex = 0
  private lastErrorCallId?: string
  private retry?: [number, number, string]
  private retrySeen = new Map<number, [string, number]>()
  private highestRetryStep = -1
  private termErr?: [number, string]
  private wakeupsBySender = new Map<string, number[]>()
  private readonly mcpNames: readonly string[]
  private readonly allowSpawn: boolean
  private readonly onQGeneric?: QCb

  constructor(nativeId: string, sid = nativeId, o: NodeOpts = {}) {
    this.nativeId = nativeId
    this.sessionId = sid
    this.allowSpawn = o.allowInitialSpawnPrompt ?? true
    this.initStep = this.allowSpawn ? 0 : -1
    this.mcpNames = o.mcpServerNames ?? []
    this.onQGeneric = o.onQuestionSettled
    this.reader = o.reader ?? new io.TranscriptReader()
    this.turnFloor = o.turnFloor ?? -1
  }

  reset(inbox: Inbox, subs: readonly Sub[]) {
    this.pending = []
    this.touches = []
    for (const m of [this.tasks, this.wakeups, this.wakeupsBySender]) m.clear()
    this.rawOutputs = new WeakMap()
    this.verifiedItems = new WeakSet()
    this.lastBackgroundAnchor = this.lastErrorCallId = this.lastStep = undefined
    this.initStep = this.allowSpawn ? 0 : -1
    this.slotIndex = this.consumedMessages = 0
    this.turnStartStep = -1
    this.syncMetadata(inbox, subs)
    this.resetPhase()
  }
  resetPhase() {
    this.retry = this.termErr = undefined
    this.highestRetryStep = this.answeredQuestionStep = -1
    this.promptPhase = 'foreground'
    this.wokeUp = this.questionSettled = this.abortedByDenial = false
  }
  advanceTurnFloor(floor: number) {
    if (floor > this.turnFloor) this.turnFloor = floor
  }
  currentTurnFloor = () => Math.max(this.turnFloor, this.turnStartStep)
  get foregroundIdleReached() {
    const p = this.promptPhase
    return p === 'foreground_idle' || p === 'woken'
  }
  wakeupStepsFrom = (s: string): readonly number[] =>
    this.wakeupsBySender.get(s) ?? []
  toolRawOutput = (i: ProviderTimelineItem) => this.rawOutputs.get(i)
  isVerifiedItem = (i: ProviderTimelineItem) => this.verifiedItems.has(i)
  hasPending = () => this.pending.some((p) => !p.isQuestion)
  hasBackground = () => [...this.tasks.values()].some((t) => !t.daemon)
  hasDaemons = () => [...this.tasks.values()].some((t) => t.daemon)
  hasPendingQuestion = () =>
    this.pending.some((p) => !!p.isQuestion && !p.questionConsumed)
  retryPending = (min = this.currentTurnFloor()) =>
    !!this.retry && this.retry[0] > min
  hasUnprocessedMessages = (ib: Inbox) =>
    ib.unconsumedHighPriority.length > 0 ||
    this.consumedMessages < ib.consumedNonUserCount

  private setToolId(p: PendingTool, id: string, ver: boolean, nat?: boolean) {
    p.callId = id
    p.id = `${this.sessionId}:tool:${id}`
    p.verified = ver
    if (nat) p.hasNativeId = true
  }
  bindToolCallIds(
    ids: readonly (string | undefined)[],
    ver?: ReadonlySet<string>,
  ) {
    this.acpIds = ids
    this.verifiedIds = new Set(ver)
    for (const p of this.pending) {
      const id = !p.hasNativeId ? ids[p.slot] : undefined
      if (id) this.setToolId(p, id, this.verifiedIds.has(id))
    }
  }
  syncMetadata(inbox: Inbox, subs: readonly Sub[]) {
    this.stepCallIds = new Map(inbox.stepCallIds)
    this.subs = subs
    for (const s of subs)
      if (s.spawnCallId) this.stepCallIds.set(s.spawnStepIndex, s.spawnCallId)
  }
  consumePendingQuestion<T>(
    take: (q: NormalizedQuestion[], t: PendingTool) => T | undefined,
  ) {
    const next = this.pending.find((p) => !p.questionConsumed)
    const answer = next?.questions ? take(next.questions, next) : undefined
    if (answer === undefined || !next) return
    next.questionConsumed = true
    return { tool: next, answer }
  }
  completePendingQuestion(
    p: PendingTool,
    out: unknown,
    st: TurnSt = 'completed',
  ) {
    p.questionCompleted = true
    return this.makeTool(p, st, out, typeof out === 'string' ? out : '')
  }
  settleAbortedDenial(denied?: ReadonlySet<string>) {
    if (
      !denied?.size ||
      (this.promptPhase === 'woken' &&
        this.pending.some((p) => !denied.has(p.callId)))
    )
      return
    const errId = this.lastErrorCallId
    const errD =
      this.lastStep?.type === 'GENERIC' &&
      this.lastStep.status === 'ERROR' &&
      !!errId &&
      denied.has(errId)
    if (!errD && !this.pending.some((p) => denied.has(p.callId))) return
    this.pending = []
    this.abortedByDenial = true
    this.promptPhase = 'foreground_idle'
  }
  markQuestionAnswered() {
    this.questionSettled = false
    this.answeredQuestionStep = Number(this.lastStep?.step_index ?? -1)
  }
  pruneRetrySteps(steps: ReadonlySet<number>) {
    if (steps.size)
      for (const k of this.retrySeen.keys())
        if (!steps.has(k)) this.retrySeen.delete(k)
  }
  activeChildIds(
    subs: readonly Sub[],
    min: number,
    ignored?: ReadonlySet<string>,
  ) {
    const ids = new Set<string>()
    for (const [cid, s] of this.touches) if (s > min) ids.add(cid)
    for (const [s, cid] of this.wakeups) if (s > min) ids.add(cid)
    for (const p of this.pending) {
      const r = p.args.Recipient
      if (
        p.stepIndex > min &&
        isTool(p.name, 'send_message') &&
        typeof r === 'string' &&
        c.sessionIdPattern.test(r)
      )
        ids.add(r)
    }
    const out = new Set<string>()
    for (const { conversationId: cid, state, spawnStepIndex: sp } of subs)
      if (
        state === io.SUBAGENT_ALIVE &&
        ((sp > min && !ignored?.has(cid)) || ids.has(cid))
      )
        out.add(cid)
    return [...out]
  }

  private makeTool(
    p: PendingTool,
    status: 'running' | TurnSt,
    out: unknown = null,
    err = '',
  ): ProviderTimelineItem {
    const detail = toolDetail({
      title: p.name,
      rawInput: p.rawInput,
      rawOutput: out,
    })
    const send = isTool(p.name, 'send_message')
    if (
      status === 'completed' &&
      detail.type === 'sub_agent' &&
      detail.childSessionId &&
      (send || isTool(p.name, 'invoke_subagent'))
    ) {
      const cid = c.detachString(detail.childSessionId)
      this.touches.push([cid, p.stepIndex])
      if (send) this.wakeups.set(p.stepIndex, cid)
    }
    const name = toolDisplayName(
      { name: p.name, rawInput: p.rawInput },
      this.mcpNames,
    )
    const item = {
      type: 'tool_call',
      id: p.id,
      callId: p.callId,
      name,
      detail,
      status,
      error:
        status === 'failed'
          ? { message: err || 'Tool execution failed' }
          : null,
    } as ProviderTimelineItem
    if (status !== 'running') this.rawOutputs.set(item, out)
    if (p.verified) this.verifiedItems.add(item)
    return item
  }

  project(value: unknown): ProviderTimelineItem[] {
    const r = c.record(value)
    return Number.isInteger(Number(r.step_index)) ? this.ingest(r) : []
  }

  ingest(r: Row, observedAt?: number): ProviderTimelineItem[] {
    const step = Number(r.step_index),
      isInt = Number.isInteger(step),
      { type } = r,
      st = String(r.status),
      id = `${this.sessionId}:step:${step}`,
      text = typeof r.content === 'string' ? r.content : ''
    this.questionSettled = this.abortedByDenial = false
    this.lastBackgroundAnchor = undefined
    if (isInt && type !== 'SYSTEM_MESSAGE') this.initStep = -1
    if (type !== 'CHECKPOINT') this.lastStep = r
    if (type === 'USER_INPUT') {
      if (this.hasPendingQuestion()) this.promptPhase = 'foreground'
      else
        ((this.turnStartStep = step),
          (this.touches.length = 0),
          this.resetPhase())
      this.pending = []
      this.lastErrorCallId = undefined
      if (!isInt) return []
      const n = Array.isArray(r.media) ? r.media.length : 0
      const t = [text, ...Array(n).fill('[image]')].filter(Boolean).join('\n')
      return t ? [{ type: 'user_message', id, text: t }] : []
    }
    if (type === 'SYSTEM_MESSAGE') {
      this.lastErrorCallId = undefined
      if (io.isRestartNotice(r)) {
        this.turnStartStep = step
        this.retry = this.termErr = undefined
        this.pending = []
        this.tasks.clear()
        this.touches.length = 0
        this.initStep = -1
        return []
      }
      const senders = io.extractRowMessageSenders(r)
      let init = false
      const hasTask =
        this.tasks.size > 0 && new RegExp(sysTaskRe.source).test(text)
      if (isInt && step === this.initStep && !hasTask) {
        const i = senders.findIndex((s) => c.sessionIdPattern.test(s))
        if (i >= 0) (senders.splice(i, 1), (init = true), (this.initStep = -1))
        else this.initStep = senders.length ? -1 : step + 1
      } else if (isInt) this.initStep = -1
      if (this.promptPhase === 'foreground_idle') {
        if (senders.length) ((this.promptPhase = 'woken'), (this.wokeUp = true))
        else if (io.isPlanExecuteNotice(r) || this.hasPending())
          this.promptPhase = 'foreground_active'
      }
      this.consumedMessages += senders.length
      if (isInt)
        for (const s of senders) {
          const l = this.wakeupsBySender.get(s)
          l ? l.push(step) : this.wakeupsBySender.set(s, [step])
        }
      if (!isInt) return []
      const res = [...text.matchAll(sysTaskRe)]
      const done = new Set(res.flatMap((m) => [m[1], m[2]]))
      const out: ProviderTimelineItem[] = []
      for (const s of io.extractHeaderMessageSenders(text))
        for (const [tid, t] of this.tasks) {
          if (done.has(tid)) continue
          const sched = isTool(t.p.name, 'schedule')
          if (s === tid && (t.daemon || sched))
            t.rem <= 1 ? this.tasks.delete(tid) : t.rem--
          else if (s !== tid && !t.daemon && !t.cron && sched) {
            const cond = t.p.args.TimerCondition
            if (cond === 'any' || cond === s)
              (this.tasks.delete(tid), out.push(this.makeTool(t.p, 'canceled')))
          }
        }
      for (const [, sid, qid, outcome, body] of res) {
        const k = this.tasks.has(qid) ? qid : sid
        const t = this.tasks.get(k)
        if (t)
          (this.tasks.delete(k),
            out.push(this.makeTool(t.p, taskOut(outcome), body, body)))
      }
      if (out.length || (!init && res.length)) return out
      const prompt = init ? text.match(spawnRe)?.[1]?.trim() : undefined
      return prompt ? [{ type: 'user_message', id, text: prompt }] : []
    }
    if (type === 'CHECKPOINT') {
      if (!isInt) return []
      for (const p of this.pending) if (p.stepIndex >= step) p.stepIndex++
      const cp = io.checkpointItem(this.sessionId, r)
      return cp ? [cp] : []
    }
    if (type === 'ERROR_MESSAGE') {
      if (io.isRetryWarning(r)) {
        if (isInt && step > this.highestRetryStep) {
          const now = Date.now(),
            at = Number.isFinite(observedAt) ? Math.min(now, observedAt!) : now,
            err = io.stepErrorMessage(r),
            prev = this.retrySeen.get(step),
            ct = Date.parse(String(r.created_at ?? '')),
            since =
              prev?.[0] === err
                ? prev[1]
                : Number.isFinite(ct)
                  ? Math.min(ct, at)
                  : at
          this.retrySeen.set(step, [err, since])
          this.retry = [step, since, err]
          this.highestRetryStep = step
        }
        return []
      }
      this.retry = undefined
      this.termErr = [isInt ? step : -1, io.stepErrorMessage(r)]
      this.pending = []
      this.lastErrorCallId = undefined
      this.tasks.clear()
      this.touches.length = 0
      const message = io.stepErrorMessage(r, 'Subagent error')
      return isInt ? [{ type: 'error', id: `${id}:error`, message }] : []
    }
    if (type === 'GENERIC') {
      if (this.hasPending() && knownGen.has(st)) this.retry = undefined
      if (!isInt) return []
      let i = this.pending.findIndex((p) => p.stepIndex === step)
      if (i < 0) i = this.pending.findIndex((p) => !p.isQuestion)
      const p = this.pending.splice(i < 0 ? 0 : i, 1)[0]
      if (!p || p.questionCompleted) return []
      p.stepIndex = step
      const sid = !p.verified ? this.stepCallIds.get(step) : undefined
      if (sid) this.setToolId(p, sid, true, true)
      let items: ProviderTimelineItem[] = []
      if (runSt.has(st)) {
        const tid = text.match(bgRe)?.[1]
        if (tid) {
          const daemon = p.args.IsDaemon === true
          const ce = p.args.CronExpression
          const cron =
            isTool(p.name, 'schedule') && typeof ce === 'string' && !!ce.trim()
          const max = Number(p.args.MaxIterations)
          const lim = Number.isInteger(max) && max > 0 ? max : Infinity
          this.tasks.set(c.detachString(tid), {
            p,
            daemon,
            cron,
            rem: daemon || cron ? lim : 1,
          })
          this.lastBackgroundAnchor = {
            item: this.makeTool(p, 'running'),
            verified: p.verified,
          }
        }
      } else {
        if (p.isQuestion && p.questions && !p.questionConsumed)
          this.onQGeneric?.(p.questions, p)
        const gst = genSt(st)
        const kill =
          gst === 'completed' &&
          isTool(p.name, 'manage_task') &&
          p.args.Action === 'kill'
            ? p.args.TaskId
            : null
        if (typeof kill === 'string') this.tasks.delete(kill)
        const sub =
          this.subs.find((s) => s.spawnCallId === p.callId) ??
          this.subs.find((s) => s.spawnStepIndex === step)
        const out =
          isTool(p.name, 'invoke_subagent') &&
          sub &&
          !text.includes(sub.conversationId)
            ? { conversationId: sub.conversationId }
            : (r.content ?? r.error ?? null)
        this.lastErrorCallId = gst === 'failed' ? p.callId : undefined
        items = [this.makeTool(p, gst, out, text)]
      }
      if (this.promptPhase !== 'woken') {
        if (this.hasPending()) {
          if (this.promptPhase === 'foreground_idle')
            this.promptPhase = 'foreground_active'
        } else if (this.promptPhase !== 'foreground') {
          if (runSt.has(st)) {
            if (this.hasBackground()) this.promptPhase = 'foreground_idle'
          } else if (!cancelSt.has(st)) this.promptPhase = 'foreground_active'
        }
      }
      return items
    }
    if (type !== 'PLANNER_RESPONSE') return []
    const hasCalls = Array.isArray(r.tool_calls) && r.tool_calls.length > 0
    const complete = io.isCompletePlannerResponse(r)
    if (complete || hasCalls) this.retry = this.termErr = undefined
    const items = isInt
      ? this.pending.flatMap((p) =>
          p.questionCompleted ? [] : [this.makeTool(p, 'canceled')],
        )
      : []
    if (isInt) {
      this.pending = []
      this.lastErrorCallId = undefined
      if (typeof r.thinking === 'string' && r.thinking)
        items.push({ type: 'reasoning', id: `${id}:thought`, text: r.thinking })
      if (text) items.push({ type: 'assistant_message', id, text })
      if (hasCalls)
        (r.tool_calls as unknown[]).forEach((v, idx) => {
          const t = c.record(v),
            args = c.record(t.args),
            slot = this.slotIndex++,
            tid = typeof t.id === 'string' && t.id ? t.id : undefined,
            aid = this.acpIds[slot],
            callId = tid ?? aid ?? `tool-${step}-${idx}`,
            name = c.cleanToolName(String(t.name ?? 'Tool'))
          const p: PendingTool = {
            id: `${this.sessionId}:tool:${callId}`,
            callId,
            verified: Boolean(tid || (aid && this.verifiedIds.has(aid))),
            hasNativeId: Boolean(tid),
            slot,
            name,
            args,
            rawInput: t.args,
            stepIndex: step + idx + 1,
          }
          if (c.isAskQuestionName(name))
            ((p.isQuestion = true),
              (p.questions = normalizeAskQuestionInput(args)))
          this.pending.push(p)
          items.push(this.makeTool(p, 'running'))
        })
    }
    if (this.promptPhase !== 'woken')
      this.promptPhase =
        !this.hasPending() && complete ? 'foreground_idle' : 'foreground_active'
    return items
  }

  async pollTranscript(
    root: string,
    o: {
      retryEmptyReset?: boolean
      onReset?: () => void
      onSnapshot?: (s: ReadonlySet<number>) => void
    } = {},
  ) {
    const read = () =>
      this.reader.read(root, this.nativeId).then(
        (r) => ({ ...r, missing: false }),
        (e) => {
          if (c.isMissing(e)) return EMPTY_READ
          throw e
        },
      )
    const [inbox, subagents, first] = await Promise.all([
      io.readInboxState(root, this.nativeId),
      io.readSubagents(root, this.nativeId),
      read(),
    ])
    this.syncMetadata(inbox, subagents)
    const res =
      o.retryEmptyReset && first.reset && !first.rows.length
        ? { ...(await read()), reset: true }
        : first
    if (res.missing) return { inbox, subagents, ...res, observedAt: undefined }
    if (res.reset) (this.reset(inbox, subagents), o.onReset?.())
    if (res.snapshotStepIndices)
      (this.pruneRetrySteps(res.snapshotStepIndices),
        o.onSnapshot?.(res.snapshotStepIndices))
    const observedAt = this.initialReadDone ? undefined : res.mtimeMs
    if (res.rows.length) this.initialReadDone = true
    return { inbox, subagents, ...res, observedAt }
  }

  failure(timeoutMs = io.RETRY_IDLE_TIMEOUT_MS, min = this.currentTurnFloor()) {
    const r = this.retry
    if (r && r[0] > min && Date.now() - r[1] >= timeoutMs)
      return `${r[2]} No retry recovery was observed for ${Math.round(timeoutMs / 1000)}s; stopped waiting locally.`
    return this.termErr && this.termErr[0] > min ? this.termErr[1] : undefined
  }
  isWokenWorking = (inclPr = false) => {
    const ls = this.lastStep,
      t = ls?.type
    return (
      this.wokeUp &&
      !this.abortedByDenial &&
      (this.hasPending() ||
        (t === 'SYSTEM_MESSAGE' && !io.isRestartNotice(ls)) ||
        (t === 'GENERIC' && !cancelSt.has(String(ls?.status))) ||
        (inclPr && t === 'PLANNER_RESPONSE' && runSt.has(String(ls?.status))))
    )
  }
  isWokenActive = () => this.isWokenWorking(true)
  isSettled = (inbox: Inbox, min = this.currentTurnFloor()) =>
    !this.retryPending(min) &&
    !this.hasUnprocessedMessages(inbox) &&
    !this.hasPending() &&
    !this.hasBackground() &&
    Number(this.lastStep?.step_index ?? -1) >
      Math.max(min, this.answeredQuestionStep) &&
    (io.isCompletePlannerResponse(this.lastStep) ||
      this.questionSettled ||
      (this.promptPhase !== 'woken' && this.abortedByDenial))
}

export function bindAcpTools(
  node: BrainNode,
  rows: readonly Row[],
  acpIds: Iterable<string>,
  toolSnapshot?: (id: string) => Readonly<ToolCall> | undefined,
  o: {
    slots?: ToolSlot[]
    queue?: number[]
    replay?: boolean
    claimed?: ReadonlySet<string>
    stepCallIds?: ReadonlyMap<number, string>
  } = {},
) {
  const slots = o.slots ?? [],
    queue = o.queue ?? []
  let firstStep: number | undefined
  for (const raw of rows) {
    const r = c.record(raw),
      s = Number(r.step_index)
    if (firstStep === undefined && Number.isInteger(s)) firstStep = s
    if (r.type === 'PLANNER_RESPONSE' && Array.isArray(r.tool_calls))
      r.tool_calls.forEach((v, idx) => {
        const t = c.record(v)
        queue.push(slots.length)
        slots.push([
          t.args,
          false,
          typeof t.id === 'string' && !!t.id,
          s + idx + 1,
        ])
      })
    else if (r.type === 'GENERIC' && queue.length) {
      const i = queue.shift()!
      if (r.status === 'INVALID') slots[i][1] = true
    }
  }
  const all = [...acpIds],
    // ACP ids only exist for calls the agent actually issued, so an INVALID
    // slot never consumed one: size the replay tail window by valid slots, not
    // total slots, or every row after the first INVALID slot shifts by one.
    // `firstStep > 0` keeps step-0 spawn prompts from shifting the window.
    valid = slots.filter((s) => !s[1]).length,
    acp =
      o.replay && valid < all.length && (firstStep ?? 0) > 0
        ? all.slice(-valid)
        : all,
    ver = new Set<string>()
  let ai = 0
  const ids = slots.map(([args, invalid, native, step]) => {
    if (invalid) return
    const id = acp[ai++]
    if (!id || o.claimed?.has(id)) return
    if (native || o.stepCallIds?.has(step)) return id
    const sn = toolSnapshot?.(id)
    const matched = o.replay
      ? sn?.rawInput != null && io.sameJson(args, sn.rawInput)
      : !sn || sn.rawInput == null || io.sameJson(args, sn.rawInput)
    return matched ? (ver.add(id), id) : o.replay ? id : undefined
  })
  node.bindToolCallIds(ids, ver)
  return ids
}

const spawnTool = (ib: Inbox) =>
  ib.messages.find((m) => isTool(m.tool?.name ?? '', 'invoke_subagent'))?.tool
const adjustInbox = (ib: Inbox, ep?: RuntimeEpoch): Inbox => {
  if (!ep) return ib
  const ok = (m: io.BrainMessageRecord) => !ep.ignoredMessageIds.has(m.id)
  return {
    ...ib,
    unconsumedHighPriority: ib.unconsumedHighPriority.filter(ok),
    consumedNonUserCount: ib.messages.filter(
      (m) => io.isWakeupMessage(m) && ib.readIds.has(m.id) && ok(m),
    ).length,
  }
}
const subIgnored = (n: BrainNode, r: Row, ib: Inbox, ep?: RuntimeEpoch) => {
  if (!ep?.ignoredUnreadMessages.size || r.type !== 'SYSTEM_MESSAGE') return
  const txt = String(r.content ?? '')
  for (const [id, m] of ep.ignoredUnreadMessages)
    if (
      ib.readIds.has(id) &&
      txt.includes(`sender=${m.sender}`) &&
      (!m.content || txt.includes(`content=${m.content}`))
    )
      n.consumedMessages = Math.max(0, n.consumedMessages - 1)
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
  const ids = new Set(prev?.ignoredMessageIds),
    unread = new Map(prev?.ignoredUnreadMessages),
    igSubs = new Set(prev?.ignoredSubagentIds)
  for (const m of ib.messages) {
    if (!io.isWakeupMessage(m)) continue
    ids.add(m.id)
    if (!ib.readIds.has(m.id))
      unread.set(m.id, { sender: m.sender, content: m.content ?? '' })
  }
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
  return computeRuntimeEpoch(
    rows,
    ib,
    subs,
    Math.max(o?.minAfterStep ?? -1, tail),
    o?.previous,
  )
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
  const st = child.wakeupStepsFrom(parent.nativeId),
    start = reWokenStep(tag, st, pMin, sub.spawnStepIndex)
  return start < 0
    ? { status: 'pending' as const }
    : {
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
  const co: EvalCtx = {
    ...o,
    visiting: o.visiting ?? new Set([parent.nativeId]),
    epoch: undefined,
  }
  let settled = true
  for (const cid of ids) {
    let ch = o.probe ? new BrainNode(cid) : parent.children.get(cid)
    if (!ch) parent.children.set(cid, (ch = new BrainNode(cid)))
    const sub = subs.find((s) => s.conversationId === cid)
    const res = await evalNode(cid, ch, co, { parent, pMin: min, sub })
    if (res.error) return res
    if (o.probe && !res.settled) return { settled: false }
    if (
      !res.settled ||
      ib.unconsumedHighPriority.some((m) => m.sender === cid) ||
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
    const ep = ctx ? undefined : o.epoch,
      epStep = ep && ep.afterStepIndex >= 0 ? ep.afterStepIndex : -1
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
    const min = turn ? turn.minStepIndex : node.currentTurnFloor(),
      retry = node.retryPending(min),
      wait =
        !retry &&
        (!!turn?.awaitingTurnWakeup || node.hasUnprocessedMessages(ib)),
      err = node.failure(o.retryMs, min)
    let settled = true
    if (!o.probe) {
      const f = fail(min, wait ? undefined : err)
      if (f) return f
      if (wait || !node.isSettled(ib, min)) settled = false
    } else if (!err) {
      const act = ctx
        ? retry || wait || !node.isSettled(ib, min)
        : retry ||
          (node.foregroundIdleReached && node.hasUnprocessedMessages(ib)) ||
          node.isWokenActive()
      if (act) return { settled: false }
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
  const n = new BrainNode(id, id, { allowInitialSpawnPrompt: false })
  return !(
    await evalNode(id, n, {
      root,
      retryMs: o.retryTimeoutMs ?? io.RETRY_IDLE_TIMEOUT_MS,
      probe: true,
      daemons: o.includeDaemons,
      epoch: o.runtimeEpoch,
    })
  ).settled
}

const inboxCaughtUp = async (
  root: string,
  id: string,
  node: BrainNode,
  hasKids?: boolean,
  ep?: RuntimeEpoch,
) =>
  !hasKids ||
  !node.hasUnprocessedMessages(
    adjustInbox(await io.readInboxState(root, id), ep),
  )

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

type OnItem = (
  item: ProviderTimelineItem,
  ts?: string,
  toolResult?: { rawOutput: unknown },
) => void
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
    step?: number,
  ) => QAns | undefined
  isWakeupQuestionDeclined?: () => boolean
}
export type OpenBrainTurnOptions = SettleBrainOptions & {
  root: string
  nativeId: string
  sessionId: string
  onItem: OnItem
  isCurrent?: () => boolean
  autostart?: boolean
}
type SettleResult = {
  status: TurnSt
  stalled?: boolean
  error?: string
  lastStepUsage?: StepUsage
  wokeUp?: true
  wakeupUsage?: StepUsage
}
export type BrainTurnHandle = ReturnType<typeof openBrainTurn>

export function openBrainTurn(base: OpenBrainTurnOptions) {
  const { root, nativeId, sessionId, onItem } = base
  const minStep = base.minStepIndex ?? -1
  const baseEffMin = Math.max(minStep, base.runtimeEpoch?.afterStepIndex ?? -1)
  const reader = base.reader ?? new io.TranscriptReader()
  const seenCheckpoints = base.seenCheckpoints ?? new Set<number>()
  let stopped = false
  let settling = false
  let inflight: Promise<void> | undefined
  let staged:
    { rows: Row[]; at: (number | undefined)[]; snap?: Set<number> } | undefined
  let pubUsage = (u: StepUsage) =>
    base.isCurrent?.() === false ? false : base.onUsage?.(u, false)
  const usage = new ModelUsageObserver(baseEffMin, (u) => pubUsage(u))

  const poll = () =>
    (inflight ??= (async () => {
      if (settling) return
      const r = await reader.read(root, nativeId).catch(() => undefined)
      if (!r) return
      if (r.reset) staged = undefined
      const snap = r.snapshotStepIndices
      if (r.rows.length || snap) {
        staged ??= { rows: [], at: [] }
        if (r.rows.length) {
          const at = staged.rows.length ? Date.now() : r.mtimeMs
          for (const row of r.rows) (staged.rows.push(row), staged.at.push(at))
        }
        staged.snap = snap ?? (r.rows.length ? undefined : staged.snap)
      }
      if (snap)
        for (const s of seenCheckpoints)
          if (!snap.has(s)) seenCheckpoints.delete(s)
      if (settling || base.isCurrent?.() === false) return
      const rows = r.rows.filter((x) => Number(x.step_index) > baseEffMin)
      const max = maxStep(snap ?? r.rows.map((x) => Number(x.step_index)))
      if (max >= 0) base.onStep?.(max, !!snap)
      usage.observe({ ...r, rows })
      for (const row of rows) {
        const s = Number(row.step_index)
        const cp = seenCheckpoints.has(s)
          ? undefined
          : io.checkpointItem(sessionId, row)
        if (cp) (seenCheckpoints.add(s), onItem(cp, tsOf(row)))
      }
    })().finally(() => (inflight = undefined)))

  const timer =
    base.autostart === false
      ? undefined
      : setInterval(
          () => !stopped && void poll(),
          base.pollIntervalMs ?? 200,
        ).unref()
  if (base.autostart !== false) void poll()
  const stop = () => ((stopped = true), clearInterval(timer))
  const drain = async () => {
    stop()
    await inflight
    if (!settling) await poll()
  }

  async function settle(over: SettleBrainOptions = {}): Promise<SettleResult> {
    stop()
    await inflight?.catch(() => undefined)
    settling = true
    if (!c.sessionIdPattern.test(nativeId)) return { status: 'completed' }
    const s = { ...base, ...over }
    const min = s.minStepIndex ?? -1
    const pollMs = s.pollIntervalMs ?? 200
    const fgText = s.foregroundText ?? ''
    const fgTools = new Set(s.foregroundToolCallIds)
    const ep = s.runtimeEpoch
    const effMin = Math.max(min, ep?.afterStepIndex ?? -1)
    const stallMs = s.stallTimeoutMs ?? 120_000
    const wStallMs = s.wokenStallTimeoutMs ?? io.RETRY_IDLE_TIMEOUT_MS
    const retryMs = s.retryTimeoutMs ?? io.RETRY_IDLE_TIMEOUT_MS
    const seenCp = s.seenCheckpoints ?? seenCheckpoints
    const waitUser = () => s.isWaitingOnUser?.() === true
    const declined = () => s.isWakeupQuestionDeclined?.() === true
    let lastCovered = false
    let postRpc = false
    const isWoke = () => postRpc || (node.wokeUp && !lastCovered)
    const takeQ = (qs: NormalizedQuestion[], t: PendingTool) =>
      s.takeQuestionAnswer?.(
        qs,
        isWoke(),
        t.verified ? t.callId : '',
        t.stepIndex,
      )
    const node = new BrainNode(nativeId, sessionId, {
      onQuestionSettled: takeQ,
      reader: s.reader ?? reader,
      allowInitialSpawnPrompt: false,
      mcpServerNames: s.mcpServerNames,
      turnFloor: min,
    })
    pubUsage = (u) => s.onUsage?.(u, isWoke())
    const sUsage =
      effMin === baseEffMin
        ? usage
        : new ModelUsageObserver(effMin, (u) => pubUsage(u))
    const dedupe = new io.StepDedupe()
    const wakeUsage = new Map<number, StepUsage>()
    const startedAt = Date.now()
    const slots: ToolSlot[] = []
    const slotQ: number[] = []
    let lastAct = startedAt
    let lastTick = startedAt
    let fp = ''
    let initial = true
    let anchored = false
    let lastStep = -1
    let lastHidden = 0
    let fgPos = 0
    let handoff = staged
    staged = undefined

    const recStep = (step: number, confirmed?: boolean) => {
      if (Number.isInteger(step) && step >= 0 && (confirmed || step > lastStep))
        ((lastStep = step), s.onStep?.(step, confirmed))
    }
    const emitCp = (r: Row, item?: ProviderTimelineItem) => {
      const step = Number(r.step_index),
        cp = item ?? io.checkpointItem(sessionId, r)
      if (cp && !seenCp.has(step)) (seenCp.add(step), onItem(cp, tsOf(r)))
    }
    const finish = (
      status: TurnSt,
      error?: string,
      stalled?: boolean,
    ): SettleResult => {
      let wakeupUsage: StepUsage | undefined
      for (const u of wakeUsage.values())
        wakeupUsage = addStepUsage(wakeupUsage, u)
      return {
        status,
        ...(stalled && { stalled: true }),
        ...(error !== undefined && { error }),
        lastStepUsage: sUsage.latest,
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
      if (
        item.type !== 'tool_call' ||
        item.status === 'running' ||
        !item.callId
      )
        return
      if (s.acpToolCallIds !== undefined && !node.isVerifiedItem(item)) return
      const cid = item.callId
      if (s.deniedToolCallIds?.has(cid)) {
        if (s.shouldUpdateTool?.(item))
          onItem({ ...item, status: 'canceled', error: null }, ts, {
            rawOutput: null,
          })
        return
      }
      const sn = s.toolSnapshot?.(cid)
      const hasRes = s.hasToolResult
        ? s.hasToolResult(cid)
        : !!sn && (sn.rawOutput != null || (sn.content?.length ?? 0) > 0)
      if (
        bg ||
        s.shouldUpdateTool?.(item) ||
        (sn ? !hasRes : item.detail.type !== 'sub_agent')
      )
        onItem(item, ts, { rawOutput: node.toolRawOutput(item) })
    }

    while (true) {
      if (aborted(s.signal)) return finish('canceled')
      await s.drainAcp?.()
      const wasWait = waitUser()
      let r: Awaited<ReturnType<BrainNode['pollTranscript']>>
      try {
        r = await node.pollTranscript(root, {
          onReset: () => {
            initial = true
            fgPos = slots.length = slotQ.length = 0
            lastCovered = postRpc = false
          },
          onSnapshot: (snap) => {
            dedupe.prune(snap)
            for (const k of wakeUsage.keys())
              if (!snap.has(k)) wakeUsage.delete(k)
            for (const k of seenCp) if (!snap.has(k)) seenCp.delete(k)
          },
        })
      } catch (e) {
        if (declined()) return finish('canceled')
        if (wasWait || waitUser()) {
          await sleepAbortable(pollMs, s.signal)
          continue
        }
        throw e
      }
      let rows = r.rows,
        rowAt: (number | undefined)[] | undefined,
        obsAt = r.observedAt,
        hSnap: Set<number> | undefined
      if (handoff) {
        const h = handoff
        handoff = undefined
        if (!r.reset && !r.missing) {
          if (!r.rows.length) hSnap = h.snap
          if (hSnap) (node.pruneRetrySteps(hSnap), dedupe.prune(hSnap))
          if (h.rows.length) {
            rows = [...h.rows, ...r.rows]
            rowAt = h.at
            obsAt = undefined
            node.initialReadDone = true
          }
        }
      }
      const ib = adjustInbox(r.inbox, ep),
        subs = r.subagents
      s.onSubagents?.(subs)
      const nextFp = `${r.inbox.messages.length}:${r.inbox.readIds.size}:${subs.map((x) => `${x.conversationId}=${x.state}`).join(',')}`
      if (nextFp !== fp) ((fp = nextFp), (lastAct = Date.now()))
      const elig = rows.filter((x) => Number(x.step_index) > effMin)
      if (elig.length) lastAct = Date.now()

      let slice = elig,
        rowOff = 0
      if (initial) {
        const countPre = (list: readonly Row[]) => {
          for (const x of list)
            if (Number(x.step_index) > (ep?.afterStepIndex ?? -1)) {
              node.consumedMessages += io.countRowMessages(x, false)
              subIgnored(node, x, r.inbox, ep)
            }
        }
        const start = rows.findIndex(
          (x) => x.type === 'USER_INPUT' && Number(x.step_index) > effMin,
        )
        if (start < 0) {
          countPre(rows)
          for (const x of elig) (emitCp(x), recStep(Number(x.step_index)))
          const grace = Date.now() - startedAt < (s.transcriptGraceMs ?? 0)
          const dirOk =
            !r.missing ||
            node.retryPending() ||
            (grace &&
              !!(
                await stat(join(root, nativeId)).catch(() => null)
              )?.isDirectory())
          if (!dirOk || (!anchored && !grace)) return { status: 'completed' }
          if (anchored && Date.now() - lastAct >= stallMs) {
            const h = await s.readHiddenError?.()
            return h ? finish('failed', h) : stall(stallMs)
          }
          await sleepAbortable(pollMs, s.signal)
          continue
        }
        initial = false
        anchored = true
        countPre(rows.slice(0, start))
        slice = rows.slice(start)
        rowOff = start
      }
      bindAcpTools(node, slice, s.acpToolCallIds ?? [], s.toolSnapshot, {
        slots,
        queue: slotQ,
      })

      for (let i = 0; i < slice.length; i++) {
        const row = slice[i],
          step = Number(row.step_index),
          items = node.ingest(row, rowAt ? rowAt[rowOff + i] : obsAt)
        subIgnored(node, row, r.inbox, ep)
        if (row.type === 'PLANNER_RESPONSE') {
          const txt = typeof row.content === 'string' ? row.content : '',
            ti = txt ? fgText.indexOf(txt, fgPos) : -1,
            hasT = Array.isArray(row.tool_calls) && row.tool_calls.length > 0,
            tools = items.filter((i) => i.type === 'tool_call'),
            tOk =
              !hasT ||
              (tools.length > 0 && tools.every((i) => fgTools.has(i.callId))),
            eOk =
              !(typeof row.thinking === 'string' && row.thinking) &&
              lastCovered &&
              !s.hasPostRpcAcp?.()
          if (!node.wokeUp || (hasT || txt ? tOk && (!txt || ti >= 0) : eOk)) {
            if (ti >= 0) fgPos = ti + txt.length
            if (node.wokeUp) lastCovered = true
            wakeUsage.delete(step)
          } else {
            lastCovered = false
            postRpc = true
            const u =
              row.status === 'DONE' ? io.extractStepUsage(row) : undefined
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
      const snap = r.snapshotStepIndices ?? hSnap
      sUsage.observe({ ...r, rows: elig, snapshotStepIndices: snap })
      if (aborted(s.signal)) return finish('canceled')
      if (snap) recStep(maxStep(snap), true)
      if (declined()) return finish('canceled')

      const err = node.failure(retryMs)
      if (err) {
        const to = node.retryPending(),
          h = to ? await s.readHiddenError?.() : undefined
        return finish('failed', h ?? err, !h && to)
      }
      node.settleAbortedDenial(s.deniedToolCallIds)
      while (s.takeQuestionAnswer) {
        const q = node.consumePendingQuestion(takeQ)
        if (!q) break
        if (node.wokeUp) (node.markQuestionAnswered(), (lastAct = Date.now()))
        else {
          const st = q.answer.declined ? 'canceled' : 'completed'
          emitTool(
            node.completePendingQuestion(q.tool, q.answer.answerText, st),
          )
          node.questionSettled = true
        }
      }
      const cs = await evalKids(node, ib, subs, { root, retryMs, epoch: ep })
      if (cs.error) return finish('failed', cs.error, cs.stalled)
      if (
        cs.settled &&
        node.isSettled(ib) &&
        !node.hasPendingQuestion() &&
        !waitUser()
      ) {
        await s.drainAcp?.()
        if (s.signal?.aborted || waitUser() || declined()) continue
        if (!(await inboxCaughtUp(root, nativeId, node, cs.hasKids, ep)))
          continue
        return finish('completed')
      }
      const now = Date.now()
      if (now - lastTick > pollMs + 10_000) lastAct = now
      lastTick = now
      const track = node.hasBackground() || !cs.settled || waitUser(),
        lim = node.isWokenWorking() ? wStallMs : stallMs,
        exp = !track && !node.retryPending() && now - lastAct >= lim
      if (
        s.readHiddenError &&
        !track &&
        (!node.hasPendingQuestion() || exp) &&
        (exp || now - lastHidden >= 1000)
      ) {
        lastHidden = now
        const h = await s.readHiddenError()
        if (h) {
          if (
            (await io.readLastStepIndex(root, nativeId).catch(() => -1)) >
            lastStep
          )
            continue
          return finish('failed', h)
        }
      }
      if (track || node.retryPending()) lastAct = now
      else if (exp) return stall(lim)
      await sleepAbortable(pollMs, s.signal)
    }
  }

  return { poll, stop, drain, settle, usage, seenCheckpoints }
}

export const settleBrainTurn = (
  root: string,
  nativeId: string,
  sessionId: string,
  onItem: OnItem,
  o: SettleBrainOptions = {},
) =>
  openBrainTurn({
    ...o,
    root,
    nativeId,
    sessionId,
    onItem,
    autostart: false,
  }).settle(o)

export type BrainWatchHandle = (() => void) & {
  cancel: () => Promise<void>
  resume: () => void
  flush: () => Promise<void>
  forceCancel: () => void
  isRunning: () => boolean
  isStopped: () => boolean
  ready: Promise<void>
}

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
  const runningTools = new Map<string, ToolItem>(),
    node = new BrainNode(nativeId, sessionId, {
      mcpServerNames: mcpNames,
      reader,
    }),
    dedupe = new io.StepDedupe()
  let stopped = false,
    warned = false,
    running = true,
    resumed = false,
    started = false,
    seq = 1,
    lastStep = -1,
    inflight: Promise<void> | undefined,
    cancelling: Promise<void> | undefined,
    timer: ReturnType<typeof setInterval> | undefined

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
          usage: { contextWindowUsedTokens: stepContextTokens(u) },
        }),
  )
  const startTurn = () => {
    if (running && !started && !stopped) ((started = true), emitTurn('started'))
  }
  const finishTurn = (state: TurnSt, error?: string) => {
    if (!running || stopped || (cancelling && state !== 'canceled')) return
    startTurn()
    running = resumed = false
    for (const i of runningTools.values())
      emitItem(
        state === 'failed'
          ? { ...i, status: 'failed', error: error ?? 'Tool did not finish' }
          : { ...i, status: state, error: null },
      )
    runningTools.clear()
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
        const s = Number(row.step_index),
          replayed = !dedupe.fresh(row)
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
        for (const item of items) {
          if (item.type === 'tool_call')
            item.status === 'running'
              ? runningTools.set(item.id, item)
              : runningTools.delete(item.id)
          emitItem(item, ts)
        }
      }
      usage.observe(r)
      const init = spawnTool(r.inbox)
      const pid = init?.conversationId
      const tag = selectWakeups(r.inbox, pid)
      const wSteps = pid ? node.wakeupStepsFrom(pid) : []
      const pActive = isParentActive?.() !== false
      if (pid && init?.stepIndex !== undefined && tag.length) {
        const res = await readTurnBoundaryBefore(
          root,
          pid,
          tag.at(-1)!.tool.stepIndex,
        )
        if (!res.ready && pActive) return
        if (res.ready) {
          const st = reWokenStep(tag, wSteps, res.boundary, init.stepIndex)
          if (st >= 0) node.advanceTurnFloor(st - 1)
          else if (st === -1 && pActive && tag.length > wSteps.length) return
        }
      }
      const cs = await evalKids(node, r.inbox, r.subagents, { root, retryMs })
      if (cs.error) finishTurn('failed', cs.error)
      const canFinish =
        node.retryPending() ||
        (!(tag.length > wSteps.length && pActive) &&
          !node.hasUnprocessedMessages(r.inbox))
      if (running && canFinish) {
        const err = node.failure(retryMs)
        if (err) finishTurn('failed', err)
        else if (
          cs.settled &&
          node.isSettled(r.inbox) &&
          (await inboxCaughtUp(root, nativeId, node, cs.hasKids))
        )
          finishTurn('completed')
      }
    } catch (e) {
      if (warned || stopped) return
      warned = true
      emitItem({
        type: 'error',
        id: `${sessionId}:brain-error`,
        message: `Cannot read child transcript: ${c.formatErrorMessage(e)}`,
      })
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
