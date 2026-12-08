import type { ProviderTimelineItem } from '@getpaseo/plugin/server/provider'
import * as c from './common.ts'
import { toolDetail } from './mapping.ts'
import { toolDisplayName } from './permissions.ts'
import {
  normalizeAskQuestionInput,
  type NormalizedQuestion,
} from './questions.ts'
import * as io from './brain-io.ts'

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
type Row = Record<string, unknown>
type Task = { p: PendingTool; daemon: boolean; cron: boolean; rem: number }
type QCb = (q: NormalizedQuestion[], t: PendingTool) => void
type TermSt = 'completed' | 'failed' | 'canceled'
type NodeOpts = {
  mcpServerNames?: readonly string[]
  onQuestionSettled?: QCb
  reader?: io.TranscriptReader
  allowInitialSpawnPrompt?: boolean
  turnFloor?: number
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
const genSt = (s: string): TermSt =>
  s === 'ERROR' ? 'failed' : cancelSt.has(s) ? 'canceled' : 'completed'
const taskOut = (s: string): TermSt =>
  s === 'failed' ? 'failed' : s === 'was canceled' ? 'canceled' : 'completed'
const isTool = c.isNativeToolName
const EMPTY_READ = {
  rows: [] as Row[],
  reset: false,
  snapshotStepIndices: undefined as Set<number> | undefined,
  mtimeMs: undefined as number | undefined,
  missing: true,
}

export class BrainTranscriptProjector {
  protected pending: PendingTool[] = []
  protected rawOutputs = new WeakMap<ProviderTimelineItem, unknown>()
  protected verifiedIds = new Set<string>()
  protected verifiedItems = new WeakSet<ProviderTimelineItem>()
  protected lastGenericMatched = false
  lastBackgroundAnchor?: { item: ProviderTimelineItem; verified: boolean }
  protected tasks = new Map<string, Task>()
  protected touches: [string, number][] = []
  protected wakeups = new Map<number, string>()
  protected initStep: number
  protected stepCallIds = new Map<number, string>()
  protected subs: readonly io.SubagentRecord[] = []
  protected slotIndex = 0
  protected acpIds: readonly (string | undefined)[] = []
  protected lastErrorCallId?: string
  readonly sessionId: string
  protected readonly mcpNames: readonly string[]
  protected readonly allowSpawn: boolean
  protected readonly onQGeneric?: QCb

  constructor(
    sid: string,
    onQ?: QCb,
    allowSpawn = true,
    mcp: readonly string[] = [],
  ) {
    this.sessionId = sid
    this.onQGeneric = onQ
    this.allowSpawn = allowSpawn
    this.initStep = allowSpawn ? 0 : -1
    this.mcpNames = mcp
  }
  protected resetProjector() {
    this.pending = []
    this.touches = []
    for (const m of [this.tasks, this.wakeups]) m.clear()
    this.rawOutputs = new WeakMap()
    this.verifiedItems = new WeakSet()
    this.lastGenericMatched = false
    this.lastBackgroundAnchor = this.lastErrorCallId = undefined
    this.initStep = this.allowSpawn ? 0 : -1
    this.slotIndex = 0
  }
  toolRawOutput = (i: ProviderTimelineItem) => this.rawOutputs.get(i)
  isVerifiedItem = (i: ProviderTimelineItem) => this.verifiedItems.has(i)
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
  syncMetadata(inbox: io.InboxState, subs: readonly io.SubagentRecord[]) {
    this.stepCallIds = new Map(inbox.stepCallIds)
    this.subs = subs
    for (const s of subs)
      if (s.spawnCallId) this.stepCallIds.set(s.spawnStepIndex, s.spawnCallId)
  }
  hasPending = () => this.pending.some((p) => !p.isQuestion)
  hasBackground = () => [...this.tasks.values()].some((t) => !t.daemon)
  hasDaemons = () => [...this.tasks.values()].some((t) => t.daemon)
  hasPendingQuestion = () =>
    this.pending.some((p) => !!p.isQuestion && !p.questionConsumed)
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
    st: TermSt = 'completed',
  ) {
    p.questionCompleted = true
    return this.makeTool(p, st, out, typeof out === 'string' ? out : '')
  }
  activeChildIds(
    subs: readonly io.SubagentRecord[],
    min: number,
    ignored?: ReadonlySet<string>,
  ) {
    const ids = new Set<string>()
    for (const [cid, s] of this.touches) if (s > min) ids.add(cid)
    for (const [s, cid] of this.wakeups) if (s > min) ids.add(cid)
    for (const p of this.pending) {
      const r = p.args.Recipient
      const send = p.stepIndex > min && isTool(p.name, 'send_message')
      if (send && typeof r === 'string' && c.sessionIdPattern.test(r))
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
  protected extractSenders(r: Row) {
    const step = Number(r.step_index)
    const senders = io.extractRowMessageSenders(r)
    let isInitialPrompt = false
    const hasTask =
      this.tasks.size > 0 &&
      new RegExp(sysTaskRe.source).test(String(r.content ?? ''))
    const atInit =
      Number.isInteger(step) &&
      step === this.initStep &&
      r.type === 'SYSTEM_MESSAGE'
    if (atInit && !io.isRestartNotice(r) && !hasTask) {
      const i = senders.findIndex((s) => c.sessionIdPattern.test(s))
      if (i >= 0) {
        senders.splice(i, 1)
        isInitialPrompt = true
        this.initStep = -1
      } else this.initStep = senders.length ? -1 : step + 1
    } else if (Number.isInteger(step)) this.initStep = -1
    return { senders, isInitialPrompt }
  }
  protected makeTool(
    p: PendingTool,
    status: 'running' | TermSt,
    out: unknown = null,
    err = '',
  ): ProviderTimelineItem {
    const detail = toolDetail({
      title: p.name,
      rawInput: p.rawInput,
      rawOutput: out,
    })
    const send = isTool(p.name, 'send_message')
    const subTool = send || isTool(p.name, 'invoke_subagent')
    if (
      status === 'completed' &&
      detail.type === 'sub_agent' &&
      detail.childSessionId &&
      subTool
    ) {
      const cid = c.detachString(detail.childSessionId)
      this.touches.push([cid, p.stepIndex])
      if (send) this.wakeups.set(p.stepIndex, cid)
    }
    const name = toolDisplayName(
      { name: p.name, rawInput: p.rawInput },
      this.mcpNames,
    )
    const error =
      status === 'failed' ? { message: err || 'Tool execution failed' } : null
    const item = {
      type: 'tool_call',
      id: p.id,
      callId: p.callId,
      name,
      detail,
      status,
      error,
    } as ProviderTimelineItem
    if (status !== 'running') this.rawOutputs.set(item, out)
    if (p.verified) this.verifiedItems.add(item)
    return item
  }
  private clearTurn(all = false) {
    this.pending = []
    this.lastErrorCallId = undefined
    if (all) (this.tasks.clear(), (this.touches.length = 0))
  }
  project(value: unknown, isInitialPrompt?: boolean): ProviderTimelineItem[] {
    this.lastGenericMatched = false
    this.lastBackgroundAnchor = undefined
    const r = c.record(value)
    const step = Number(r.step_index)
    if (!Number.isInteger(step)) return []
    const { type } = r
    const init = isInitialPrompt ?? this.extractSenders(r).isInitialPrompt
    const id = `${this.sessionId}:step:${step}`
    const text = typeof r.content === 'string' ? r.content : ''
    if (type === 'USER_INPUT') {
      if (!this.hasPendingQuestion()) this.touches.length = 0
      this.clearTurn()
      const n = Array.isArray(r.media) ? r.media.length : 0
      const t = [text, ...Array(n).fill('[image]')].filter(Boolean).join('\n')
      return t ? [{ type: 'user_message', id, text: t }] : []
    }
    if (type === 'SYSTEM_MESSAGE') {
      this.lastErrorCallId = undefined
      if (io.isRestartNotice(r)) return (this.clearTurn(true), [])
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
      for (const p of this.pending) if (p.stepIndex >= step) p.stepIndex++
      const cp = io.checkpointItem(this.sessionId, r)
      return cp ? [cp] : []
    }
    if (type === 'ERROR_MESSAGE') {
      if (io.isRetryWarning(r)) return []
      this.clearTurn(true)
      const message = io.stepErrorMessage(r, 'Subagent error')
      return [{ type: 'error', id: `${id}:error`, message }]
    }
    if (type === 'GENERIC') {
      let i = this.pending.findIndex((p) => p.stepIndex === step)
      if (i < 0) i = this.pending.findIndex((p) => !p.isQuestion)
      const p = this.pending.splice(i < 0 ? 0 : i, 1)[0]
      if (!p || p.questionCompleted) return []
      this.lastGenericMatched = true
      p.stepIndex = step
      const sid = !p.verified ? this.stepCallIds.get(step) : undefined
      if (sid) this.setToolId(p, sid, true, true)
      const status = String(r.status)
      if (runSt.has(status)) {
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
        return []
      }
      if (p.isQuestion && p.questions) this.onQGeneric?.(p.questions, p)
      const st = genSt(status)
      const kill =
        st === 'completed' &&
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
      this.lastErrorCallId = st === 'failed' ? p.callId : undefined
      return [this.makeTool(p, st, out, text)]
    }
    if (type !== 'PLANNER_RESPONSE') return []
    const items = this.pending.flatMap((p) =>
      p.questionCompleted ? [] : [this.makeTool(p, 'canceled')],
    )
    this.clearTurn()
    if (typeof r.thinking === 'string' && r.thinking)
      items.push({ type: 'reasoning', id: `${id}:thought`, text: r.thinking })
    if (text) items.push({ type: 'assistant_message', id, text })
    if (Array.isArray(r.tool_calls))
      r.tool_calls.forEach((v, idx) => {
        const t = c.record(v)
        const args = c.record(t.args)
        const slot = this.slotIndex++
        const tid = typeof t.id === 'string' && t.id ? t.id : undefined
        const aid = this.acpIds[slot]
        const callId = tid ?? aid ?? `tool-${step}-${idx}`
        const name = c.cleanToolName(String(t.name ?? 'Tool'))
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
    return items
  }
}

type Phase = 'foreground' | 'foreground_active' | 'foreground_idle' | 'woken'

export class BrainNode extends BrainTranscriptProjector {
  readonly projector = this
  readonly reader: io.TranscriptReader
  readonly nativeId: string
  readonly children = new Map<string, BrainNode>()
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
  private retry?: [number, number, string]
  private retrySeen = new Map<number, [string, number]>()
  private highestRetryStep = -1
  private termErr?: [number, string]
  private wakeupsBySender = new Map<string, number[]>()

  constructor(nativeId: string, sid = nativeId, o: NodeOpts = {}) {
    const sp = o.allowInitialSpawnPrompt ?? true
    super(sid, o.onQuestionSettled, sp, o.mcpServerNames)
    this.nativeId = nativeId
    this.reader = o.reader ?? new io.TranscriptReader()
    this.turnFloor = o.turnFloor ?? -1
  }
  reset(inbox: io.InboxState, subs: readonly io.SubagentRecord[]) {
    this.resetProjector()
    this.syncMetadata(inbox, subs)
    this.consumedMessages = 0
    this.turnStartStep = -1
    this.lastStep = undefined
    this.wakeupsBySender.clear()
    this.resetPhase()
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
  resetPhase() {
    this.retry = this.termErr = undefined
    this.highestRetryStep = this.answeredQuestionStep = -1
    this.promptPhase = 'foreground'
    this.wokeUp = this.questionSettled = this.abortedByDenial = false
  }
  settleAbortedDenial(denied?: ReadonlySet<string>) {
    if (!denied?.size) return
    if (
      this.promptPhase === 'woken' &&
      this.pending.some((p) => !denied.has(p.callId))
    )
      return
    const ls = this.lastStep
    const errId = this.lastErrorCallId
    const errD =
      ls?.type === 'GENERIC' &&
      ls.status === 'ERROR' &&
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
    if (!steps.size) return
    for (const k of this.retrySeen.keys())
      if (!steps.has(k)) this.retrySeen.delete(k)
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
    if (res.snapshotStepIndices) {
      this.pruneRetrySteps(res.snapshotStepIndices)
      o.onSnapshot?.(res.snapshotStepIndices)
    }
    const observedAt = this.initialReadDone ? undefined : res.mtimeMs
    if (res.rows.length) this.initialReadDone = true
    return { inbox, subagents, ...res, observedAt }
  }
  ingest(r: Row, observedAt?: number): ProviderTimelineItem[] {
    const step = Number(r.step_index)
    const isInt = Number.isInteger(step)
    const now = Date.now()
    const at = Number.isFinite(observedAt) ? Math.min(now, observedAt!) : now
    this.questionSettled = this.abortedByDenial = false
    const { type } = r
    const st = String(r.status)
    const isRestart = io.isRestartNotice(r)
    const isPr = type === 'PLANNER_RESPONSE'
    const isGen = type === 'GENERIC'
    const isErr = type === 'ERROR_MESSAGE'
    const contQ = type === 'USER_INPUT' && this.hasPendingQuestion()
    if ((type === 'USER_INPUT' && !contQ) || isRestart)
      this.turnStartStep = step
    const { senders, isInitialPrompt } = this.extractSenders(r)
    const purePlan = io.isPlanExecuteNotice(r) && !senders.length
    if (type === 'USER_INPUT')
      contQ ? (this.promptPhase = 'foreground') : this.resetPhase()
    else if (this.promptPhase === 'foreground_idle' && senders.length)
      ((this.promptPhase = 'woken'), (this.wokeUp = true))
    if (io.isRetryWarning(r)) {
      if (isInt && step > this.highestRetryStep) {
        const err = io.stepErrorMessage(r)
        const prev = this.retrySeen.get(step)
        const ct = Date.parse(String(r.created_at ?? ''))
        const fall = Number.isFinite(ct) ? Math.min(ct, at) : at
        const since = prev?.[0] === err ? prev[1] : fall
        this.retrySeen.set(step, [err, since])
        this.retry = [step, since, err]
        this.highestRetryStep = step
      }
    } else {
      const hasCalls = Array.isArray(r.tool_calls) && r.tool_calls.length > 0
      const clear =
        isErr ||
        isRestart ||
        (isGen && this.hasPending() && knownGen.has(st)) ||
        (isPr && (io.isCompletePlannerResponse(r) || hasCalls))
      if (clear) {
        this.retry = undefined
        if (isErr) this.termErr = [isInt ? step : -1, io.stepErrorMessage(r)]
        else if (isRestart || isPr) this.termErr = undefined
      }
    }
    this.consumedMessages += senders.length
    if (isInt)
      for (const s of senders) {
        const l = this.wakeupsBySender.get(s)
        l ? l.push(step) : this.wakeupsBySender.set(s, [step])
      }
    const items = this.project(r, isInitialPrompt)
    if (type !== 'CHECKPOINT') this.lastStep = r
    if (this.promptPhase !== 'woken') {
      if (isPr)
        this.promptPhase =
          !this.hasPending() && io.isCompletePlannerResponse(r)
            ? 'foreground_idle'
            : 'foreground_active'
      else if (purePlan || this.hasPending()) {
        if (this.promptPhase === 'foreground_idle')
          this.promptPhase = 'foreground_active'
      } else if (this.promptPhase !== 'foreground' && isGen) {
        if (runSt.has(st)) {
          if (this.hasBackground()) this.promptPhase = 'foreground_idle'
        } else if (this.lastGenericMatched && !cancelSt.has(st))
          this.promptPhase = 'foreground_active'
      }
    }
    return items
  }
  retryPending = (min = this.currentTurnFloor()) =>
    !!this.retry && this.retry[0] > min
  failure(timeoutMs = io.RETRY_IDLE_TIMEOUT_MS, min = this.currentTurnFloor()) {
    const r = this.retry
    if (r && r[0] > min && Date.now() - r[1] >= timeoutMs)
      return `${r[2]} No retry recovery was observed for ${Math.round(timeoutMs / 1000)}s; stopped waiting locally.`
    return this.termErr && this.termErr[0] > min ? this.termErr[1] : undefined
  }
  hasUnprocessedMessages = (inbox: io.InboxState) =>
    inbox.unconsumedHighPriority.length > 0 ||
    this.consumedMessages < inbox.consumedNonUserCount
  isWokenWorking = (inclPr = false) => {
    const ls = this.lastStep
    const t = ls?.type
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
  isSettled = (inbox: io.InboxState, min = this.currentTurnFloor()) =>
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
