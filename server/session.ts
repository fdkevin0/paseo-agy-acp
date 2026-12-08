import { randomUUID } from 'node:crypto'
import { join } from 'node:path'
import type * as acp from '@agentclientprotocol/sdk/unstable'
import type * as P from '@getpaseo/plugin/server/provider'
import * as bio from './brain-io.ts'
import * as brain from './brain.ts'
import * as C from './common.ts'
import * as db from './conversation-db.ts'
import { projectReplayHistory, type HistoryEntry } from './history.ts'
import * as M from './mapping.ts'
import * as perms from './permissions.ts'
import * as pf from './preflight.ts'
import * as Q from './questions.ts'
import * as rt from './runtime.ts'
import { SubagentRegistry } from './subagents.ts'
import { connectAcp, type AcpClient } from './transport.ts'
import type { AgyUsageSource } from './usage.ts'

const CHILD_RE = /^[a-f0-9]{8}-(?:[a-f0-9]{4}-){3}[a-f0-9]{12}:/i
const BUILTIN_CMDS = new Set(
  'goal compact schedule browser plan grill-me teamwork learn boost'.split(' '),
)
const EXEC_ERR_RE =
  /(?:\n⚠ |^(?:⚠\ufe0f?\s*)?)((?:agent executor error|failed to construct executor): [^\r\n]+)\n?$/
const BUSY_CFG = 'Wait for the current turn before changing configuration'
const NO_RELOAD = 'agy cannot reload after interruption; reopen the session'
const CLOSED = 'Provider connection is closed'
const CLOSED_BEFORE_OPEN = 'Session closed before open'
const CANCEL_PERM: acp.RequestPermissionResponse = {
  outcome: { outcome: 'cancelled' },
}
const CANCEL_ELICIT = { action: 'cancel' }
const NOOP = () => {}
const UNDEF = () => undefined
const TRUE = () => true
const FALSE = () => false

export const extractSilentExecutorError = (text?: string) =>
  text ? EXEC_ERR_RE.exec(text)?.[1] : undefined
const isChildCallId = (id: string | undefined, root: string) =>
  !!id &&
  !!root &&
  CHILD_RE.test(id) &&
  !id.toLowerCase().startsWith(`${root.toLowerCase()}:`)
const exitedErr = (e?: Error) =>
  new Error(
    `ACP runtime has exited; reopen the session${e ? ` (${C.formatErrorMessage(e)})` : ''}`,
  )
const isUserCancel = (s?: AbortSignal) =>
  !!s?.aborted && s.reason instanceof Error && s.reason.name === 'AbortError'
function raceTimeout<T>(p: Promise<T>, ms: number, fb: () => T, unref = false) {
  let t!: NodeJS.Timeout
  const timer = new Promise<T>((r) => {
    t = setTimeout(() => r(fb()), ms)
    if (unref) t.unref()
  })
  return Promise.race([p, timer]).finally(() => clearTimeout(t))
}
function effectiveLaunch(
  l: P.ProviderLaunch | undefined,
  skip?: boolean,
  wrap?: readonly [string, ...string[]],
) {
  if (!skip && !wrap?.length) return l
  const cmd = l?.command ?? 'agy',
    base = l?.args ?? ['acp']
  const args =
    skip && !base.includes(rt.SKIP_PERMISSIONS_FLAG)
      ? [...base, rt.SKIP_PERMISSIONS_FLAG]
      : base
  const env = l?.env ?? C.definedProcessEnv()
  return wrap?.length
    ? { command: wrap[0], args: [...wrap.slice(1), cmd, ...args], env }
    : args === base
      ? l
      : { command: cmd, args, env }
}
const kv = (o?: Record<string, string>) =>
  Object.entries(o ?? {}).map(([name, value]) => ({ name, value }))
const sessionParams = (cwd: string, cfg?: P.ProviderSessionConfig) => ({
  cwd,
  mcpServers: Object.entries(cfg?.mcpServers ?? {}).map(
    ([name, s]): acp.McpServer =>
      s.type === 'stdio'
        ? { name, command: s.command, args: s.args ?? [], env: kv(s.env) }
        : { name, type: s.type, url: s.url, headers: kv(s.headers) },
  ),
  ...(cfg?.systemPrompt?.trim()
    ? { _meta: { antigravity: { systemPrompt: { append: cfg.systemPrompt } } } }
    : {}),
})

type Phase =
  'buffering' | 'loading' | 'ready' | 'reloading' | 'closing' | 'silenced'
type TurnStatus = 'completed' | 'canceled' | 'failed'
type NativeKey = 'model' | 'thought_level' | 'mode'
type In<T extends P.ProviderInput['type']> = Extract<
  P.ProviderInput,
  { type: T }
>
type Ev<T extends P.ProviderEvent['type']> = Extract<
  P.ProviderEvent,
  { type: T }
>
type PermRes = In<'session.permission'>['response']
type PermReq = Omit<Ev<'session.permission'>['request'], 'id'>
type OmitSid<T> = T extends { sessionId: string } ? Omit<T, 'sessionId'> : never
type CfgChanges = Pick<
  P.ProviderConfigChanges,
  'model' | 'mode' | 'thinkingOption' | 'settings'
>
type SessionReq = Exclude<
  Extract<P.ProviderInput, { sessionId: string }>,
  In<'session.open' | 'session.close'>
>
type Win = { native?: number; compaction?: number }
type RpcRes =
  { ok: true; value: acp.PromptResponse } | { ok: false; error: unknown }
type Elicit = {
  questions: Q.NormalizedQuestion[]
  callId?: string
  answerText: string | null
  wokeUp: boolean
  declined: boolean
}
const newTurn = (id: string) => ({
  id,
  abort: new AbortController(),
  running: false,
  finished: false,
  inSettle: false,
  gotCtx: false,
  gotOut: false,
  postRpc: false,
  declinedWake: false,
  est: undefined as number | undefined,
  lastText: '',
  fgText: '',
  elicitations: [] as Elicit[],
  denied: new Set<string>(),
  toolCallIds: new Set<string>(),
  fgTools: new Set<string>(),
  rpc: null as { t: rt.ControlTransport; done: Promise<void> } | null,
  watcher: null as brain.ForegroundWatcher | null,
})
type ActiveTurn = ReturnType<typeof newTurn>

interface SessionOptions {
  usage: AgyUsageSource
  launch?: P.ProviderLaunch
  capabilities: readonly string[]
  emit: (event: P.ProviderEvent) => void
  stallTimeoutMs?: number
  retryTimeoutMs?: number
  cancelConvergenceTimeoutMs?: number
  backgroundProbeTimeoutMs?: number
  observationPollIntervalMs?: number
  commandWaitTimeoutMs?: number
  connectAcp?: typeof connectAcp
  createTranscriptReader?: () => bio.TranscriptReader
  readSubagents?: typeof bio.readSubagents
  hasActiveBackgroundWork?: typeof brain.hasActiveBackgroundWork
}

export class ReportedRequestError extends Error {
  override readonly cause: unknown
  constructor(cause: unknown) {
    super(C.formatErrorMessage(cause))
    this.name = 'ReportedRequestError'
    this.cause = cause
  }
}

async function createSession(
  id: string,
  cwd: string,
  config: P.ProviderSessionConfig | undefined,
  opts: SessionOptions,
  transports: rt.TransportTracker,
  allowMissingCwd?: boolean,
  closeSignal?: AbortSignal,
) {
  if (closeSignal?.aborted) throw rt.abortError(closeSignal)
  const spawnCwd = await pf.resolveSpawnCwd(cwd, opts.launch, {
    env: config?.env,
    allowMissingCwd,
  })
  if (closeSignal?.aborted) throw rt.abortError(closeSignal)
  const mcpServers = Object.keys(config?.mcpServers ?? {})
  const timeline = new M.Timeline(id, mcpServers)
  const appData = pf.dataDirectory(opts.launch, config?.env, spawnCwd)
  const brainRoot = join(appData, 'brain')
  const permsMap = new Map<string, (res: PermRes | null) => void>()
  const buffered: acp.SessionNotification[] = []
  const replayToolIds = new Set<string>()
  const prompts = new Map<string, true>()
  const winMap = new Map<string | undefined, Win>()
  const st = {
    nativeId: '',
    lastKnownStepIndex: -1,
    activeTurn: null as ActiveTurn | null,
    metadata: { sessionId: '' } as acp.NewSessionResponse & M.SessionMetadata,
  }
  let phase: Phase = 'buffering'
  let persisted = false
  let replayHistory = true
  let deferredUsage = false
  let skipPerms = config?.mode === M.FULL_ACCESS_MODE_ID
  let transportGen = 0
  let controlActive = 0
  let sqlGenIdx = -1
  let acpHistory: HistoryEntry[] | null = null
  let interrupting: Promise<void> | null = null
  let cmdWaiter: (() => void) | null = null
  let runtimeEpoch: brain.RuntimeEpoch | undefined
  let failure: Error | undefined
  let emittedCmds: string | undefined
  let closing: Promise<void> | undefined
  let notifLane = Promise.resolve()
  let controlLane = Promise.resolve()
  let usage: P.ProviderUsage = {}
  let transport!: rt.ControlTransport
  let initialized!: rt.InitializedAcp

  const emit = (e: OmitSid<P.ProviderEvent>) =>
    opts.emit({ ...e, sessionId: id } as P.ProviderEvent)
  const emitTimeline = (item: P.ProviderTimelineItem, ts?: string) =>
    emit({ type: 'timeline.item', item, ...(ts ? { timestamp: ts } : {}) })
  const isClosing = () => phase === 'closing' || phase === 'silenced'
  const unavail = () => isClosing() || !!failure
  const isLoading = () => phase !== 'ready' && !isClosing()
  const isReady = () => phase === 'ready' || phase === 'reloading'
  const canEmit = () => api.opened && phase !== 'silenced'
  const suppressing = () =>
    phase === 'reloading' || (isLoading() && !replayHistory)
  const modelId = () => M.currentModelId(st.metadata)
  const cfgState = (m = st.metadata) => M.configState(m)
  const wakeCmds = () => (cmdWaiter?.(), (cmdWaiter = null))
  const assertAlive = (strict = true) => {
    if (isClosing()) {
      if (strict) throw new Error('Session is closing')
      return false
    }
    if (failure) throw exitedErr(failure)
    return true
  }
  const assertReady = () => {
    assertAlive()
    if (!isReady()) throw new Error('Session is not ready')
  }
  const recordStep = (i: number, ok?: boolean) =>
    (st.lastKnownStepIndex = ok ? i : Math.max(st.lastKnownStepIndex, i))
  const enqueueNotif = (n: acp.SessionNotification) =>
    (notifLane = notifLane.then(() => onUpdate(n)).catch(NOOP))
  const drain = async () => (
    await new Promise((r) => setTimeout(r, 0)),
    await notifLane
  )
  const runControl = <T>(
    fn: (defer: (bg: Promise<void>) => void) => Promise<T>,
  ) => {
    controlActive++
    let bg: Promise<void> | undefined
    const run = () => fn((p) => (void p.catch(NOOP), (bg = p)))
    const fg = controlLane.then(run, run),
      done = () => void controlActive--
    const tail = () => (bg ? bg.then(done, done) : done())
    const settled = (controlLane = fg.then(tail, tail))
    return fg.finally(() => (bg ? undefined : settled))
  }
  const subagents = new SubagentRegistry({
    sessionId: id,
    cwd,
    brainRoot,
    capabilities: opts.capabilities,
    emit: opts.emit,
    getNativeId: () => st.nativeId,
    isParentTurnActive: () => st.activeTurn?.running === true,
    isLoading,
    isSuppressingReplay: suppressing,
    isUnavailable: unavail,
    retryTimeoutMs: opts.retryTimeoutMs,
    mcpServerNames: mcpServers,
    readSubagents: opts.readSubagents,
    createTranscriptReader: opts.createTranscriptReader,
  })
  const setWin = (m: string | undefined, p: Win) =>
    C.setBounded(winMap, m, { ...winMap.get(m), ...p }, 100)
  const withWin = (next: P.ProviderUsage): P.ProviderUsage => {
    if (next.contextWindowUsedTokens === undefined) return next
    const e = winMap.get(modelId()),
      max = e?.compaction ?? e?.native
    if (max !== undefined) return { ...next, contextWindowMaxTokens: max }
    const { contextWindowMaxTokens: _, ...rest } = next
    return rest
  }
  const readWin = async (o?: { allowExisting?: boolean; model?: string }) => {
    const snap = await db
      .readConversationCompactionWindow(
        brainRoot,
        st.nativeId,
        o?.allowExisting ? -1 : sqlGenIdx,
      )
      .catch((e) => {
        if (e instanceof Error && e.name === 'BrainEscapeError') throw e
      })
    if (!snap) return
    sqlGenIdx = Math.max(sqlGenIdx, snap.genIdx)
    if (snap.estimatedTokens !== undefined && st.activeTurn)
      st.activeTurn.est = snap.estimatedTokens
    if (snap.maxTokens !== undefined)
      setWin(o && 'model' in o ? o.model : modelId(), {
        compaction: snap.maxTokens,
      })
    return snap
  }
  const publishUsage = (next: P.ProviderUsage) => {
    if (!canEmit()) return
    usage = withWin({ ...usage, ...next })
    deferredUsage = false
    emit({ type: 'session.usage', turnId: st.activeTurn?.id, usage })
  }
  const syncWindow = () => {
    const prev = usage.contextWindowMaxTokens
    usage = withWin(usage)
    if (
      !api.opened ||
      unavail() ||
      usage.contextWindowUsedTokens === undefined ||
      usage.contextWindowMaxTokens === prev
    )
      return
    if (isReady()) publishUsage({})
    else deferredUsage = true
  }
  const pubStep = (u: M.StepUsage) => {
    const n = M.stepContextTokens(u)
    return n > 0 ? (publishUsage({ contextWindowUsedTokens: n }), true) : false
  }
  const pubCfg = () =>
    api.opened &&
    !unavail() &&
    emit({ type: 'session.config', config: cfgState() })
  const terminalize = (s: TurnStatus, err?: string) =>
    phase !== 'silenced' &&
    timeline
      .terminalize(s, err, st.activeTurn?.denied)
      .forEach((it) => emitTimeline(it))
  const finishTurn = (
    turnId: string,
    state: TurnStatus,
    err?: string,
    before?: () => void,
  ) => {
    const t = st.activeTurn
    if (!t || t.id !== turnId || t.finished || phase === 'silenced') return
    t.finished = true
    terminalize(state, err)
    before?.()
    emit({
      type: 'session.turn',
      turnId,
      state,
      ...(state === 'failed' && err ? { error: { message: err } } : {}),
    })
  }
  const emitItem = (
    item: P.ProviderTimelineItem,
    ts?: string,
    res?: { rawOutput: unknown },
  ) => {
    if (phase === 'silenced') return
    if (item.type === 'tool_call' && res)
      item = timeline.recoverToolResult(item, res.rawOutput)
    timeline.track(item)
    subagents.linkSubsession(id, st.nativeId, item)
    emitTimeline(item, ts)
  }
  const markDenied = (cid: string) =>
    !isChildCallId(cid, st.nativeId) && st.activeTurn?.denied.add(cid)
  const selectPerm = (
    req: acp.RequestPermissionRequest,
    behavior: 'allow' | 'deny',
    actionId?: string,
  ): acp.RequestPermissionResponse => {
    const opt = perms.pickPermissionOption(req.options, behavior, actionId)
    if (!opt || opt.kind.startsWith('reject'))
      markDenied(req.toolCall.toolCallId)
    return opt
      ? { outcome: { outcome: 'selected', optionId: opt.optionId } }
      : CANCEL_PERM
  }
  const canPrompt = (sid: unknown) =>
    st.nativeId &&
    (typeof sid !== 'string' || sid === st.nativeId) &&
    !suppressing() &&
    !unavail()
      ? st.activeTurn
      : null
  const askUser = <T>(req: PermReq, finish: (res: PermRes | null) => T) =>
    new Promise<T>((resolve) => {
      const pid = randomUUID()
      permsMap.set(pid, (r) => resolve(finish(r)))
      emit({ type: 'session.permission', request: { id: pid, ...req } })
    })
  const cancelPerms = () => {
    for (const [permissionId, done] of [...permsMap]) {
      ;(permsMap.delete(permissionId), done(null))
      if (canEmit()) emit({ type: 'session.permission_resolved', permissionId })
    }
  }
  const resolvePerm = async (permissionId: string, response: PermRes) => {
    const done = permsMap.get(permissionId)
    if (!done) throw new Error('Permission is no longer pending')
    ;(permsMap.delete(permissionId), done(response))
    emit({ type: 'session.permission_resolved', permissionId })
    if (response.behavior === 'deny' && response.interrupt) await interrupt()
  }
  async function onUpdate(n: acp.SessionNotification) {
    const { nativeId, activeTurn: turn, metadata } = st
    if (unavail() || (nativeId && n.sessionId !== nativeId)) return
    if (phase === 'buffering') return void buffered.push(n)
    if (n.sessionId !== nativeId) return
    const u = n.update,
      kind = u.sessionUpdate
    if (kind === 'config_option_update') {
      const prev = modelId()
      metadata.configOptions = u.configOptions
      if (phase === 'reloading') return
      if (M.currentNativeMode(metadata) === 'plan') metadata.fullAccess = false
      if (!isLoading() && modelId() !== prev) {
        await readWin({ model: prev }).catch(NOOP)
        if (unavail()) return
        syncWindow()
      }
      return void pubCfg()
    }
    if (kind === 'available_commands_update') {
      const commands: Ev<'session.commands'>['commands'] =
        u.availableCommands.map((c) => ({
          name: c.name,
          description: c.description,
          argumentHint: c.input?.hint,
          kind: BUILTIN_CMDS.has(c.name) ? 'command' : 'skill',
        }))
      const s = JSON.stringify(commands)
      if (canEmit() && s !== emittedCmds)
        ((emittedCmds = s), emit({ type: 'session.commands', commands }))
      return void wakeCmds()
    }
    if (kind === 'usage_update') {
      if (turn?.inSettle) turn.postRpc = true
      const next = M.contextUsage(u)
      if (!next) return
      const model = modelId()
      setWin(model, { native: u.size })
      if (!isLoading() && nativeId) {
        await readWin({ model }).catch(NOOP)
        if (unavail()) return
      }
      if (!suppressing())
        return (turn && (turn.gotCtx = true), publishUsage(next))
      if (!isReady())
        ((usage = withWin({ ...usage, ...next })), (deferredUsage = true))
      return
    }
    if (suppressing()) return
    if (kind === 'user_message_chunk' && !isLoading()) {
      if (turn)
        (turn.toolCallIds.clear(),
          turn.fgTools.clear(),
          (turn.lastText = turn.fgText = ''))
      return timeline.boundary()
    }
    const isTool = kind === 'tool_call' || kind === 'tool_call_update'
    if (isTool && isChildCallId(u.toolCallId, nativeId)) return
    if (kind === 'tool_call') {
      ;(turn ? turn.toolCallIds : replayToolIds).add(u.toolCallId)
      if (turn && !turn.inSettle) turn.fgTools.add(u.toolCallId)
    }
    const isOut =
      isTool || kind === 'agent_message_chunk' || kind === 'agent_thought_chunk'
    if (turn && isOut) {
      if (kind !== 'tool_call_update') turn.gotOut = true
      if (turn.inSettle) turn.postRpc = true
    }
    const item = timeline.update(
      u,
      turn?.denied,
      !failure && isUserCancel(turn?.abort.signal),
    )
    if (turn && !turn.inSettle && item?.type === 'assistant_message') {
      turn.lastText = item.text
      if (kind === 'agent_message_chunk' && u.content.type === 'text')
        turn.fgText += u.content.text
    }
    if (!item || !(await subagents.prepareMessageItem(item))) return
    if (acpHistory)
      acpHistory.push(
        item.type === 'tool_call'
          ? { item, resultProvided: timeline.hasToolResult(item.callId) }
          : { item },
      )
    else if (phase !== 'silenced' && !suppressing())
      (subagents.linkSubsession(id, nativeId, item), emitTimeline(item))
  }
  async function onElicit(params: Record<string, unknown>) {
    const turn = canPrompt(params.sessionId)
    const qs = turn ? Q.normalizeElicitationQuestions(params) : []
    if (!turn || !qs.length) return CANCEL_ELICIT
    const input = Q.toQuestionPermissionInput(qs)
    const res = await askUser(
      {
        name: 'ask_question',
        kind: 'question',
        title: C.text(params.message) ?? qs[0].question,
        input,
        detail: M.toolDetail({ title: 'ask_question', rawInput: input }),
        actions: [
          { id: 'allow', label: 'Submit', behavior: 'allow' },
          { id: 'deny', label: 'Cancel', behavior: 'deny' },
        ],
      },
      (r) => r,
    )
    if (!res) return CANCEL_ELICIT
    const callId = C.str(params.toolCallId),
      declined = res.behavior === 'deny'
    if (!isChildCallId(callId, st.nativeId)) {
      if (turn.inSettle && declined) turn.declinedWake = true
      turn.elicitations.push({
        questions: qs,
        callId,
        answerText: Q.formatQuestionAnswersText(qs, res) || null,
        wokeUp: turn.inSettle,
        declined,
      })
    }
    return Q.buildElicitationResponse(qs, res)
  }
  function onPerm(
    req: acp.RequestPermissionRequest,
  ): Promise<acp.RequestPermissionResponse> {
    const parsed = perms.RequestPermissionRequestSchema.safeParse(req)
    if (!parsed.success || !canPrompt(req.sessionId))
      return Promise.resolve(CANCEL_PERM)
    const tc = req.toolCall,
      detail = M.toolDetail(tc),
      kind = perms.permissionKind(req, detail)
    if (
      kind !== 'question' &&
      (st.metadata.fullAccess ||
        perms.isPreapprovedMcpTool(tc, config?.toolPolicy, mcpServers))
    )
      return Promise.resolve(selectPerm(req, 'allow'))
    const warn = perms.extractSecurityWarning(req)
    const input = M.stripToolSummary(
      C.record(parsed.data.toolCall.rawInput),
    ) as NonNullable<PermReq['input']>
    return askUser(
      {
        name: perms.toolDisplayName(
          { ...tc, name: C.record(tc).name },
          mcpServers,
        ),
        kind,
        title: tc.title ?? undefined,
        ...(warn ? { description: warn.description } : {}),
        input,
        detail,
        actions: req.options.map(({ optionId, name, kind: k }) => ({
          id: optionId,
          label: name,
          behavior: k.startsWith('allow') ? 'allow' : 'deny',
          ...(k.startsWith('allow') && warn?.warnedOptionIds.has(optionId)
            ? { variant: 'danger' }
            : {}),
        })),
      },
      (r) =>
        r
          ? selectPerm(req, r.behavior, r.selectedActionId)
          : (markDenied(tc.toolCallId), CANCEL_PERM),
    )
  }
  function onExit(error: Error) {
    if (unavail()) return
    const message = C.formatErrorMessage(error)
    failure = message === error.message ? error : new Error(message)
    st.activeTurn?.abort.abort(failure)
    ;(wakeCmds(), cancelPerms(), terminalize('failed', message))
    if (isReady()) emit({ type: 'session.runtime_failed', error: { message } })
  }
  function spawnRuntime(skip: boolean) {
    const gen = ++transportGen,
      stale = () => gen !== transportGen
    const client: AcpClient = {
      sessionUpdate: (n) => (stale() ? Promise.resolve() : enqueueNotif(n)),
      requestPermission: (r) =>
        stale() ? Promise.resolve(CANCEL_PERM) : onPerm(r),
      requestElicitation: (p) =>
        stale() ? Promise.resolve(CANCEL_ELICIT) : onElicit(p),
    }
    const t = (opts.connectAcp ?? connectAcp)(
      effectiveLaunch(opts.launch, skip, config?.wrap),
      spawnCwd,
      config?.env ?? {},
      client,
      (err) => !stale() && onExit(err),
    )
    return (transports.track(t), t)
  }
  const caps = () => initialized.agentCapabilities
  const canReload = () =>
    !!(caps()?.sessionCapabilities?.resume || caps()?.loadSession)
  const updateEpoch = async () => {
    const minAfterStep = Math.max(
      st.lastKnownStepIndex,
      runtimeEpoch?.afterStepIndex ?? -1,
    )
    runtimeEpoch = await brain
      .captureRuntimeEpoch(brainRoot, st.nativeId, {
        minAfterStep,
        previous: runtimeEpoch,
        readSubagents: opts.readSubagents,
      })
      .catch(() => runtimeEpoch)
  }
  const attach = (t: rt.ControlTransport, preferResume: boolean) => {
    const resume = preferResume && !!caps()?.sessionCapabilities?.resume
    if (!resume && !caps()?.loadSession)
      throw new Error('agy does not support session/load')
    const p = { ...sessionParams(cwd, config), sessionId: st.nativeId }
    return t.request(
      resume ? t.rpc.resumeSession(p) : t.rpc.loadSession(p),
      resume ? undefined : { idleTimeoutMs: 30_000 },
    )
  }
  const findOpt = (k: NativeKey) =>
    st.metadata.configOptions?.find((o) => o.id === k || o.category === k)
  const setOpt = async (
    k: NativeKey,
    v?: string,
    strict = false,
    t = transport,
  ) => {
    const opt = v ? findOpt(k) : undefined
    if (!opt) {
      if (v && strict) throw new Error(`agy does not advertise ${k}`)
      return false
    }
    if (opt.currentValue === v) return false
    const { configOptions } = await t.request(
      t.rpc.setSessionConfigOption({
        sessionId: st.nativeId,
        configId: opt.id,
        value: v!,
      }),
    )
    return ((st.metadata.configOptions = configOptions), true)
  }
  const hasBgWork = (includeDaemons?: boolean) =>
    (opts.hasActiveBackgroundWork ?? brain.hasActiveBackgroundWork)(
      brainRoot,
      st.nativeId,
      { includeDaemons, retryTimeoutMs: opts.retryTimeoutMs, runtimeEpoch },
    )
  const sendCancel = (
    t: rt.ControlTransport,
    ms: number,
    after?: () => unknown,
  ) =>
    t.request(t.rpc.cancel({ sessionId: st.nativeId }).then(after), {
      timeoutMs: ms,
      fatalOnTimeout: false,
    })
  async function relaunch(
    skip: boolean,
    doCancel: boolean,
    defer?: (bg: Promise<void>) => void,
  ) {
    if (!assertAlive(false)) return
    const bg = !!defer,
      prev = cfgState(),
      prevModels = st.metadata.models
    const nativeMode = bg ? M.currentNativeMode(st.metadata) : undefined
    const obsolete = transport,
      stopGen = ++transportGen
    const stale = (g: number) => isClosing() || transportGen !== g
    const fail = (g: number, e: unknown) =>
      !stale(g) && onExit(e instanceof Error ? e : new Error(String(e)))
    st.activeTurn?.watcher?.stop()
    const prevPhase = phase,
      restore = () => phase === 'reloading' && (phase = prevPhase)
    phase = 'reloading'
    try {
      await raceTimeout(subagents.cancelAll(), 150, () =>
        subagents.forceStopAll(),
      )
      if (doCancel) await sendCancel(obsolete, 100).catch(NOOP)
      await obsolete.close()
      if (stale(stopGen)) return
      if (!canReload()) throw new Error(NO_RELOAD)
      await updateEpoch()
      if (stale(stopGen)) return
    } catch (e) {
      ;(restore(), fail(stopGen, e))
      throw e
    }
    const next = (transport = spawnRuntime(skip)),
      nextGen = transportGen
    const doReload = async () => {
      try {
        initialized = await rt.initializeAcp(next, closeSignal)
        if (stale(nextGen)) return
        if (!canReload()) throw new Error(NO_RELOAD)
        skipPerms = skip
        st.metadata = {
          ...(await attach(next, true)),
          sessionId: st.nativeId,
          models: next.models ?? prevModels,
          fullAccess: skip,
        }
        await drain()
        if (stale(nextGen)) return
        await setOpt('model', prev.model, false, next)
        await setOpt('thought_level', prev.thinkingOption, false, next)
        await setOpt('mode', nativeMode, false, next)
        await drain()
        if (!stale(nextGen)) await updateEpoch()
      } catch (e) {
        void next.close().catch(NOOP)
        if (stale(nextGen)) return
        fail(nextGen, e)
        throw e
      } finally {
        restore()
        if (bg && !unavail()) pubCfg()
      }
    }
    const reload = doReload()
    if (defer) defer(reload)
    else return reload
  }
  async function waitForCommands(ms = opts.commandWaitTimeoutMs ?? 1000) {
    if (emittedCmds !== undefined || unavail()) return
    await raceTimeout(new Promise<void>((r) => (cmdWaiter = r)), ms, NOOP, true)
    ;((cmdWaiter = null), await drain())
  }
  async function waitForRuntimeReady(signal: AbortSignal) {
    while (interrupting || controlActive > 0) {
      signal.throwIfAborted()
      await rt.raceAbort(
        Promise.all([interrupting?.catch(NOOP), controlLane]),
        signal,
      )
    }
    ;(signal.throwIfAborted(), assertAlive())
  }
  async function interrupt(): Promise<void> {
    if (!assertAlive(false) || !isReady()) return
    ;(st.activeTurn?.abort.abort(), cancelPerms())
    if (interrupting) return interrupting
    if (controlActive > 0) return
    const canceling = subagents.cancelRunning()
    const task = runControl(async (defer) => {
      const probe = Promise.all([
        Promise.all(canceling),
        hasBgWork().catch(TRUE),
      ]).then(([, bg]) => canceling.length > 0 || bg)
      const needRelaunch = await raceTimeout(
        probe,
        opts.backgroundProbeTimeoutMs ?? 200,
        TRUE,
      )
      if (!assertAlive(false)) return
      const full = !!st.metadata.fullAccess
      if (needRelaunch) return relaunch(full, true, defer)
      const ap = st.activeTurn?.rpc,
        active = ap?.t === transport ? ap : null
      try {
        await sendCancel(
          transport,
          opts.cancelConvergenceTimeoutMs ?? 350,
          () => active?.done,
        )
      } catch {
        if (assertAlive(false)) await relaunch(full, false, defer)
      }
    })
    const s = (interrupting = task.finally(
      () => interrupting === s && (interrupting = null),
    ))
    await s
  }
  async function configure(
    changes: CfgChanges,
    policy: 'strict' | 'open' | 'restore' = 'strict',
  ) {
    assertAlive()
    if (changes.settings && Object.keys(changes.settings).length)
      throw new Error('Custom settings are not supported')
    const { model, thinkingOption, mode } = changes
    const best = (k: NativeKey) =>
      policy === 'restore' || (policy === 'open' && k === 'thought_level')
    const skipUnadv = (k: NativeKey) =>
      best(k) || (k === 'thought_level' && model != null)
    const optOf = (k: NativeKey, c = cfgState()) => {
      const [sel, list] =
        k === 'model'
          ? [c.model, c.models]
          : k === 'mode'
            ? [c.mode, c.modes]
            : [c.thinkingOption, c.thinkingOptions]
      return {
        sel,
        list,
        adv: !!findOpt(k) && (k !== 'thought_level' || list.length > 0),
      }
    }
    const checkAdv = (k: NativeKey, o: ReturnType<typeof optOf>) => {
      if (!o.adv && !skipUnadv(k))
        throw new Error(`agy does not advertise ${k}`)
      return o.adv
    }
    const entries = [
      ['model', model],
      ['thought_level', thinkingOption],
      ['mode', mode],
    ] as const
    const init = cfgState()
    for (const [k, v] of entries) {
      if (v == null || (k === 'mode' && v === M.FULL_ACCESS_MODE_ID)) continue
      const o = optOf(k, init)
      if (v !== o.sel) checkAdv(k, o)
    }
    if (
      model != null &&
      model !== init.model &&
      (!best('model') ||
        (optOf('model', init).adv && init.models.some((m) => m.id === model)))
    )
      await readWin({ model: init.model })
    let mutated = false,
      ok = false
    try {
      for (const [k, v] of entries) {
        if (v == null) continue
        const o = optOf(k)
        if (v === o.sel) continue
        const full = k === 'mode' && v === M.FULL_ACCESS_MODE_ID
        if (
          !full &&
          (!checkAdv(k, o) || (best(k) && !o.list.some((x) => x.id === v)))
        )
          continue
        if (k === 'mode') {
          if (!isClosing() && skipPerms !== full && canReload())
            await relaunch(full, false)
          assertAlive()
          ;((st.metadata.fullAccess = full), (mutated = true))
          if (full) {
            const ids = cfgState({
              ...st.metadata,
              fullAccess: false,
            }).modes.map((m) => m.id)
            await setOpt(
              k,
              ['accept-edits', 'default'].find((m) => ids.includes(m)),
            )
            continue
          }
        }
        if (await setOpt(k, v, !best(k))) mutated = true
      }
      ok = true
    } finally {
      if (modelId() !== init.model) (await drain(), syncWindow())
      if (ok || mutated) pubCfg()
    }
  }
  async function canStop() {
    if (
      isClosing() ||
      isLoading() ||
      controlActive > 0 ||
      st.activeTurn ||
      interrupting
    )
      return false
    return (
      !!failure ||
      (!permsMap.size &&
        !subagents.hasRunningChildren() &&
        !(await hasBgWork(true).catch(TRUE)))
    )
  }
  async function open(
    this: typeof api,
    input: In<'session.open'>,
    isClosed: () => boolean,
  ) {
    const p = input.persistence,
      cfg = input.config
    const checkOpen = (stage: string) => {
      if (isClosed() || unavail())
        throw failure ?? new Error(`Session closed before ${stage}`)
    }
    ;((persisted = !!p), (replayHistory = input.history === 'replay'))
    if (p) {
      const sid = C.str(C.record(p.data).sessionId)
      if (p.version !== 1 || sid === undefined)
        throw new Error('Invalid agy persistence handle')
      st.nativeId = sid
      st.metadata = {
        ...(await attach(transport, input.history === 'skip')),
        sessionId: sid,
      }
    } else {
      st.metadata = await transport.request(
        transport.rpc.newSession(sessionParams(cwd, config)),
      )
      st.nativeId = st.metadata.sessionId
    }
    st.metadata.models = transport.models
    const dir = opts.usage.remember(opts.launch, cfg.env, spawnCwd)
    if (transport.tier?.name) opts.usage.rememberTier(dir, transport.tier.name)
    ;(await drain(), checkOpen('open'), (api.opened = true))
    emit({
      type: 'session.opened',
      requestId: input.requestId,
      cwd: cfg.cwd,
      restoration: 'core',
      capabilities: opts.capabilities,
      ...(cfg.title ? { title: cfg.title } : {}),
      ...(cfg.persist !== false
        ? { persistence: { version: 1, data: { sessionId: st.nativeId } } }
        : {}),
    })
    await subagents.syncKilledChildren()
    const persistedEst = p
      ? (await readWin({ allowExisting: true, model: modelId() }))
          ?.estimatedTokens
      : undefined
    if (persisted && replayHistory) acpHistory = []
    if (phase === 'buffering') phase = 'loading'
    buffered.splice(0).forEach(enqueueNotif)
    await notifLane
    if (p && replayHistory) {
      const sid = st.nativeId
      const [inbox, subs, rows, tailStep] = await Promise.all([
        bio.readInboxState(brainRoot, sid),
        (opts.readSubagents ?? bio.readSubagents)(brainRoot, sid),
        bio.readTranscriptRows(brainRoot, sid),
        bio.readLastStepIndex(brainRoot, sid).catch(() => -1),
      ])
      runtimeEpoch = brain.computeRuntimeEpoch(
        rows,
        inbox,
        subs,
        Math.max(st.lastKnownStepIndex, tailStep),
        runtimeEpoch,
      )
      ;(subagents.rememberSubagents(subs), await drain())
      const hist = acpHistory ?? []
      acpHistory = null
      const snaps = new Map<string, Readonly<acp.ToolCall>>()
      for (const tid of replayToolIds) {
        const s = timeline.toolCallSnapshot(tid)
        if (s) snaps.set(tid, s)
      }
      const r = projectReplayHistory({
        sessionId: id,
        rows,
        inbox,
        subagents: subs,
        acpHistory: hist,
        acpToolCallIds: [...replayToolIds],
        acpToolSnapshots: snaps,
        acpResultProvided: (tid) => timeline.hasToolResult(tid),
        mcpServerNames: mcpServers,
      })
      recordStep(r.lastKnownStepIndex)
      for (const e of r.entries)
        (await subagents.waitCurrentReady(), emitItem(e.item, e.timestamp))
      replayToolIds.clear()
      await subagents.waitNestedReady()
      await subagents.syncKilledChildren(subs)
      await Promise.all(subagents.cancelRunning())
    } else if (p) {
      await updateEpoch()
      recordStep(runtimeEpoch?.afterStepIndex ?? -1)
    }
    ;(await configure(cfg, p ? 'restore' : 'open'), await drain())
    if (p && usage.contextWindowUsedTokens === undefined) {
      const snap = await bio
        .readLatestStepUsage(brainRoot, st.nativeId)
        .catch(UNDEF)
      if (
        !(snap?.lastStepUsage && pubStep(snap.lastStepUsage)) &&
        persistedEst !== undefined
      )
        publishUsage({ contextWindowUsedTokens: persistedEst })
    }
    if (emittedCmds === undefined && !unavail()) await this.waitForCommands()
    ;(checkOpen('ready'), (phase = 'ready'))
    if (deferredUsage) publishUsage({})
    emit({ type: 'session.ready', requestId: input.requestId })
  }
  async function prompt(input: In<'session.prompt'>) {
    const p = input.prompt,
      cid = p.clientMessageId,
      pi = p.input
    if (prompts.has(cid)) return
    if (p.clearPendingPermissions) cancelPerms()
    assertReady()
    if (st.activeTurn) throw new Error('Session already has an active turn')
    if (p.delivery === 'steer' || p.outputSchema)
      throw new Error('Steering and output schemas are not supported')
    if (spawnCwd !== cwd)
      throw new Error(`Working directory does not exist: ${cwd}`)
    const blocks: acp.ContentBlock[] =
      pi.type === 'command'
        ? [{ type: 'text', text: `/${pi.name} ${pi.arguments}`.trim() }]
        : pi.content.map(M.promptContent)
    const turnId = randomUUID(),
      turn = newTurn(turnId),
      sig = turn.abort.signal
    ;((st.activeTurn = turn),
      C.setBounded(prompts, cid, true, 1000),
      timeline.boundary())
    const text = blocks
      .map((c) => (c.type === 'text' ? c.text : '[image]'))
      .join('\n')
    emitTimeline({
      type: 'user_message',
      id: `${id}:user:${cid}`,
      text,
      clientMessageId: cid,
    })
    emit({
      type: 'session.prompt_result',
      clientMessageId: cid,
      result: { type: 'turn', turnId },
    })
    emit({ type: 'session.turn', turnId, state: 'started' })

    const { nativeId } = st
    let minStep = -1,
      wokeUp = false
    let watcher: brain.ForegroundWatcher | undefined,
      tt = transport
    let rpcUsage: acp.Usage | null | undefined
    let lastStep: M.StepUsage | undefined, wakeUsage: M.StepUsage | undefined
    let finish: { status: TurnStatus; error?: string } | undefined
    const live = () =>
      st.activeTurn === turn && !isClosing() && st.nativeId === nativeId
    const cur = () => live() && transport === tt
    const stopW = () => watcher?.stop()
    sig.addEventListener('abort', stopW, { once: true })
    const finalizeUsage = async (isErr: boolean) => {
      stopW()
      if (!turn.running || isClosing()) return
      ;(await interrupting?.catch(NOOP), await drain())
      if (live()) {
        await watcher?.drain().catch(NOOP)
        const tail = await bio
          .readLatestStepUsage(brainRoot, nativeId, minStep)
          .catch(UNDEF)
        if (tail && tail.lastStepIndex >= (watcher?.usage.latestStep ?? -1)) {
          recordStep(tail.lastStepIndex)
          if (tail.lastStepUsage) lastStep = tail.lastStepUsage
        }
        lastStep ??= watcher?.usage.latest
      }
      const est = (await readWin().catch(UNDEF))?.estimatedTokens ?? turn.est
      const preserve = turn.gotCtx && !wokeUp
      const fbEst = !preserve && !lastStep ? est : undefined
      if (rpcUsage || wakeUsage) {
        const next = M.promptUsage(rpcUsage, {
          preserveContext: preserve,
          lastStep,
          wakeup: wakeUsage,
        })
        if (fbEst !== undefined) next.contextWindowUsedTokens ??= fbEst
        publishUsage(next)
      } else if (lastStep && !preserve && (!isErr || cur())) pubStep(lastStep)
      else if (fbEst !== undefined)
        publishUsage({ contextWindowUsedTokens: fbEst })
      else if (!isErr || cur()) syncWindow()
    }
    try {
      ;(await waitForRuntimeReady(sig), sig.throwIfAborted())
      ;((tt = transport), (turn.running = true))
      const [readStep, stepBase] = await Promise.all([
        bio.readLastStepIndex(brainRoot, nativeId).catch(() => -1),
        db.captureConversationStepBaseline(brainRoot, nativeId),
      ])
      st.lastKnownStepIndex = minStep = Math.max(
        st.lastKnownStepIndex,
        runtimeEpoch?.afterStepIndex ?? -1,
        readStep,
      )
      sig.throwIfAborted()
      const obsBase = {
        minStepIndex: minStep,
        pollIntervalMs: opts.observationPollIntervalMs,
        onStep: recordStep,
      }
      let settling = false
      turn.watcher = watcher = brain.watchForegroundTranscript({
        ...obsBase,
        root: brainRoot,
        nativeId,
        sessionId: id,
        reader: opts.createTranscriptReader?.(),
        isCurrent: () => cur() && !settling,
        onUsage: (u) => (turn.gotCtx ? false : void pubStep(u)),
        onItem: emitItem,
      })
      let rpcRes: RpcRes | null = null
      const pendingRpc = tt.rpc
        .prompt({ sessionId: nativeId, prompt: blocks })
        .then(
          (v) => (
            cur() && (turn.inSettle = true),
            (rpcRes = { ok: true, value: v })
          ),
          (error) => (rpcRes = { ok: false, error }),
        )
      turn.rpc = { t: tt, done: pendingRpc.then(NOOP) }
      let res = await rt.raceAbort(pendingRpc, sig).catch(() => null)
      if (!res) {
        if (isClosing()) throw sig.reason
        await interrupting
        if (isClosing()) throw sig.reason
        if (!(res = rpcRes)) {
          if (failure) throw failure
          if (tt.closed || transport !== tt) {
            sig.throwIfAborted()
            throw new Error('ACP runtime closed during prompt')
          }
          res = await pendingRpc
        }
      }
      turn.rpc = null
      if (!res.ok) throw res.error
      const result = res.value,
        sr = result.stopReason
      ;(watcher.stop(), await drain())
      if (!cur() && !sig.aborted)
        throw new Error('ACP runtime replaced during turn')
      rpcUsage = M.hasPositivePromptUsage(result.usage)
        ? result.usage
        : undefined
      let status: TurnStatus =
        sr === 'cancelled'
          ? 'canceled'
          : sr === 'refusal'
            ? 'failed'
            : 'completed'
      let turnError: string | undefined
      const readHidden = () =>
        db.readConversationStepError(brainRoot, nativeId, stepBase, sr)
      if (sr === 'refusal')
        turnError = (await readHidden()) ?? 'Request was refused.'
      else if (status === 'completed') {
        settling = turn.inSettle = true
        const el = turn.elicitations
        const r = await brain.settleBrainTurn(
          brainRoot,
          nativeId,
          id,
          emitItem,
          {
            ...obsBase,
            signal: sig,
            reader: opts.createTranscriptReader?.(),
            seenCheckpoints: watcher.seenCheckpoints,
            mcpServerNames: mcpServers,
            onSubagents: subagents.rememberSubagents,
            foregroundText: turn.fgText,
            foregroundToolCallIds: turn.fgTools,
            hasPostRpcAcp: () => turn.postRpc,
            runtimeEpoch,
            readHiddenError: readHidden,
            acpToolCallIds: turn.toolCallIds,
            drainAcp: drain,
            toolSnapshot: (k) => timeline.toolCallSnapshot(k),
            hasToolResult: (k) => timeline.hasToolResult(k),
            onUsage: (u, w) =>
              !cur() || (turn.gotCtx && !w) ? false : void pubStep(u),
            deniedToolCallIds: turn.denied,
            shouldUpdateTool: ({ id: tid, name, detail }) => {
              const k =
                detail.type === 'sub_agent' ? detail.childSessionId : undefined
              return (
                timeline.isRunning(tid) ||
                (k !== undefined &&
                  subagents.canLinkChild(k, nativeId, name) &&
                  (!subagents.hasChild(k) || subagents.isChildResumable(k)))
              )
            },
            transcriptGraceMs: turn.gotOut ? 2000 : 0,
            stallTimeoutMs: opts.stallTimeoutMs,
            retryTimeoutMs: opts.retryTimeoutMs,
            isWaitingOnUser: () => permsMap.size > 0,
            takeQuestionAnswer: (qs, w, k) => {
              const i = el.findIndex(
                (e) =>
                  e.wokeUp === w &&
                  (!k || !e.callId || e.callId === k) &&
                  Q.sameNormalizedQuestions(e.questions, qs),
              )
              return i >= 0 ? el.splice(i, 1)[0] : undefined
            },
            isWakeupQuestionDeclined: () => turn.declinedWake,
          },
        )
        await subagents.syncKilledChildren()
        status = r.status
        turnError = r.error
        lastStep = r.lastStepUsage
        wakeUsage = r.wakeupUsage
        wokeUp = !!r.wokeUp
        if (!sig.aborted && !unavail()) {
          if (status === 'failed') await subagents.flushActive()
          if (
            r.stalled ||
            (status === 'failed' &&
              (subagents.hasRunningChildren() ||
                (await hasBgWork().catch(FALSE))))
          )
            await interrupt().catch(NOOP)
          if (status === 'completed') {
            const err =
              (await readHidden()) ??
              (sr === 'end_turn'
                ? extractSilentExecutorError(turn.lastText)
                : undefined)
            if (err) ((status = 'failed'), (turnError = err))
          }
        }
      }
      if (turn.declinedWake && !sig.aborted)
        (await interrupt(), (status = 'canceled'))
      await finalizeUsage(false)
      if (!isClosing() && failure) throw exitedErr(failure)
      if (sig.aborted) {
        if (!isUserCancel(sig)) sig.throwIfAborted()
        if (status !== 'failed') status = 'canceled'
      }
      finish = { status, error: turnError }
    } catch (error) {
      const restartErr = isClosing()
        ? undefined
        : await interrupting?.then(UNDEF, (e: unknown) => e)
      await finalizeUsage(true)
      finish =
        !failure && !restartErr && isUserCancel(sig)
          ? { status: 'canceled' }
          : {
              status: 'failed',
              error: C.formatErrorMessage(failure ?? restartErr ?? error),
            }
    } finally {
      ;(sig.removeEventListener('abort', stopW), stopW())
      if (st.activeTurn === turn) {
        const clear = () =>
          st.activeTurn === turn &&
          ((st.activeTurn = null), timeline.boundary())
        cancelPerms()
        if (finish) finishTurn(turnId, finish.status, finish.error, clear)
        clear()
      }
    }
  }
  function close(): Promise<void> {
    if (closing) return closing
    const turn = st.activeTurn
    ;((phase = 'closing'), transportGen++)
    ;(turn?.watcher?.stop(), turn?.abort.abort(), wakeCmds())
    return (closing = (async () => {
      ;(cancelPerms(), subagents.closeAll())
      if (turn) finishTurn(turn.id, 'canceled')
      else terminalize('canceled')
      phase = 'silenced'
      const disp =
        !persisted &&
        (config?.persist === false || prompts.size === 0) &&
        C.sessionIdPattern.test(st.nativeId)
      if (disp) await rt.closeDisposableSession(transport, st.nativeId)
      const cleaned = await transport.close().then(TRUE, FALSE)
      if (disp && cleaned)
        await pf.removeSessionArtifacts(appData, st.nativeId).catch(NOOP)
    })())
  }
  transport = spawnRuntime(skipPerms)
  const onAbort = () => void transport.close().catch(NOOP)
  closeSignal?.addEventListener('abort', onAbort, { once: true })
  try {
    initialized = await rt.initializeAcp(transport, closeSignal)
  } catch (e) {
    await transport.close().catch(NOOP)
    throw e
  } finally {
    closeSignal?.removeEventListener('abort', onAbort)
  }
  async function handle(input: SessionReq) {
    if (input.type === 'session.prompt') return prompt(input)
    if (input.type === 'session.permission')
      return resolvePerm(input.permissionId, input.response)
    if (input.type === 'session.can_stop_runtime')
      return emit({
        type: input.type,
        requestId: input.requestId,
        canStop: await canStop(),
      })
    if (input.type === 'session.configure') {
      assertReady()
      if (st.activeTurn) throw new Error(BUSY_CFG)
      await runControl(async () => {
        if (st.activeTurn?.running) throw new Error(BUSY_CFG)
        await configure(input.changes)
      })
    } else if (input.type === 'session.interrupt') await interrupt()
    else throw new Error(`Unsupported operation: ${input.type}`)
    opts.emit({ type: 'request.completed', requestId: input.requestId })
  }
  const api = {
    id,
    brainRoot,
    timeline,
    state: st,
    opened: false,
    closedEmitted: false,
    get transport() {
      return transport
    },
    isClosing,
    drain,
    publishUsage,
    waitForCommands,
    waitForRuntimeReady,
    open,
    handle,
    close,
  }
  return api
}

type Session = Awaited<ReturnType<typeof createSession>>
type Opening = { promise: Promise<Session>; abort: AbortController }

export class SessionManager {
  private sessions = new Map<string, Session>()
  private opening = new Map<string, Opening>()
  private transports = new rt.TransportTracker()
  private closed = false
  private ac = new AbortController()
  private readonly opts: SessionOptions
  constructor(opts: SessionOptions) {
    this.opts = opts
  }
  start(
    id: string,
    cwd: string,
    config?: P.ProviderSessionConfig,
    o?: { allowMissingCwd?: boolean },
    signal?: AbortSignal,
  ) {
    if (this.closed) throw new Error(CLOSED)
    const sig = signal
      ? AbortSignal.any([this.ac.signal, signal])
      : this.ac.signal
    return createSession(
      id,
      cwd,
      config,
      this.opts,
      this.transports,
      o?.allowMissingCwd,
      sig,
    )
  }
  private emitClosed(s: Session) {
    if (!s.opened || s.closedEmitted) return
    s.closedEmitted = true
    this.opts.emit({ type: 'session.closed', sessionId: s.id })
  }
  async handle(input: P.ProviderInput) {
    const { emit } = this.opts
    if (input.type === 'session.open') {
      const sid = input.sessionId,
        cfg = input.config
      if (this.sessions.has(sid) || this.opening.has(sid))
        throw new Error('Session already open')
      const abort = new AbortController()
      const promise = this.start(
        sid,
        cfg.cwd,
        cfg,
        { allowMissingCwd: !!input.persistence },
        abort.signal,
      )
      this.opening.set(sid, { promise, abort })
      try {
        const s = await promise
        if (this.closed || abort.signal.aborted || s.isClosing()) {
          await s.close().catch(NOOP)
          throw new Error(this.closed ? CLOSED : CLOSED_BEFORE_OPEN)
        }
        this.sessions.set(sid, s)
        try {
          await s.open(input, () => this.closed)
        } catch (err) {
          ;(this.sessions.delete(sid), await s.close())
          if (!s.opened || s.closedEmitted) throw err
          emit({
            type: 'request.failed',
            requestId: input.requestId,
            error: { message: C.formatErrorMessage(err) },
          })
          this.emitClosed(s)
          throw new ReportedRequestError(err)
        }
      } finally {
        this.opening.delete(sid)
      }
      return
    }
    if (!('sessionId' in input))
      throw new Error(`Unsupported operation: ${input.type}`)
    if (input.type === 'session.close') {
      const existing = this.sessions.get(input.sessionId)
      const pending = existing ? undefined : this.opening.get(input.sessionId)
      if (!existing && !pending) throw new Error('Session is not open')
      pending?.abort.abort(new Error(CLOSED_BEFORE_OPEN))
      const s = existing ?? (await pending!.promise.catch(UNDEF))
      if (s) (await s.close(), this.sessions.delete(s.id), this.emitClosed(s))
      return emit({ type: 'request.completed', requestId: input.requestId })
    }
    const s = this.sessions.get(input.sessionId)
    if (!s) throw new Error('Session is not open')
    return s.handle(input)
  }
  async close() {
    ;((this.closed = true), this.ac.abort(new Error(CLOSED)))
    for (const s of await Promise.all(
      [...this.opening.values()].map((o) => o.promise.catch(UNDEF)),
    ))
      if (s) this.sessions.set(s.id, s)
    await Promise.all([...this.sessions.values()].map((s) => s.close()))
    await this.transports.closeAll()
  }
}
