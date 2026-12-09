import { z } from 'zod'
import type * as acp from '@agentclientprotocol/sdk/unstable'
import type * as p from '@getpaseo/plugin/server/provider'
import * as c from './common.ts'
import { toolDisplayName } from './permissions.ts'
import { normalizeAskQuestionInput } from './questions.ts'

export const FULL_ACCESS_MODE_ID = 'full-access'
type ModeVis = Pick<p.ProviderMode, 'icon' | 'colorTier' | 'isUnattended'>
const MODE_VISUALS = new Map<string, ModeVis>([
  ['default', { icon: 'Shield', colorTier: 'safe' }],
  ['auto', { icon: 'ShieldCheck', colorTier: 'moderate' }],
  ['accept-edits', { icon: 'ShieldPlus', colorTier: 'moderate' }],
  ['plan', { icon: 'ShieldEllipsis', colorTier: 'planning' }],
])
const FULL_MODE: p.ProviderMode = {
  id: FULL_ACCESS_MODE_ID,
  label: 'Full Access',
  description: 'Approve file edits, commands and tool requests without asking.',
  icon: 'ShieldOff',
  colorTier: 'dangerous',
  isUnattended: true,
}
const NATIVE_KINDS = new Map<string, acp.ToolCall['kind']>(
  Object.entries({
    other: 'invoke_subagent send_message ask_question update_steps',
    execute: 'run_command',
    read: 'read_file view_file',
    edit: 'write_file write_to_file create_file edit_file replace_file_content multi_replace_file_content',
    fetch: 'read_url_content',
    search: 'grep_search find_by_name glob search_web web_search',
  }).flatMap(([k, ns]) =>
    ns.split(' ').map((n) => [n, k as acp.ToolCall['kind']]),
  ),
)
const STEP_MARKERS = new Map(
  'pending:[ ],in_progress:[-],done:[x],skipped:[~],failed:[!]'
    .split(',')
    .map((s) => s.split(':') as [string, string]),
)
type Detail = p.ProviderToolCallDetail
type JsonValue = Extract<Detail, { type: 'unknown' }>['input']
type ToolLike = Partial<acp.ToolCall> | acp.ToolCallUpdate
const CID_RE = /(?:conversationId|conversation_id)["\s:=]+([a-f0-9-]{36})/i
const HDR_RE =
  /^(?:Created At:[^\n]*\n)?(?:Completed At:[^\n]*\n)?Showing lines (\d+)-(\d+) of \d+\r?\n/
const SEARCH_KINDS: [RegExp, 'grep' | 'glob' | 'web_search'][] = [
  [/grep/, 'grep'],
  [/find_by_name|glob/, 'glob'],
  [/search_web|web_search/, 'web_search'],
]
function sanitizeJson(v: unknown, seen = new WeakSet<object>()): JsonValue {
  if (v === null || typeof v === 'boolean' || typeof v === 'string') return v
  if (typeof v === 'number') return Number.isFinite(v) ? v : null
  if (typeof v !== 'object' || seen.has(v)) return null
  seen.add(v)
  try {
    return Array.isArray(v)
      ? v.map((x) => sanitizeJson(x, seen))
      : Object.fromEntries(
          Object.entries(v).flatMap(([k, x]) =>
            x === undefined ? [] : [[k, sanitizeJson(x, seen)]],
          ),
        )
  } finally {
    seen.delete(v)
  }
}
const contentText = (t: ToolLike) =>
  t.content
    ?.flatMap((x) =>
      x.type === 'content' && x.content.type === 'text' && x.content.text
        ? [x.content.text]
        : [],
    )
    .join('\n') || undefined
function nonEmptyRawOutput(raw: unknown) {
  if (typeof raw === 'string') return raw.trim() ? raw : undefined
  if (raw == null || raw === '') return undefined
  const o = c.record(raw)
  const ks = Object.keys(o)
  return !ks.length || (ks.length === 1 && o.output === '')
    ? undefined
    : JSON.stringify(sanitizeJson(raw))
}
const isTerminal = (s: unknown) =>
  /^(?:completed|failed|cancell?ed)$/.test(String(s ?? ''))
function cleanReadOutput(out?: string) {
  const hdr = out?.match(HDR_RE)
  const body = hdr ? out!.slice(hdr[0].length) : out
  const ls = body?.split('\n') ?? []
  const re = /^\d+:(?: |$)/
  const numd =
    body && ls.every((l, i) => (i === ls.length - 1 && !l) || re.test(l))
  return {
    content: numd ? ls.map((l) => l.replace(re, '')).join('\n') : body,
    startLine: hdr ? +hdr[1] : undefined,
    endLine: hdr ? +hdr[2] : undefined,
  }
}
const isPlanSw = (n?: string, t?: string | null, k?: string | null) =>
  /^(?:exit_plan_mode|switch_mode)$/.test(c.classifyPlanModeTool(n, t, k) ?? '')
const okPlanK = (k?: string | null) =>
  k == null || k === 'other' || k === 'switch_mode'
export function stripToolSummary(v: unknown): unknown {
  const o = c.record(v)
  if (typeof o.toolSummary !== 'string' || !Object.hasOwn(o, 'toolSummary'))
    return v
  const { toolSummary: _, ...rest } = o
  return rest
}
export const mergeSubagentChildId = (d: Detail, fb: Detail) =>
  d.type === 'sub_agent' &&
  fb.type === 'sub_agent' &&
  !d.childSessionId &&
  fb.childSessionId
    ? { ...d, childSessionId: fb.childSessionId }
    : d
export function toolDetail(tool: ToolLike): Detail {
  const inp = c.record(tool.rawInput)
  const get = (k: string, o = inp) => c.pickStr(o, ...k.split(' '))
  const out =
    typeof tool.rawOutput === 'string'
      ? tool.rawOutput
      : (contentText(tool) ?? nonEmptyRawOutput(tool.rawOutput))
  const exp = c.str(c.record(tool).name)
  const rawName = c.cleanToolName(exp ?? tool.title ?? '')
  const unw = c.normalizeToolCandidate(exp, tool.title).toLowerCase()
  const name =
    exp === undefined && NATIVE_KINDS.has(unw) ? unw : rawName.toLowerCase()
  const kind =
    NATIVE_KINDS.get(name) ?? (exp === undefined ? tool.kind : undefined)
  const qs = c.isAskQuestionName(name) ? normalizeAskQuestionInput(inp) : []
  if (qs.length) {
    const fmt = (q: (typeof qs)[number]) =>
      [q.question, ...q.options.map((o, i) => `  ${i + 1}. ${o.label}`)].join(
        '\n',
      )
    const body = qs.map(fmt).join('\n\n')
    const text = out ? `${body}\n\nAnswer:\n${out}` : body
    return { type: 'plain_text', label: rawName || 'ask_question', text }
  }
  if (name === 'update_steps' && Array.isArray(inp.steps) && inp.steps.length) {
    const ls = inp.steps.map((e) => {
      const s = c.record(e)
      const [t, m] = [c.text(s.title), STEP_MARKERS.get(c.str(s.status) ?? '')]
      return t && m ? `${m} ${t}` : undefined
    })
    if (ls.every((l) => l !== undefined))
      return { type: 'plain_text', label: 'Steps', text: ls.join('\n') }
  }
  const cmd = kind === 'execute' && get('CommandLine command')
  if (cmd) {
    const m = out?.match(/Command exited with code (\d+)/)
    const ec =
      c.num(c.record(tool.rawOutput).exitCode) ?? (m ? +m[1] : undefined)
    return {
      type: 'shell',
      command: cmd,
      cwd: get('Cwd cwd'),
      output: out,
      ...(ec !== undefined && { exitCode: ec }),
    }
  }
  const url = kind === 'fetch' && get('Url url')
  if (url) return { type: 'fetch', url, ...(out && { result: out }) }
  if (name === 'invoke_subagent' || name === 'send_message') {
    const rec = c.str(inp.Recipient)
    const cid =
      get('conversationId conversation_id', c.record(tool.rawOutput)) ??
      out?.match(CID_RE)?.[1] ??
      (rec && c.sessionIdPattern.test(rec) ? rec : undefined)
    return {
      type: 'sub_agent',
      description: get('Prompt Task task Message message'),
      subAgentType: get('Role TypeName Name name Recipient'),
      childSessionId: cid,
      log: out ?? '',
    }
  }
  const planText = isPlanSw(exp, tool.title, tool.kind)
    ? c.text(inp.plan) && c.str(inp.plan)
    : kind === 'edit' && c.record(inp.ArtifactMetadata).RequestFeedback === true
      ? get('Content CodeContent Replacement')
      : undefined
  if (planText) return { type: 'plan', text: planText }
  const fp =
    get('Path TargetFile AbsolutePath file_path path') ??
    tool.locations?.[0]?.path
  const diffs = (tool.content ?? []).filter((x) => x.type === 'diff')
  const diff = diffs[0]
  const chunks = [inp.Edits, inp.ReplacementChunks].find(Array.isArray)
  const nw = get('Content CodeContent')
  const OLD = 'Target TargetContent old_string oldString OldString'
  const hasTgt =
    OLD.split(' ').some((k) => inp[k] !== undefined) ||
    Boolean(chunks) ||
    diffs.length > 1 ||
    diff?.oldText != null
  const isWr =
    /^(?:write_file|write_to_file|create_file)$/.test(name) ||
    (exp === undefined &&
      kind === 'edit' &&
      !hasTgt &&
      (nw !== undefined ||
        (diffs.length === 1 &&
          diff.path &&
          !Object.keys(inp).length &&
          /^file(?:\s|$)/i.test(rawName))))
  const wPath = fp ?? diff?.path
  if (wPath && isWr)
    return {
      type: 'write',
      filePath: wPath,
      content: nw ?? c.str(inp.content) ?? diff?.newText,
    }
  const dPath = diff?.path || fp
  if (dPath && (kind === 'edit' || (!rawName && diff))) {
    const jc = (k: string) =>
      chunks?.map((x) => get(k, c.record(x)) ?? '').join('\n...\n')
    const NEW = 'Replacement ReplacementContent new_string newString NewString'
    return {
      type: 'edit',
      filePath: dPath,
      oldString: diff
        ? diffs.map((d) => d.oldText ?? '').join('\n...\n')
        : (get(OLD) ?? jc('TargetContent Target')),
      newString: diff
        ? diffs.map((d) => d.newText).join('\n...\n')
        : (get(NEW) ?? jc('ReplacementContent Replacement')),
    }
  }
  const q =
    kind === 'search' && get('Query Pattern query pattern SearchDirectory')
  if (q) {
    const tn = SEARCH_KINDS.find(([r]) => r.test(name))?.[1]
    const fps = tool.locations?.map((l) => l.path).filter(Boolean)
    return {
      type: 'search',
      query: q,
      ...(tn && { toolName: tn }),
      content: out,
      ...(fps?.length && { filePaths: fps }),
    }
  }
  if (fp && kind === 'read') {
    const { content, startLine: sl, endLine: el } = cleanReadOutput(out)
    const [s, e] = [c.num(inp.StartLine) ?? sl, c.num(inp.EndLine) ?? el]
    const offset =
      ['offset', 'StartLine', 'ByteOffset', 'ContentOffset']
        .map((k) => c.num(inp[k]))
        .find((v) => v !== undefined) ?? sl
    const limit =
      c.num(inp.limit) ??
      (s !== undefined && e !== undefined ? Math.max(1, e - s + 1) : undefined)
    return { type: 'read', filePath: fp, content, offset, limit }
  }
  const ro =
    tool.rawOutput !== undefined ? tool.rawOutput : (tool.content ?? null)
  return {
    type: 'unknown',
    input: sanitizeJson(stripToolSummary(tool.rawInput ?? null)),
    output: sanitizeJson(ro),
  }
}

const optStr = z.string().optional()
export const nativeModelsSchema = z.object({
  currentModelId: optStr,
  availableModels: z.array(
    z.object({ modelId: z.string(), name: optStr, description: optStr }),
  ),
})
export type SessionMetadata = Pick<acp.NewSessionResponse, 'configOptions'> & {
  models?: z.infer<typeof nativeModelsSchema>
  fullAccess?: boolean
}
const EFFORTS = 'low:Low medium:Medium high:High xhigh:Extra max:Max'
  .split(' ')
  .map((s) => s.split(':'))
function parseEffort(id: string, ids: readonly string[]) {
  const stem = id.endsWith('-effort') ? id.slice(0, -7) : id
  const e = ids.find(
    (x) => stem.length > x.length + 1 && stem.endsWith(`-${x}`),
  )
  return e ? { base: stem.slice(0, -e.length - 1), effort: e } : undefined
}
type SelectOpt = Extract<acp.SessionConfigOption, { type: 'select' }>
const selectOpt = (r: SessionMetadata, k: string) =>
  r.configOptions?.find(
    (o): o is SelectOpt =>
      o.type === 'select' && (o.category === k || o.id === k),
  )
export const currentModelId = (r: SessionMetadata) =>
  selectOpt(r, 'model')?.currentValue ?? r.models?.currentModelId
export const currentNativeMode = (r: SessionMetadata) =>
  selectOpt(r, 'mode')?.currentValue

export function configState(res: SessionMetadata): p.ProviderConfigState {
  const [model, th, mode] = ['model', 'thought_level', 'mode'].map((k) =>
    selectOpt(res, k),
  )
  const choices = (o?: SelectOpt) =>
    o?.options
      .flatMap((v) => ('group' in v ? v.options : [v]))
      .map(({ value: id, name: label, description: d }) => ({
        id,
        label,
        description: d ?? undefined,
      })) ?? []
  const tOpts = choices(th)
  const known = [
    ...EFFORTS.map(
      ([id, label]) => tOpts.find((o) => o.id === id) ?? { id, label },
    ),
    ...tOpts.filter((o) => !EFFORTS.some(([id]) => id === o.id)),
  ]
  const ids = known.map((o) => o.id).sort((a, b) => b.length - a.length)
  const avail = res.models?.availableModels
  const byBase = new Map<string, Set<string>>()
  const seen = new Map<string, string | undefined>()
  for (const { modelId: id, description: d } of avail ?? []) {
    if (!seen.has(id) || d) seen.set(id, d)
    const h = parseEffort(id, ids)
    if (h) byBase.set(h.base, (byBase.get(h.base) ?? new Set()).add(h.effort))
  }
  const curId = currentModelId(res),
    tv = th?.currentValue
  const raw = model
    ? choices(model)
    : (avail?.map(({ modelId: id, name, description }) => ({
        id,
        label: name ?? id,
        description,
      })) ?? [])
  const models = raw.map((m) => {
    const off = byBase.get(m.id)
    const eff = parseEffort(m.id, ids)
      ? []
      : avail && (seen.has(m.id) || off?.size)
        ? known.filter((o) => off?.has(o.id))
        : tOpts
    const def = [m.id === curId ? tv : '', 'medium', eff[0]?.id].find(
      (x) => x && eff.some((o) => o.id === x),
    )
    return {
      ...m,
      description: m.description ?? seen.get(m.id),
      thinkingOptions: eff,
      ...(def && { defaultThinkingOptionId: def }),
    }
  })
  const curTh = th
    ? (models.find((m) => m.id === curId)?.thinkingOptions ?? tOpts)
    : []
  return {
    model: curId,
    mode: res.fullAccess ? FULL_ACCESS_MODE_ID : mode?.currentValue,
    thinkingOption: curTh.some((o) => o.id === tv) ? tv : undefined,
    models,
    modes: [
      ...choices(mode)
        .filter((m) => m.id !== FULL_ACCESS_MODE_ID)
        .map((m) => ({ ...m, ...MODE_VISUALS.get(m.id) })),
      FULL_MODE,
    ],
    thinkingOptions: curTh,
  }
}

export function promptContent(b: p.ProviderContent): acp.ContentBlock {
  if (b.type === 'image')
    return { type: 'image', data: b.data, mimeType: b.mimeType }
  const txt = (text: string) => ({ type: 'text', text }) as const
  const join = (...ps: (string | null | undefined)[]) =>
    txt(ps.filter(Boolean).join('\n'))
  if (b.type === 'text') {
    const res = 'externalResource' in b ? b.externalResource : undefined
    const title = 'title' in b ? c.text(b.title) : undefined
    if (!res && !title) return txt(b.text)
    return join(
      res ? `${res.providerLabel} ${res.identifier}: ${res.title}` : title,
      res && title && title !== res.title ? title : undefined,
      res?.url,
      b.text,
    )
  }
  if (b.type === 'uploaded_file')
    return txt(
      `Attached file: ${b.fileName} (${b.mimeType}, ${b.size} bytes)\nPath: ${b.path}`,
    )
  if (b.type === 'review') {
    const hdr = `Code review: ${b.cwd} (${b.mode}${b.baseRef ? `, base: ${b.baseRef}` : ''})`
    const body = b.comments.map(
      (x) =>
        `${x.filePath}:${x.lineNumber} (${x.side})\n${x.body}\n${x.context.hunkHeader}\n${x.context.lines.map((l) => l.content).join('\n')}`,
    )
    return txt([hdr, ...body].join('\n\n'))
  }
  return join(
    `${b.type} #${b.number}: ${b.title}`,
    b.url,
    'projectPath' in b ? b.projectPath : undefined,
    'baseRefName' in b
      ? `${b.headRefName ?? '?'} → ${b.baseRefName ?? '?'}`
      : undefined,
    b.body,
  )
}
export function contextUsage(u: acp.UsageUpdate): p.ProviderUsage | undefined {
  if (!c.nonnegative(u.used) || !c.nonnegative(u.size) || !u.size) return
  return {
    contextWindowUsedTokens: u.used,
    contextWindowMaxTokens: u.size,
    ...(u.cost?.currency === 'USD' &&
      c.nonnegative(u.cost.amount) && { totalCostUsd: u.cost.amount }),
  }
}
export type StepUsage = {
  inputTokens: number
  outputTokens: number
  cachedReadTokens: number
  cachedWriteTokens?: number
}
export const stepContextTokens = (u: StepUsage) =>
  u.inputTokens +
  u.cachedReadTokens +
  (u.cachedWriteTokens ?? 0) +
  u.outputTokens
export function addStepUsage(a: StepUsage | undefined, b: StepUsage) {
  const cw = (a?.cachedWriteTokens ?? 0) + (b.cachedWriteTokens ?? 0)
  return {
    inputTokens: (a?.inputTokens ?? 0) + b.inputTokens,
    outputTokens: (a?.outputTokens ?? 0) + b.outputTokens,
    cachedReadTokens: (a?.cachedReadTokens ?? 0) + b.cachedReadTokens,
    ...(cw > 0 && { cachedWriteTokens: cw }),
  }
}
const U_KEYS = 'input output cachedRead cachedWrite thought total'
  .split(' ')
  .map((k) => `${k}Tokens`)
export const hasPositivePromptUsage = (u?: acp.Usage | null) =>
  Boolean(u && U_KEYS.some((k) => (c.num(c.record(u)[k]) ?? 0) > 0))
type PUsageOpts = {
  preserveContext?: boolean
  lastStep?: StepUsage
  wakeup?: StepUsage
}
export function promptUsage(
  usage?: acp.Usage | null,
  opts?: PUsageOpts,
): p.ProviderUsage {
  const raw = c.record(hasPositivePromptUsage(usage) ? usage : undefined)
  if (!Object.keys(raw).length && !opts?.lastStep && !opts?.wakeup) return {}
  const sum = (k: 'inputTokens' | 'outputTokens' | 'cachedReadTokens') =>
    c.nonnegative(raw[k])
      ? raw[k] + (opts?.wakeup?.[k] ?? 0)
      : ((opts?.wakeup?.[k] || opts?.lastStep?.[k]) ?? 0)
  const used = opts?.lastStep ? stepContextTokens(opts.lastStep) : undefined
  return {
    inputTokens: sum('inputTokens'),
    outputTokens: sum('outputTokens'),
    cachedInputTokens: sum('cachedReadTokens'),
    ...(used && !opts?.preserveContext && { contextWindowUsedTokens: used }),
  }
}

type MsgType = 'user_message' | 'assistant_message' | 'reasoning'
const CHUNK_TYPES = new Map<string, MsgType>([
  ['user_message_chunk', 'user_message'],
  ['agent_message_chunk', 'assistant_message'],
  ['agent_thought_chunk', 'reasoning'],
])
type ChunkUpd = Extract<
  acp.SessionUpdate,
  {
    sessionUpdate:
      'user_message_chunk' | 'agent_message_chunk' | 'agent_thought_chunk'
  }
>
type MsgItem = Extract<p.ProviderTimelineItem, { type: MsgType }>
type ToolItem = Extract<p.ProviderTimelineItem, { type: 'tool_call' }>
type ToolSnap = { acp: acp.ToolCall; hasRes: boolean; bOut?: unknown }
const withSt = (
  b: Omit<ToolItem, 'status' | 'error'>,
  st: ToolItem['status'],
  err: string,
): ToolItem =>
  st === 'failed'
    ? { ...b, status: 'failed', error: err }
    : { ...b, status: st, error: null }
/** Assemble full snapshots and terminalize tools whose final native update is absent. */
export class Timeline {
  private seq = 0
  private msg?: MsgItem
  private tools = new Map<string, ToolSnap>()
  private running = new Map<string, ToolItem>()
  private prefix: string
  private mcp: readonly string[]
  constructor(prefix: string, mcpServerNames: readonly string[] = []) {
    this.prefix = prefix
    this.mcp = mcpServerNames
  }
  boundary = () => void (this.msg = undefined)
  track(item: p.ProviderTimelineItem) {
    if (item.type === 'tool_call')
      item.status === 'running'
        ? this.running.set(item.id, item)
        : this.running.delete(item.id)
  }
  toolCallSnapshot = (id: string): Readonly<acp.ToolCall> | undefined =>
    this.tools.get(id)?.acp
  hasToolResult = (id: string) => this.tools.get(id)?.hasRes === true
  isRunning = (id: string) => this.running.has(id)
  recoverToolResult(item: ToolItem, out: unknown): ToolItem {
    const s = this.tools.get(item.callId)
    if (s?.hasRes)
      return {
        ...item,
        detail: mergeSubagentChildId(toolDetail(s.acp), item.detail),
      }
    if (s && out != null) s.bOut = out
    return item
  }
  terminalize(
    status: 'completed' | 'canceled' | 'failed',
    error = 'Tool did not finish',
    denied?: ReadonlySet<string>,
  ) {
    const items = [...this.running.values()].map((item) => {
      const st = item.callId && denied?.has(item.callId) ? 'canceled' : status
      const prev = item.callId ? this.tools.get(item.callId) : undefined
      const as = (
        st === 'canceled' ? 'cancelled' : st
      ) as acp.ToolCall['status']
      if (prev) prev.acp = { ...prev.acp, status: as }
      return withSt(item, st, error)
    })
    this.running.clear()
    return items
  }
  update(
    upd: acp.SessionUpdate,
    denied?: ReadonlySet<string>,
    cancelFail = false,
  ): p.ProviderTimelineItem | undefined {
    const type = CHUNK_TYPES.get(upd.sessionUpdate)
    if (type) {
      const { content: b } = upd as ChunkUpd
      const ch =
        b.type === 'text'
          ? b.text
          : type === 'user_message' && b.type === 'image'
            ? '[image]'
            : undefined
      if (ch === undefined) return
      const cur: MsgItem =
        this.msg?.type === type
          ? this.msg
          : { id: `${this.prefix}:message:${++this.seq}`, type, text: '' }
      const nl =
        type === 'user_message' &&
        cur.text &&
        !cur.text.endsWith('\n') &&
        !ch.startsWith('\n') &&
        (b.type === 'image' || cur.text.endsWith('[image]'))
      return (this.msg = { ...cur, text: cur.text + (nl ? '\n' : '') + ch })
    }
    this.boundary()
    if (upd.sessionUpdate === 'plan')
      return {
        type: 'todo',
        id: `${this.prefix}:plan`,
        items: upd.entries.map(({ content: text, status }) => ({
          text,
          completed: status === 'completed',
          status,
        })),
      }
    const isUpd = upd.sessionUpdate === 'tool_call_update'
    if (upd.sessionUpdate !== 'tool_call' && !isUpd) return
    const prev = isUpd ? this.tools.get(upd.toolCallId) : undefined
    const old = prev?.acp
    const nName = c.str(c.record(upd).name)
    if (!old && isUpd && (upd.status ?? upd.title ?? nName) == null) return
    const keepPl =
      isUpd &&
      old &&
      c.str(c.record(old).name) === undefined &&
      isPlanSw(undefined, old.title, old.kind) &&
      isPlanSw(nName, upd.title, 'switch_mode') &&
      [old.kind, upd.kind].every(okPlanK)
    const m = {
      ...old,
      ...Object.fromEntries(Object.entries(upd).filter(([, v]) => v != null)),
      ...(isUpd &&
        isTerminal(old?.status) &&
        !isTerminal(upd.status) && { status: old!.status }),
      ...(keepPl && { kind: 'switch_mode' as const }),
    } as acp.ToolCall
    const hasRes =
      m.rawOutput != null ||
      (upd.content == null
        ? Boolean(prev?.hasRes)
        : upd.content.length > 0 || isTerminal(m.status))
    const bOut = hasRes ? undefined : prev?.bOut
    const id = m.toolCallId
    c.setBounded(this.tools, id, { acp: m, hasRes, bOut }, 1024)
    const raw = m.status as string | undefined
    const can =
      /^cancell?ed$/.test(raw ?? '') ||
      (raw === 'failed' && (denied?.has(id) || cancelFail))
    const st =
      raw === 'completed'
        ? 'completed'
        : can
          ? 'canceled'
          : raw === 'failed'
            ? 'failed'
            : 'running'
    const base = {
      type: 'tool_call' as const,
      id: `${this.prefix}:tool:${id}`,
      callId: id,
      name: toolDisplayName(m, this.mcp),
      detail: toolDetail(bOut !== undefined ? { ...m, rawOutput: bOut } : m),
    }
    const err =
      contentText(m) ?? nonEmptyRawOutput(m.rawOutput) ?? 'Tool failed'
    const item = withSt(base, st, err)
    return (this.track(item), item)
  }
}
