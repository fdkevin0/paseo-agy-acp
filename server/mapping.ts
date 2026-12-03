import { toolDisplayName } from './mcp.ts'
import { z } from 'zod'
import type {
  SessionUpdate,
  ToolCall,
  ToolCallUpdate,
  SessionConfigOption,
  NewSessionResponse,
  ContentBlock,
  UsageUpdate,
  Usage,
} from '@agentclientprotocol/sdk/unstable'
import type {
  ProviderConfigState,
  ProviderMode,
  ProviderTimelineItem,
  ProviderToolCallDetail,
  ProviderContent,
  ProviderUsage,
} from '@getpaseo/plugin/server/provider'
import {
  classifyPlanModeTool,
  cleanToolName,
  isAskQuestionName,
  normalizeToolCandidate,
  sessionIdPattern,
  setBounded,
  record,
  str,
  num,
  nonnegative,
  text,
} from './common.ts'
import { normalizeAskQuestionInput } from './questions.ts'

export const FULL_ACCESS_MODE_ID = 'full-access'

const modeVisuals: Record<
  string,
  Pick<ProviderMode, 'icon' | 'colorTier' | 'isUnattended'>
> = {
  default: { icon: 'Shield', colorTier: 'safe' },
  auto: { icon: 'ShieldCheck', colorTier: 'moderate' },
  'accept-edits': { icon: 'ShieldPlus', colorTier: 'moderate' },
  plan: { icon: 'ShieldEllipsis', colorTier: 'planning' },
  [FULL_ACCESS_MODE_ID]: {
    icon: 'ShieldOff',
    colorTier: 'dangerous',
    isUnattended: true,
  },
}

function joinChunks(
  chunks: readonly Record<string, unknown>[] | undefined,
  ...keys: string[]
): string | undefined {
  if (!chunks) return undefined
  return chunks
    .map((c) => {
      for (const k of keys) {
        const v = str(c[k])
        if (v !== undefined) return v
      }
      return ''
    })
    .join('\n...\n')
}

const searchToolNames: ReadonlyArray<
  readonly [string, 'grep' | 'glob' | 'web_search']
> = [
  ['grep', 'grep'],
  ['find_by_name', 'glob'],
  ['glob', 'glob'],
  ['search_web', 'web_search'],
  ['web_search', 'web_search'],
]

function extractToolContentText(
  tool: Partial<ToolCall> | ToolCallUpdate,
): string | undefined {
  const joined = tool.content
    ?.map((c) =>
      c.type === 'content' && c.content.type === 'text' ? c.content.text : '',
    )
    .filter(Boolean)
    .join('\n')
  return joined || undefined
}

function cleanReadOutput(output: string | undefined): {
  content: string | undefined
  startLine?: number
  endLine?: number
} {
  if (!output) return { content: output }
  const header = output.match(
    /^(?:Created At:[^\n]*\n)?(?:Completed At:[^\n]*\n)?Showing lines (\d+)-(\d+) of \d+\r?\n/,
  )
  const body = header ? output.slice(header[0].length) : output
  const lines = body.split('\n')
  const numbered =
    lines.length > 0 &&
    lines.every((line, i) =>
      i === lines.length - 1 && line === '' ? true : /^\d+:(?: |$)/.test(line),
    )
  return {
    content: numbered
      ? lines.map((line) => line.replace(/^\d+:(?: |$)/, '')).join('\n')
      : body,
    ...(header
      ? { startLine: Number(header[1]), endLine: Number(header[2]) }
      : {}),
  }
}

type JsonValue = Extract<ProviderToolCallDetail, { type: 'unknown' }>['input']

function sanitizeJsonValue(
  value: unknown,
  seen = new WeakSet<object>(),
): JsonValue {
  if (
    value === null ||
    typeof value === 'boolean' ||
    typeof value === 'string'
  ) {
    return value
  }
  if (typeof value === 'number') {
    return Number.isFinite(value) ? value : null
  }
  if (typeof value !== 'object') {
    return null
  }
  if (seen.has(value)) return null
  seen.add(value)
  try {
    if (Array.isArray(value)) {
      return value.map((item) => sanitizeJsonValue(item, seen))
    }
    const entries: [string, JsonValue][] = []
    for (const [key, entry] of Object.entries(value)) {
      if (entry !== undefined) {
        entries.push([key, sanitizeJsonValue(entry, seen)])
      }
    }
    return Object.fromEntries(entries)
  } finally {
    seen.delete(value)
  }
}

function nonEmptyRawOutput(rawOutput: unknown): string | undefined {
  if (typeof rawOutput === 'string')
    return rawOutput.trim() ? rawOutput : undefined
  if (rawOutput == null || rawOutput === '') return undefined
  const obj = record(rawOutput)
  const keys = Object.keys(obj)
  if (keys.length === 0) return undefined
  if (keys.length === 1 && obj.output === '') return undefined
  return JSON.stringify(sanitizeJsonValue(rawOutput))
}

/** Map native tool arguments and output to Paseo detail cards. */
const canonicalWriteToolPattern = /^(?:write_file|write_to_file|create_file)$/i
// Native identities and ACP kinds declare semantics; argument keys do not.
const nativeToolKinds: Record<string, ToolCall['kind']> = {
  invoke_subagent: 'other',
  send_message: 'other',
  ask_question: 'other',
  update_steps: 'other',
  run_command: 'execute',
  read_file: 'read',
  view_file: 'read',
  write_file: 'edit',
  write_to_file: 'edit',
  create_file: 'edit',
  edit_file: 'edit',
  replace_file_content: 'edit',
  multi_replace_file_content: 'edit',
  read_url_content: 'fetch',
  grep_search: 'search',
  find_by_name: 'search',
  glob: 'search',
  search_web: 'search',
  web_search: 'search',
}
const stepStatusMarkers: Record<string, string> = {
  pending: '[ ]',
  in_progress: '[-]',
  done: '[x]',
  skipped: '[~]',
  failed: '[!]',
}
const TOOL_SNAPSHOT_LIMIT = 1024

function isTerminalToolStatus(status: unknown): boolean {
  return (
    status === 'completed' ||
    status === 'failed' ||
    status === 'canceled' ||
    status === 'cancelled'
  )
}

/** Return a shallow copy omitting agy's display-only `toolSummary` string when present. */
export function stripToolSummary(value: unknown): unknown {
  if (
    value !== null &&
    typeof value === 'object' &&
    !Array.isArray(value) &&
    Object.hasOwn(value, 'toolSummary') &&
    typeof (value as Record<string, unknown>).toolSummary === 'string'
  ) {
    const { toolSummary: _, ...rest } = value as Record<string, unknown>
    return rest
  }
  return value
}

export function toolDetail(
  tool: Partial<ToolCall> | ToolCallUpdate,
): ProviderToolCallDetail {
  const input = record(tool.rawInput)
  const output =
    typeof tool.rawOutput === 'string'
      ? tool.rawOutput
      : (extractToolContentText(tool) ?? nonEmptyRawOutput(tool.rawOutput))
  const explicitRawName = str(record(tool).name)
  const rawName = cleanToolName(explicitRawName ?? tool.title ?? '')
  const unwrappedName = normalizeToolCandidate(
    explicitRawName,
    tool.title,
  ).toLowerCase()
  const name =
    explicitRawName === undefined &&
    Object.hasOwn(nativeToolKinds, unwrappedName)
      ? unwrappedName
      : rawName.toLowerCase()
  const kind = Object.hasOwn(nativeToolKinds, name)
    ? nativeToolKinds[name]
    : explicitRawName === undefined
      ? tool.kind
      : undefined
  if (isAskQuestionName(name)) {
    const questions = normalizeAskQuestionInput(input)
    if (questions.length > 0) {
      const formatted = questions
        .map((q) => {
          const opts = q.options
            .map((o, i) => `  ${i + 1}. ${o.label}`)
            .join('\n')
          return opts ? `${q.question}\n${opts}` : q.question
        })
        .join('\n\n')
      return {
        type: 'plain_text',
        label: rawName || 'ask_question',
        text: output ? `${formatted}\n\nAnswer:\n${output}` : formatted,
      }
    }
  }
  if (
    name === 'update_steps' &&
    Array.isArray(input.steps) &&
    input.steps.length > 0
  ) {
    const lines: string[] = []
    for (const entry of input.steps) {
      const step = record(entry)
      const title = text(step.title)
      const status = str(step.status)
      const marker =
        status && Object.hasOwn(stepStatusMarkers, status)
          ? stepStatusMarkers[status]
          : undefined
      if (!title || !marker) {
        lines.length = 0
        break
      }
      lines.push(`${marker} ${title}`)
    }
    if (lines.length > 0) {
      return {
        type: 'plain_text',
        label: 'Steps',
        text: lines.join('\n'),
      }
    }
  }
  const filePath =
    str(
      input.Path ??
        input.TargetFile ??
        input.AbsolutePath ??
        input.file_path ??
        input.path,
    ) ?? tool.locations?.[0]?.path
  const command = str(input.CommandLine ?? input.command)
  if (kind === 'execute' && command) {
    const exitMatch = output?.match(/Command exited with code (\d+)/)
    const exitCode =
      num(record(tool.rawOutput).exitCode) ??
      (exitMatch ? Number(exitMatch[1]) : undefined)
    return {
      type: 'shell',
      command,
      cwd: str(input.Cwd ?? input.cwd),
      output,
      ...(exitCode !== undefined ? { exitCode } : {}),
    }
  }
  const url = str(input.Url ?? input.url)
  if (kind === 'fetch' && url)
    return { type: 'fetch', url, ...(output ? { result: output } : {}) }
  if (name === 'invoke_subagent' || name === 'send_message') {
    const data = record(tool.rawOutput)
    const childSessionId =
      str(data.conversationId ?? data.conversation_id) ??
      output?.match(
        /(?:conversationId|conversation_id)["\s:=]+([a-f0-9-]{36})/i,
      )?.[1] ??
      (typeof input.Recipient === 'string' &&
      sessionIdPattern.test(input.Recipient)
        ? input.Recipient
        : undefined)
    return {
      type: 'sub_agent',
      description: str(
        input.Prompt ??
          input.Task ??
          input.task ??
          input.Message ??
          input.message,
      ),
      subAgentType: str(
        input.Role ??
          input.TypeName ??
          input.Name ??
          input.name ??
          input.Recipient,
      ),
      childSessionId,
      log: output ?? '',
    }
  }
  const planModeTool = classifyPlanModeTool(
    explicitRawName,
    tool.title,
    tool.kind,
  )
  const planText =
    planModeTool === 'exit_plan_mode' || planModeTool === 'switch_mode'
      ? text(input.plan)
        ? str(input.plan)
        : undefined
      : kind === 'edit' &&
          record(input.ArtifactMetadata).RequestFeedback === true
        ? str(input.Content ?? input.CodeContent ?? input.Replacement)
        : undefined
  if (planText) return { type: 'plan', text: planText }
  const diffs =
    tool.content?.filter(
      (
        c,
      ): c is Extract<
        NonNullable<ToolCall['content']>[number],
        { type: 'diff' }
      > => c.type === 'diff',
    ) ?? []
  const diff = diffs[0]
  const nativeWriteContent = str(input.Content ?? input.CodeContent)
  const writeContent = nativeWriteContent ?? str(input.content)
  const hasEditTarget =
    input.Target !== undefined ||
    input.TargetContent !== undefined ||
    input.old_string !== undefined ||
    input.oldString !== undefined ||
    input.OldString !== undefined ||
    Array.isArray(input.Edits) ||
    Array.isArray(input.ReplacementChunks) ||
    diffs.length > 1 ||
    diff?.oldText != null
  const isCanonicalWrite = canonicalWriteToolPattern.test(name)
  const isUnnamedWriteFallback =
    explicitRawName === undefined &&
    kind === 'edit' &&
    !hasEditTarget &&
    (nativeWriteContent !== undefined ||
      (diffs.length === 1 &&
        Boolean(diff.path) &&
        diff.oldText == null &&
        Object.keys(input).length === 0 &&
        /^file(?:\s|$)/i.test(rawName)))
  if (
    (filePath || (diff?.type === 'diff' && diff.path)) &&
    (isCanonicalWrite || isUnnamedWriteFallback)
  ) {
    return {
      type: 'write',
      filePath: (filePath ?? diff?.path)!,
      content:
        writeContent ?? (diff?.type === 'diff' ? diff.newText : undefined),
    }
  }
  if (
    diff?.type === 'diff' &&
    (kind === 'edit' || !rawName) &&
    (diff.path || filePath)
  )
    return {
      type: 'edit',
      filePath: (diff.path || filePath)!,
      oldString:
        diffs.length > 1
          ? diffs.map((d) => d.oldText ?? '').join('\n...\n')
          : (diff.oldText ?? ''),
      newString:
        diffs.length > 1
          ? diffs.map((d) => d.newText).join('\n...\n')
          : diff.newText,
    }
  const query = str(
    input.Query ??
      input.Pattern ??
      input.query ??
      input.pattern ??
      input.SearchDirectory,
  )
  if (query && kind === 'search') {
    const toolName = searchToolNames.find(([pat]) => name.includes(pat))?.[1]
    const filePaths = tool.locations
      ?.map((l) => l.path)
      .filter((p): p is string => Boolean(p))
    return {
      type: 'search',
      query,
      ...(toolName ? { toolName } : {}),
      content: output,
      ...(filePaths?.length ? { filePaths } : {}),
    }
  }
  if (filePath) {
    if (kind === 'edit') {
      const rawChunks = Array.isArray(input.Edits)
        ? input.Edits
        : Array.isArray(input.ReplacementChunks)
          ? input.ReplacementChunks
          : undefined
      const chunks = rawChunks?.map(record)
      return {
        type: 'edit',
        filePath,
        oldString:
          str(
            input.Target ??
              input.TargetContent ??
              input.old_string ??
              input.oldString ??
              input.OldString,
          ) ?? joinChunks(chunks, 'TargetContent', 'Target'),
        newString:
          str(
            input.Replacement ??
              input.ReplacementContent ??
              input.new_string ??
              input.newString ??
              input.NewString,
          ) ?? joinChunks(chunks, 'ReplacementContent', 'Replacement'),
      }
    }
    if (kind === 'read') {
      const cleaned = cleanReadOutput(output)
      const start = num(input.StartLine) ?? cleaned.startLine
      const end = num(input.EndLine) ?? cleaned.endLine
      return {
        type: 'read',
        filePath,
        content: cleaned.content,
        offset:
          num(
            input.offset ??
              input.StartLine ??
              input.ByteOffset ??
              input.ContentOffset,
          ) ?? cleaned.startLine,
        limit:
          num(input.limit) ??
          (start !== undefined && end !== undefined
            ? Math.max(1, end - start + 1)
            : undefined),
      }
    }
  }
  return {
    type: 'unknown',
    input: sanitizeJsonValue(stripToolSummary(tool.rawInput ?? null)),
    output: sanitizeJsonValue(
      tool.rawOutput !== undefined ? tool.rawOutput : (tool.content ?? null),
    ),
  }
}

/** Per-effort model inventory advertised by agy alongside configOptions. */
export const nativeModelsSchema = z.object({
  currentModelId: z.string().optional(),
  availableModels: z.array(
    z.object({
      modelId: z.string(),
      name: z.string().optional(),
      description: z.string().optional(),
    }),
  ),
})
export type SessionMetadata = Pick<NewSessionResponse, 'configOptions'> & {
  models?: z.infer<typeof nativeModelsSchema>
  fullAccess?: boolean
}

const CANONICAL_EFFORTS: ReadonlyArray<{ id: string; label: string }> = [
  { id: 'low', label: 'Low' },
  { id: 'medium', label: 'Medium' },
  { id: 'high', label: 'High' },
  { id: 'xhigh', label: 'Extra' },
  { id: 'max', label: 'Max' },
]

function parseModelEffort(
  modelId: string,
  sortedEffortIds: readonly string[],
): { base: string; effort: string } | undefined {
  const stem = modelId.endsWith('-effort') ? modelId.slice(0, -7) : modelId
  for (const effort of sortedEffortIds) {
    const suffix = `-${effort}`
    if (stem.length > suffix.length && stem.endsWith(suffix)) {
      return { base: stem.slice(0, -suffix.length), effort }
    }
  }
  return undefined
}

type SelectConfigOption = Extract<SessionConfigOption, { type: 'select' }>

function selectConfigOption(
  response: SessionMetadata,
  key: 'model' | 'mode' | 'thought_level',
): SelectConfigOption | undefined {
  return response.configOptions?.find(
    (o): o is SelectConfigOption =>
      o.type === 'select' && (o.category === key || o.id === key),
  )
}

export function currentModelId(response: SessionMetadata): string | undefined {
  return (
    selectConfigOption(response, 'model')?.currentValue ??
    response.models?.currentModelId
  )
}

export function currentNativeMode(
  response: SessionMetadata,
): string | undefined {
  return selectConfigOption(response, 'mode')?.currentValue
}

/** Convert native catalog options to Paseo's model-specific composer controls. */
export function configState(response: SessionMetadata): ProviderConfigState {
  const model = selectConfigOption(response, 'model')
  const thinking = selectConfigOption(response, 'thought_level')
  const mode = selectConfigOption(response, 'mode')
  const choices = (o?: SelectConfigOption) =>
    o?.options
      .flatMap((v) => ('group' in v ? v.options : [v]))
      .map((v) => ({
        id: v.value,
        label: v.name,
        description: v.description ?? undefined,
      })) ?? []
  const thinkingOptions = choices(thinking)
  const advertisedById = new Map(thinkingOptions.map((o) => [o.id, o]))
  const canonicalIds = new Set(CANONICAL_EFFORTS.map((e) => e.id))
  const knownEfforts = [
    ...CANONICAL_EFFORTS.map((e) => advertisedById.get(e.id) ?? e),
    ...thinkingOptions.filter((o) => !canonicalIds.has(o.id)),
  ]
  const sortedEffortIds = knownEfforts
    .map((o) => o.id)
    .sort((a, b) => b.length - a.length)
  const available = response.models?.availableModels
  const modelId = model?.currentValue ?? response.models?.currentModelId
  const models = (
    model
      ? choices(model)
      : (available?.map((m) => ({
          id: m.modelId,
          label: m.name ?? m.modelId,
          description: m.description,
        })) ?? [])
  ).map((m) => {
    const fixed = parseModelEffort(m.id, sortedEffortIds) !== undefined
    const offered = new Set<string>()
    let hasDirect = false
    for (const a of available ?? []) {
      if (a.modelId === m.id) {
        hasDirect = true
        continue
      }
      const parsed = parseModelEffort(a.modelId, sortedEffortIds)
      if (parsed?.base === m.id) offered.add(parsed.effort)
    }
    const inventoried =
      available !== undefined && (hasDirect || offered.size > 0)
    const efforts = fixed
      ? []
      : inventoried
        ? knownEfforts.filter((o) => offered.has(o.id))
        : thinkingOptions
    // Matches agy acp.(*modelFamily).defaultModel: active thought_level, else 'medium', else first.
    const defaultThinkingOptionId =
      efforts.length > 0
        ? m.id === modelId &&
          thinking?.currentValue &&
          efforts.some((o) => o.id === thinking.currentValue)
          ? thinking.currentValue
          : efforts.some((o) => o.id === 'medium')
            ? 'medium'
            : efforts[0].id
        : undefined
    return {
      ...m,
      description:
        m.description ??
        available?.find((a) => a.modelId === m.id)?.description,
      thinkingOptions: efforts,
      ...(defaultThinkingOptionId ? { defaultThinkingOptionId } : {}),
    }
  })
  const currentThinking = thinking
    ? (models.find((m) => m.id === modelId)?.thinkingOptions ?? thinkingOptions)
    : []
  const nativeModes = choices(mode)
    .filter((m) => m.id !== FULL_ACCESS_MODE_ID)
    .map((m) => ({ ...m, ...modeVisuals[m.id] }))
  return {
    model: modelId,
    mode: response.fullAccess ? FULL_ACCESS_MODE_ID : mode?.currentValue,
    thinkingOption: currentThinking.some((o) => o.id === thinking?.currentValue)
      ? thinking?.currentValue
      : undefined,
    models,
    modes: [
      ...nativeModes,
      {
        id: FULL_ACCESS_MODE_ID,
        label: 'Full Access',
        description:
          'Approve file edits, commands and tool requests without asking.',
        ...modeVisuals[FULL_ACCESS_MODE_ID],
      },
    ],
    thinkingOptions: currentThinking,
  }
}

/** Preserve attachment context as text while retaining native image blocks. */
export function promptContent(content: ProviderContent): ContentBlock {
  if (content.type === 'image')
    return { type: 'image', data: content.data, mimeType: content.mimeType }
  if (content.type === 'text') {
    const res =
      'externalResource' in content ? content.externalResource : undefined
    const title = 'title' in content ? text(content.title) : undefined
    if (!res && !title) return { type: 'text', text: content.text }
    const header = res
      ? `${res.providerLabel} ${res.identifier}: ${res.title}`
      : title
    return {
      type: 'text',
      text: [
        header,
        res && title && title !== res.title ? title : undefined,
        res?.url,
        content.text,
      ]
        .filter(Boolean)
        .join('\n'),
    }
  }
  if (content.type === 'uploaded_file')
    return {
      type: 'text',
      text: `Attached file: ${content.fileName} (${content.mimeType}, ${content.size} bytes)\nPath: ${content.path}`,
    }
  if (content.type === 'review') {
    return {
      type: 'text',
      text: [
        `Code review: ${content.cwd} (${content.mode}${content.baseRef ? `, base: ${content.baseRef}` : ''})`,
        ...content.comments.map(
          (c) =>
            `${c.filePath}:${c.lineNumber} (${c.side})\n${c.body}\n${c.context.hunkHeader}\n${c.context.lines.map((l) => l.content).join('\n')}`,
        ),
      ].join('\n\n'),
    }
  }
  return {
    type: 'text',
    text: [
      `${content.type} #${content.number}: ${content.title}`,
      content.url,
      'projectPath' in content ? content.projectPath : undefined,
      'baseRefName' in content
        ? `${content.headRefName ?? '?'} → ${content.baseRefName ?? '?'}`
        : undefined,
      content.body,
    ]
      .filter(Boolean)
      .join('\n'),
  }
}

/** Ignore malformed native usage; retain context size and USD cost when valid. */
export function contextUsage(update: UsageUpdate): ProviderUsage | undefined {
  if (
    !nonnegative(update.used) ||
    !nonnegative(update.size) ||
    update.size === 0
  )
    return
  return {
    contextWindowUsedTokens: update.used,
    contextWindowMaxTokens: update.size,
    ...(update.cost?.currency === 'USD' && nonnegative(update.cost.amount)
      ? { totalCostUsd: update.cost.amount }
      : {}),
  }
}

export type StepUsage = {
  inputTokens: number
  outputTokens: number
  cachedReadTokens: number
  /** Only present when agy records a step-level cache write counter. */
  cachedWriteTokens?: number
}

export function addStepUsage(
  a: StepUsage | undefined,
  b: StepUsage,
): StepUsage {
  const cachedWriteTokens =
    (a?.cachedWriteTokens ?? 0) + (b.cachedWriteTokens ?? 0)
  return {
    inputTokens: (a?.inputTokens ?? 0) + b.inputTokens,
    outputTokens: (a?.outputTokens ?? 0) + b.outputTokens,
    cachedReadTokens: (a?.cachedReadTokens ?? 0) + b.cachedReadTokens,
    ...(cachedWriteTokens > 0 ? { cachedWriteTokens } : {}),
  }
}

export function hasPositivePromptUsage(usage?: Usage | null): boolean {
  if (!usage) return false
  const raw = record(usage)
  return (
    (nonnegative(raw.inputTokens) && raw.inputTokens > 0) ||
    (nonnegative(raw.outputTokens) && raw.outputTokens > 0) ||
    (nonnegative(raw.cachedReadTokens) && raw.cachedReadTokens > 0) ||
    (nonnegative(raw.cachedWriteTokens) && raw.cachedWriteTokens > 0) ||
    (nonnegative(raw.thoughtTokens) && raw.thoughtTokens > 0) ||
    (nonnegative(raw.totalTokens) && raw.totalTokens > 0)
  )
}

/** Combine ACP turn token counters with per-step context occupancy from transcript_full.jsonl when available. */
export function promptUsage(
  usage?: Usage | null,
  options?: {
    preserveContext?: boolean
    lastStep?: StepUsage
    wakeup?: StepUsage
  },
): ProviderUsage {
  const effective = hasPositivePromptUsage(usage) ? usage : undefined
  if (!effective && !options?.lastStep && !options?.wakeup) return {}
  const raw = record(effective)
  const field = (
    rawVal: unknown,
    add: number | undefined,
    fallback: number | undefined,
  ) => (nonnegative(rawVal) ? rawVal + (add ?? 0) : ((add || fallback) ?? 0))
  const input = field(
    raw.inputTokens,
    options?.wakeup?.inputTokens,
    options?.lastStep?.inputTokens,
  )
  const cacheRead = field(
    raw.cachedReadTokens,
    options?.wakeup?.cachedReadTokens,
    options?.lastStep?.cachedReadTokens,
  )
  const output = field(
    raw.outputTokens,
    options?.wakeup?.outputTokens,
    options?.lastStep?.outputTokens,
  )
  const step = options?.lastStep
  // Each source is summed on its own: per-step counters never mix with cumulative turn counters.
  const used = step
    ? step.inputTokens +
      step.cachedReadTokens +
      (step.cachedWriteTokens ?? 0) +
      step.outputTokens
    : undefined
  return {
    inputTokens: input,
    outputTokens: output,
    cachedInputTokens: cacheRead,
    ...(used !== undefined && used > 0 && !options?.preserveContext
      ? { contextWindowUsedTokens: used }
      : {}),
  }
}

type ToolSnapshot = {
  acp: ToolCall
  hasAcpResult: boolean
  brainOutput?: unknown
}

/** Assemble full snapshots and terminalize tools whose final native update is absent. */
export class Timeline {
  private sequence = 0
  private message?: Extract<
    ProviderTimelineItem,
    { type: 'user_message' | 'assistant_message' | 'reasoning' }
  >
  private tools = new Map<string, ToolSnapshot>()
  private running = new Map<
    string,
    Extract<ProviderTimelineItem, { type: 'tool_call' }>
  >()
  private prefix: string
  private readonly mcpServerNames: readonly string[]
  constructor(prefix: string, mcpServerNames: readonly string[] = []) {
    this.mcpServerNames = mcpServerNames
    this.prefix = prefix
  }
  boundary() {
    this.message = undefined
  }
  track(item: ProviderTimelineItem) {
    if (item.type !== 'tool_call') return
    if (item.status === 'running') this.running.set(item.id, item)
    else this.running.delete(item.id)
  }
  toolCallSnapshot(callId: string): Readonly<ToolCall> | undefined {
    return this.tools.get(callId)?.acp
  }
  hasToolResult(callId: string): boolean {
    return this.tools.get(callId)?.hasAcpResult === true
  }
  recoverToolResult(
    item: Extract<ProviderTimelineItem, { type: 'tool_call' }>,
    output: unknown,
  ): typeof item {
    const snapshot = this.tools.get(item.callId)
    if (!snapshot) return item
    if (!snapshot.hasAcpResult) {
      // agy can send a status-only completion after Brain has already supplied the result.
      if (output != null) snapshot.brainOutput = output
      return item
    }
    const detail = toolDetail(snapshot.acp)
    if (detail.type === 'sub_agent' && item.detail.type === 'sub_agent')
      detail.childSessionId ??= item.detail.childSessionId
    return { ...item, detail }
  }
  isRunning(id: string): boolean {
    return this.running.has(id)
  }
  terminalize(
    status: 'completed' | 'canceled' | 'failed',
    error = 'Tool did not finish',
    denied?: ReadonlySet<string>,
  ): ProviderTimelineItem[] {
    const items = [...this.running.values()].map((item) => {
      const isDenied = Boolean(item.callId && denied?.has(item.callId))
      const nextStatus = isDenied ? ('canceled' as const) : status
      if (item.callId) {
        const prev = this.tools.get(item.callId)
        if (prev) {
          setBounded(
            this.tools,
            item.callId,
            {
              ...prev,
              acp: {
                ...prev.acp,
                status: (nextStatus === 'canceled'
                  ? 'cancelled'
                  : nextStatus) as ToolCall['status'],
              },
            },
            TOOL_SNAPSHOT_LIMIT,
          )
        }
      }
      if (nextStatus === 'failed')
        return { ...item, status: 'failed' as const, error }
      return { ...item, status: nextStatus, error: null }
    })
    this.running.clear()
    return items
  }
  update(
    update: SessionUpdate,
    denied?: ReadonlySet<string>,
    cancelFailed = false,
  ): ProviderTimelineItem | undefined {
    if (
      update.sessionUpdate === 'user_message_chunk' ||
      update.sessionUpdate === 'agent_message_chunk' ||
      update.sessionUpdate === 'agent_thought_chunk'
    ) {
      const chunk =
        update.content.type === 'text'
          ? update.content.text
          : update.sessionUpdate === 'user_message_chunk' &&
              update.content.type === 'image'
            ? '[image]'
            : undefined
      if (chunk === undefined) return
      const type =
        update.sessionUpdate === 'user_message_chunk'
          ? 'user_message'
          : update.sessionUpdate === 'agent_message_chunk'
            ? 'assistant_message'
            : 'reasoning'
      if (this.message?.type !== type)
        this.message = {
          id: `${this.prefix}:message:${++this.sequence}`,
          type,
          text: '',
        }
      const prev = this.message!.text
      const sep =
        type === 'user_message' &&
        prev.length > 0 &&
        !prev.endsWith('\n') &&
        !chunk.startsWith('\n') &&
        (update.content.type === 'image' || prev.endsWith('[image]'))
          ? '\n'
          : ''
      this.message = {
        ...this.message!,
        text: prev + sep + chunk,
      }
      return this.message
    }
    this.boundary()
    if (
      update.sessionUpdate === 'tool_call' ||
      update.sessionUpdate === 'tool_call_update'
    ) {
      const previous =
        update.sessionUpdate === 'tool_call_update'
          ? this.tools.get(update.toolCallId)
          : undefined
      const old = previous?.acp
      if (
        !old &&
        update.sessionUpdate === 'tool_call_update' &&
        update.status == null &&
        update.title == null &&
        str(record(update).name) === undefined
      ) {
        return undefined
      }
      const oldStatus = str(old?.status)
      const incomingStatus = str(update.status)
      const preserveStatus =
        update.sessionUpdate === 'tool_call_update' &&
        isTerminalToolStatus(oldStatus) &&
        !isTerminalToolStatus(incomingStatus)
      const oldName = str(record(old).name)
      const oldPlanTool =
        old !== undefined
          ? classifyPlanModeTool(oldName, old.title, old.kind)
          : undefined
      const nextPlanTool = classifyPlanModeTool(
        str(record(update).name),
        update.title,
        // Permit unnamed updates; preservePlanMode below requires an existing plan tool.
        'switch_mode',
      )
      const preservePlanMode =
        update.sessionUpdate === 'tool_call_update' &&
        (oldPlanTool === 'exit_plan_mode' || oldPlanTool === 'switch_mode') &&
        oldName === undefined &&
        (nextPlanTool === 'exit_plan_mode' || nextPlanTool === 'switch_mode') &&
        (update.kind == null ||
          update.kind === 'other' ||
          update.kind === 'switch_mode') &&
        (old?.kind == null ||
          old.kind === 'other' ||
          old.kind === 'switch_mode')
      const acp = {
        ...old,
        // ACP v1 raw input/output null is equivalent to omission, not a clear.
        ...Object.fromEntries(
          Object.entries(update).filter(([, value]) => value != null),
        ),
        ...(preserveStatus ? { status: old!.status } : {}),
        ...(preservePlanMode ? { kind: 'switch_mode' as const } : {}),
      } as ToolCall
      // A running card's empty content must not become a supplied result on a status-only completion.
      const hasAcpResult =
        acp.rawOutput != null ||
        (update.content == null
          ? previous?.hasAcpResult === true
          : update.content.length > 0 || isTerminalToolStatus(acp.status))
      const brainOutput = hasAcpResult ? undefined : previous?.brainOutput
      setBounded(
        this.tools,
        update.toolCallId,
        { acp, hasAcpResult, brainOutput },
        TOOL_SNAPSHOT_LIMIT,
      )
      const tool =
        brainOutput != null ? { ...acp, rawOutput: brainOutput } : acp
      const base = {
        type: 'tool_call' as const,
        id: `${this.prefix}:tool:${tool.toolCallId}`,
        callId: tool.toolCallId,
        name: toolDisplayName(
          { ...tool, name: record(tool).name },
          this.mcpServerNames,
        ),
        detail: toolDetail(tool),
      }
      const rawStatus = str(tool.status)
      const isDenied = denied?.has(tool.toolCallId) === true
      const isCanceledFailure =
        tool.status === 'failed' && (isDenied || cancelFailed)
      const item: Extract<ProviderTimelineItem, { type: 'tool_call' }> =
        isCanceledFailure ||
        rawStatus === 'cancelled' ||
        rawStatus === 'canceled'
          ? {
              ...base,
              status: 'canceled',
              error: null,
            }
          : tool.status === 'failed'
            ? {
                ...base,
                status: 'failed',
                error:
                  extractToolContentText(tool) ??
                  nonEmptyRawOutput(tool.rawOutput) ??
                  'Tool failed',
              }
            : {
                ...base,
                status: tool.status === 'completed' ? 'completed' : 'running',
                error: null,
              }
      this.track(item)
      return item
    }
    if (update.sessionUpdate === 'plan')
      return {
        type: 'todo',
        id: `${this.prefix}:plan`,
        items: update.entries.map((e) => ({
          text: e.content,
          completed: e.status === 'completed',
          status: e.status,
        })),
      }
  }
}
