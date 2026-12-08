import { createHash } from 'node:crypto'
import { lstat, open, readdir, readFile, realpath } from 'node:fs/promises'
import { join } from 'node:path'
import { isDeepStrictEqual } from 'node:util'
import type { ProviderTimelineItem } from '@getpaseo/plugin/server/provider'
import * as c from './common.ts'
import type { StepUsage } from './mapping.ts'

type Row = Record<string, unknown>
type FileH = Awaited<ReturnType<typeof open>>
export type SubagentRecord = {
  conversationId: string
  state: string
  spawnStepIndex: number
  spawnCallId?: string
}
export type BrainMessageRecord = {
  id: string
  sender: string
  content?: string
  priority?: string
  hideFromUser?: boolean
  tool?: {
    conversationId?: string
    stepIndex?: number
    callId?: string
    name?: string
  }
}
export type InboxState = {
  messages: BrainMessageRecord[]
  readIds: Set<string>
  unconsumedHighPriority: BrainMessageRecord[]
  consumedNonUserCount: number
  stepCallIds: Map<number, string>
}

export const SUBAGENT_ALIVE = 'SUBAGENT_STATE_ALIVE'
export const RETRY_IDLE_TIMEOUT_MS = 15 * 60_000
export const sameJson = isDeepStrictEqual
export class BrainEscapeError extends Error {
  override name = 'BrainEscapeError'
  constructor() {
    super('Brain artifact escapes its directory')
  }
}

const restartRe =
  /\bsender=system\b[^\n]*\scontent=\[Notice\] All your (?:subagents and )?background tasks have been stopped/
const planExecRe =
  /(?:^|<SYSTEM_MESSAGE>\s*)(?:Plan mode is off: this turn runs on |\[plan review\] Plan mode is on: this turn runs on |\[plan review due\] )/
const msgRe =
  /(?:^|\n)(?:\d+\.\s+)?\[Message\][ \t]+(?:timestamp=\S+[ \t]+)?sender=(\S+)(?:[ \t]+priority=(\S+))?(?:[ \t]+content=([^\r\n]*))?/g
const unlogged = new Set(['PENDING', 'QUEUED', 'GENERATING'])
const DEDUPE_KEYS =
  'type source status content thinking tool_calls error'.split(' ')
const RETRY_EXACT = new Set([
  'The stream was interrupted. Please continue the task you were working on.',
  'model output error: model output must contain either output text or tool calls, these cannot both be empty, please try again',
])
const nn = (v: unknown) => (c.nonnegative(v) ? v : 0)
const str = (v: unknown) => (typeof v === 'string' ? v : undefined)
const nonEmpty = (v: unknown) => (typeof v === 'string' && v ? v : undefined)
const int = (v: unknown) => (Number.isInteger(v) ? (v as number) : undefined)

export const isWakeupMessage = (m: BrainMessageRecord) =>
  m.sender !== 'user' &&
  !c.isNativeToolName(m.tool?.name ?? '', 'invoke_subagent') &&
  !m.hideFromUser &&
  m.priority !== 'MESSAGE_PRIORITY_LOW'
export const isCompletePlannerResponse = (s?: Row) =>
  s?.type === 'PLANNER_RESPONSE' &&
  s.status === 'DONE' &&
  (!Array.isArray(s.tool_calls) ||
    s.tool_calls.every((x) =>
      c.isAskQuestionName(String(c.record(x).name ?? '')),
    ))
export const isRestartNotice = (r?: Row) =>
  r?.type === 'SYSTEM_MESSAGE' && restartRe.test(String(r.content ?? ''))
export const isPlanExecuteNotice = (r?: Row) =>
  r?.type === 'SYSTEM_MESSAGE' && planExecRe.test(String(r.content ?? ''))
export const stepErrorMessage = (s?: Row, fb = 'Turn failed') =>
  String(
    [s?.content, s?.error, c.record(s?.error).message].find(nonEmpty) ?? fb,
  )
export function isRetryWarningMessage(raw: string) {
  const m = raw.replace(/^Error: /, '')
  const tail = m.trimEnd().split(/\r?\n/).at(-1) ?? ''
  return (
    RETRY_EXACT.has(m) ||
    /^API error \(attempt [1-9]\d*\): [\s\S]+$/.test(m) ||
    (/^(?:Your previous response |There was a problem)/.test(m) &&
      /^Retries remaining: [1-9]\d*$/.test(tail))
  )
}
export const isRetryWarning = (s?: Row) =>
  s?.type === 'ERROR_MESSAGE' &&
  s.status === 'DONE' &&
  (s.source == null || s.source === 'SYSTEM') &&
  isRetryWarningMessage(stepErrorMessage(s))

export function extractStepUsage(r: Row): StepUsage | undefined {
  if (r.type !== 'PLANNER_RESPONSE') return
  const inp = nn(r.input_tokens)
  const out = nn(r.output_tokens)
  const cr = nn(r.cache_read_tokens)
  const cw = c.nonnegative(r.cache_write_tokens)
    ? r.cache_write_tokens
    : undefined
  if (!(inp + out + cr + (cw ?? 0))) return
  const u: StepUsage = {
    inputTokens: inp,
    outputTokens: out,
    cachedReadTokens: cr,
  }
  if (cw !== undefined) u.cachedWriteTokens = cw
  return u
}
export const checkpointItem = (
  sid: string,
  r: Row,
): ProviderTimelineItem | undefined => {
  if (r.type !== 'CHECKPOINT' || r.status !== 'DONE') return
  const n =
    nn(r.input_tokens) + nn(r.cache_read_tokens) + nn(r.cache_write_tokens)
  const id = `${sid}:step:${Number(r.step_index)}:compaction`
  return n > 0
    ? { type: 'compaction', id, status: 'completed', preTokens: n }
    : { type: 'compaction', id, status: 'completed' }
}
export const extractHeaderMessageSenders = (text: string) =>
  [...text.matchAll(msgRe)].map((m) => m[1])
export const extractRowMessageSenders = (r: Row) =>
  r.type === 'SYSTEM_MESSAGE' &&
  typeof r.content === 'string' &&
  !isRestartNotice(r)
    ? [...r.content.matchAll(msgRe)].flatMap((m) =>
        m[1] !== 'user' && m[2] !== 'MESSAGE_PRIORITY_LOW' ? [m[1]] : [],
      )
    : []
export function countRowMessages(r: Row, allowSpawn = true) {
  const s = extractRowMessageSenders(r)
  const drop =
    allowSpawn &&
    Number(r.step_index) === 0 &&
    s.some((x) => c.sessionIdPattern.test(x))
  return drop ? Math.max(0, s.length - 1) : s.length
}

async function resolveBrainPath(root: string, id: string, sub: string) {
  const base = await realpath(root)
  const p = await realpath(join(base, id, '.system_generated', sub))
  if (!c.isContainedIn(p, base)) throw new BrainEscapeError()
  return p
}

async function readBrainDir(root: string, id: string, sub: string) {
  if (!c.sessionIdPattern.test(id)) return []
  try {
    const dir = await resolveBrainPath(root, id, sub)
    const out: [string, Row][] = []
    const files = (await readdir(dir)).filter((n) => n.endsWith('.json'))
    await Promise.all(
      files.map(async (name) => {
        try {
          const p = join(dir, name)
          if ((await lstat(p)).isSymbolicLink()) throw new BrainEscapeError()
          out.push([name, c.record(JSON.parse(await readFile(p, 'utf8')))])
        } catch (e) {
          if (e instanceof BrainEscapeError) throw e
        }
      }),
    )
    return out
  } catch (e) {
    if (c.isMissing(e)) return []
    throw e
  }
}

export async function readInboxState(
  root: string,
  id: string,
): Promise<InboxState> {
  const readIds = new Set<string>()
  const messages: BrainMessageRecord[] = []
  const stepCallIds = new Map<number, string>()
  for (const [name, raw] of await readBrainDir(root, id, 'messages')) {
    if (name === 'read.json') {
      for (const [k, v] of Object.entries(raw)) if (v === true) readIds.add(k)
      continue
    }
    const tm = c.record(c.record(raw.sourceMetadata).tool)
    const tc = c.record(tm.toolCall)
    const callId = nonEmpty(tc.id)
    const stepIndex = int(tm.stepIndex)
    const cid = str(tm.conversationId)
    if (cid === id && callId && stepIndex !== undefined)
      stepCallIds.set(stepIndex, callId)
    const m: BrainMessageRecord = {
      id: nonEmpty(raw.id) ?? name.slice(0, -5),
      sender: str(raw.sender) ?? '',
      content: str(raw.content),
      priority: str(raw.priority),
      hideFromUser: raw.hideFromUser === true,
    }
    if (cid || stepIndex !== undefined || callId)
      m.tool = { conversationId: cid, stepIndex, callId, name: str(tc.name) }
    messages.push(m)
  }
  const wakeups = messages.filter(isWakeupMessage)
  const unread = wakeups.filter((m) => !readIds.has(m.id))
  const consumed = wakeups.length - unread.length
  return {
    messages,
    readIds,
    unconsumedHighPriority: unread,
    consumedNonUserCount: consumed,
    stepCallIds,
  }
}

export async function readSubagents(root: string, id: string) {
  const out: SubagentRecord[] = []
  const entries = await readBrainDir(root, id, 'subagents')
  await Promise.all(
    entries.map(async ([name, raw]) => {
      const cid = str(raw.conversationId) ?? name.slice(0, -5)
      if (!c.sessionIdPattern.test(cid)) return
      const msgs = (await readInboxState(root, cid)).messages
      const init = msgs.find(
        (m) =>
          m.tool?.conversationId === id &&
          c.isNativeToolName(m.tool.name ?? '', 'invoke_subagent'),
      )?.tool
      out.push({
        conversationId: cid,
        state: nonEmpty(raw.state) ?? SUBAGENT_ALIVE,
        spawnStepIndex: init?.stepIndex ?? int(raw.spawnStepIndex) ?? 0,
        spawnCallId: init?.callId,
      })
    }),
  )
  return out
}

const MAX_LINE = 8 * 1024 * 1024
const TRANSCRIPT = 'logs/transcript_full.jsonl'
const EMPTY = Buffer.alloc(0)
const checkLen = (n: number) => {
  if (n > MAX_LINE) throw new Error('Brain JSONL line exceeds 8 MiB')
}
const readChunk = async (f: FileH, size: number, pos: number) => {
  const b = Buffer.alloc(size)
  const { bytesRead: n } = await f.read(b, 0, size, pos)
  return b.subarray(0, n)
}
const parseSlice = (buf: Buffer, lenient = false) => {
  checkLen(buf.length)
  const line = buf.toString('utf8')
  if (!line.trim()) return
  try {
    return c.record(JSON.parse(line))
  } catch (e) {
    if (lenient && e instanceof SyntaxError) return
    throw e
  }
}
const mkSt = (id = '', snap?: Set<number>) => ({ id, off: 0, hd: EMPTY, snap })
const mkRes = (
  rows: Row[],
  reset: boolean,
  mtimeMs: number,
  snapshotStepIndices?: Set<number>,
) => ({ rows, reset, snapshotStepIndices, mtimeMs })

export class TranscriptReader {
  private readonly openFile: typeof open
  private st = mkSt()
  constructor(openFile: typeof open = open) {
    this.openFile = openFile
  }
  async read(root: string, nativeId: string) {
    const prev = { ...this.st }
    let file: FileH | undefined
    try {
      const path = await resolveBrainPath(root, nativeId, TRANSCRIPT)
      file = await this.openFile(path, 'r')
      const stat = await file.stat()
      const id = `${path}:${stat.dev}:${stat.ino}`
      const headOk = async () => {
        const h = this.st.hd
        return !h.length || (await readChunk(file!, h.length, 0)).equals(h)
      }
      const reset =
        id !== this.st.id || stat.size < this.st.off || !(await headOk())
      if (reset) this.st = mkSt(id, new Set())
      const s = this.st
      const atZero = !s.off
      const rows: Row[] = []
      let pos = s.off
      let pending = EMPTY
      let res: ReturnType<typeof mkRes> | undefined
      try {
        while (pos < stat.size) {
          const n = Math.min(stat.size - pos, 1 << 20)
          const chunk = await readChunk(file, n, pos)
          if (!chunk.length) break
          pos += chunk.length
          const data = pending.length ? Buffer.concat([pending, chunk]) : chunk
          let start = 0
          let nl: number
          while ((nl = data.indexOf(10, start)) >= 0) {
            const row = parseSlice(data.subarray(start, nl))
            start = nl + 1
            if (row && !unlogged.has(String(row.status))) rows.push(row)
          }
          if (start) {
            const rem = Math.min(start, 1024 - s.hd.length)
            if (rem > 0) s.hd = Buffer.concat([s.hd, data.subarray(0, rem)])
            s.off += start
          }
          checkLen(data.length - start)
          pending =
            start < data.length ? Buffer.from(data.subarray(start)) : EMPTY
        }
      } catch (e) {
        if (!(e instanceof SyntaxError)) throw e
        const cur = await file.stat().catch(() => null)
        const ok =
          atZero &&
          cur?.size === stat.size &&
          (await headOk().catch(() => false))
        if (ok) throw e
        this.st = mkSt('', new Set())
        res = mkRes([], true, cur?.mtimeMs ?? stat.mtimeMs)
      }
      if (!res) {
        if (s.snap && rows.length) {
          s.snap = new Set(s.snap)
          for (const r of rows) {
            const idx = Number(r.step_index)
            if (Number.isInteger(idx)) s.snap.add(idx)
          }
        }
        const snap = !pending.length && s.snap?.size ? s.snap : undefined
        if (snap) s.snap = undefined
        res = mkRes(rows, reset, stat.mtimeMs, snap)
      }
      await file.close()
      file = undefined
      return res
    } catch (e) {
      this.st = prev
      await file?.close().catch(() => undefined)
      throw e
    }
  }
}

export async function readTranscriptRows(root: string, id: string) {
  if (!c.sessionIdPattern.test(id)) return []
  try {
    const r = new TranscriptReader()
    const a = await r.read(root, id)
    return a.reset && !a.rows.length ? (await r.read(root, id)).rows : a.rows
  } catch (e) {
    if (c.isMissing(e)) return []
    throw e
  }
}
export const readLastStepIndex = async (root: string, id: string) =>
  (await readLatestStepUsage(root, id, Number.MAX_SAFE_INTEGER)).lastStepIndex

export async function readLatestStepUsage(
  root: string,
  id: string,
  minStep = -1,
): Promise<{ lastStepUsage?: StepUsage; lastStepIndex: number }> {
  if (!c.sessionIdPattern.test(id)) return { lastStepIndex: -1 }
  let file: FileH | undefined
  let lastStepIndex = -1
  try {
    file = await open(await resolveBrainPath(root, id, TRANSCRIPT), 'r')
    let end = (await file.stat()).size
    let prefix = EMPTY
    const visit = (buf: Buffer) => {
      const row = parseSlice(buf, true)
      const step = int(row?.step_index)
      if (step === undefined) return
      lastStepIndex = Math.max(lastStepIndex, step)
      if (step <= minStep) return { lastStepIndex }
      const u = extractStepUsage(row!)
      return u ? { lastStepUsage: u, lastStepIndex } : undefined
    }
    while (end > 0) {
      const start = Math.max(0, end - 65536)
      const chunk = await readChunk(file, end - start, start)
      const bytes = Buffer.concat([chunk, prefix])
      let lineEnd = bytes.length
      let i = bytes.lastIndexOf(10)
      while (i >= 0) {
        const hit = visit(bytes.subarray(i + 1, lineEnd))
        if (hit) return hit
        lineEnd = i
        i = i ? bytes.lastIndexOf(10, i - 1) : -1
      }
      prefix = Buffer.from(bytes.subarray(0, lineEnd))
      checkLen(prefix.length)
      end = start
    }
    return visit(prefix) ?? { lastStepIndex }
  } catch (e) {
    if (c.isMissing(e)) return { lastStepIndex: -1 }
    throw e
  } finally {
    await file?.close()
  }
}

export class StepDedupe {
  private seen = new Map<number, string>()
  prune(steps: ReadonlySet<number>) {
    if (steps.size)
      for (const s of this.seen.keys()) if (!steps.has(s)) this.seen.delete(s)
  }
  fresh(r: Row): boolean {
    const step = Number(r.step_index)
    if (r.type === 'CHECKPOINT') {
      if (this.seen.get(step) === 'cp') return false
      if (r.status === 'DONE') return (this.seen.set(step, 'cp'), true)
    }
    const sig = createHash('sha1')
      .update(JSON.stringify(DEDUPE_KEYS.map((k) => r[k])))
      .digest('base64')
    if (this.seen.get(step) === sig) return false
    this.seen.set(step, sig)
    return true
  }
}
