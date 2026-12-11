import { createHash } from 'node:crypto'
import { lstat, open, readdir, readFile, realpath } from 'node:fs/promises'
import { dirname, join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { isDeepStrictEqual } from 'node:util'
import type { ProviderTimelineItem } from '@getpaseo/plugin/server/provider'
import * as c from './common.ts'
import type { StepUsage } from './mapping.ts'

export type Row = Record<string, unknown>
type FileH = Awaited<ReturnType<typeof open>>
type DbOpt = { openDb?: (path: string) => DatabaseSync }
type ProtoCb = (
  f: number,
  w: 0 | 2,
  v: bigint | Uint8Array,
  tr: boolean,
) => void
type ReadRes = {
  rows: Row[]
  reset: boolean
  snapshotStepIndices?: Set<number>
  mtimeMs: number
}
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
export interface StepErrorBaseline {
  readonly maxIdx: number
  readonly dev?: bigint
  readonly ino?: bigint
  readonly unreadable?: boolean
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
const MAX_LINE = 8 * 1024 * 1024
const TRANSCRIPT = 'logs/transcript_full.jsonl'
const EMPTY = Buffer.alloc(0)
const MAX_SAFE = BigInt(Number.MAX_SAFE_INTEGER)
const THINKING_RE =
  /\bmessages\.\d+\.content\.\d+(?:\.thinking\.signature: Field required|: Invalid `signature` in `thinking` block)/
const RESET_TS_RE =
  /quotaResetTimeStamp["'=:\s\x00-\x1f]+([0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9:.+-]+Z?)/
const RESET_DELAY_RE =
  /(?:quotaResetDelay|retryDelay)["'=:\s\x00-\x1f]+((?:\d+(?:\.\d+)?(?:ns|[µμ]s|ms|s|m|h))+)/

const nn = (v: unknown) => (c.nonnegative(v) ? v : 0)
const nonEmpty = (v: unknown) => (typeof v === 'string' && v ? v : undefined)
const int = (v: unknown) => (Number.isInteger(v) ? (v as number) : undefined)
const utf8 = (v: Uint8Array) => Buffer.from(v).toString('utf8')
const sqlText = (v: unknown) =>
  typeof v === 'string' ? v : v instanceof Uint8Array ? utf8(v) : ''
const clean = (s: string) => s.replace(/[\p{Cc}\uFFFD\s]+/gu, ' ').trim()
const openDb = (p: string, o?: DbOpt) =>
  o?.openDb?.(p) ?? new DatabaseSync(p, { readOnly: true, timeout: 50 })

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
  return {
    inputTokens: inp,
    outputTokens: out,
    cachedReadTokens: cr,
    ...(cw !== undefined && { cachedWriteTokens: cw }),
  }
}
export const checkpointItem = (
  sid: string,
  r: Row,
): ProviderTimelineItem | undefined => {
  if (r.type !== 'CHECKPOINT' || r.status !== 'DONE') return
  const n =
    nn(r.input_tokens) + nn(r.cache_read_tokens) + nn(r.cache_write_tokens)
  const id = `${sid}:step:${Number(r.step_index)}:compaction`
  return {
    type: 'compaction',
    id,
    status: 'completed',
    ...(n > 0 && { preTokens: n }),
  }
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
  return allowSpawn &&
    Number(r.step_index) === 0 &&
    s.some((x) => c.sessionIdPattern.test(x))
    ? Math.max(0, s.length - 1)
    : s.length
}

async function safeLstat(p: string, dir: boolean, opt = false) {
  const st = await lstat(p, { bigint: true }).catch((e) =>
    opt && c.isMissing(e) ? undefined : Promise.reject(e),
  )
  if (st && (st.isSymbolicLink() || (dir ? !st.isDirectory() : !st.isFile())))
    throw new BrainEscapeError()
  return st
}
async function realUnder(base: string, ...parts: string[]) {
  const p = await realpath(join(base, ...parts))
  if (!c.isContainedIn(p, base)) throw new BrainEscapeError()
  return p
}
const resolveBrainPath = async (root: string, id: string, sub: string) =>
  realUnder(await realpath(root), id, '.system_generated', sub)

/**
 * Directory scans (`messages/`, `subagents/`) see agy-managed, externally
 * writable entries, so they must only reject escapes and skip anything that is
 * not a regular file: a stray `*.json` directory or FIFO must not abort the
 * whole scan. `safeLstat` keeps the stricter leaf-is-a-regular-file contract
 * for the conversation DB, where that type check is part of the data contract.
 */
async function readBrainEntry(p: string): Promise<boolean> {
  const st = await lstat(p)
  if (st.isSymbolicLink()) throw new BrainEscapeError()
  return st.isFile()
}

async function readBrainDir(root: string, id: string, sub: string) {
  if (!c.sessionIdPattern.test(id)) return []
  try {
    const dir = await resolveBrainPath(root, id, sub)
    const out: [string, Row][] = []
    await Promise.all(
      (await readdir(dir))
        .filter((n) => n.endsWith('.json'))
        .map(async (name) => {
          try {
            const p = join(dir, name)
            if (await readBrainEntry(p))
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
    const cid = c.str(tm.conversationId)
    if (cid === id && callId && stepIndex !== undefined)
      stepCallIds.set(stepIndex, callId)
    const m: BrainMessageRecord = {
      id: nonEmpty(raw.id) ?? name.slice(0, -5),
      sender: c.str(raw.sender) ?? '',
      content: c.str(raw.content),
      priority: c.str(raw.priority),
      hideFromUser: raw.hideFromUser === true,
    }
    if (cid || stepIndex !== undefined || callId)
      m.tool = { conversationId: cid, stepIndex, callId, name: c.str(tc.name) }
    messages.push(m)
  }
  const wakeups = messages.filter(isWakeupMessage)
  const unread = wakeups.filter((m) => !readIds.has(m.id))
  return {
    messages,
    readIds,
    unconsumedHighPriority: unread,
    consumedNonUserCount: wakeups.length - unread.length,
    stepCallIds,
  }
}

export async function readSubagents(root: string, id: string) {
  const out: SubagentRecord[] = []
  await Promise.all(
    (await readBrainDir(root, id, 'subagents')).map(async ([name, raw]) => {
      const cid = c.str(raw.conversationId) ?? name.slice(0, -5)
      if (!c.sessionIdPattern.test(cid)) return
      const init = (await readInboxState(root, cid)).messages.find(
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

const checkLen = (n: number) => {
  if (n > MAX_LINE) throw new Error('Brain JSONL line exceeds 8 MiB')
}
const readChunk = async (f: FileH, size: number, pos: number) => {
  const b = Buffer.alloc(size)
  return b.subarray(0, (await f.read(b, 0, size, pos)).bytesRead)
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

export class TranscriptReader {
  private readonly openFile: typeof open
  private st = {
    id: '',
    off: 0,
    hd: EMPTY,
    snap: undefined as Set<number> | undefined,
  }
  constructor(openFile: typeof open = open) {
    this.openFile = openFile
  }
  async read(root: string, nativeId: string): Promise<ReadRes> {
    let f: FileH | undefined
    try {
      const p = await resolveBrainPath(root, nativeId, TRANSCRIPT)
      f = await this.openFile(p, 'r')
      const st = await f.stat()
      const id = `${p}:${st.dev}:${st.ino}`
      const headOk = async (h: Buffer) =>
        !h.length || (await readChunk(f!, h.length, 0)).equals(h)
      const reset =
        id !== this.st.id ||
        st.size < this.st.off ||
        !(await headOk(this.st.hd))
      const next = reset
        ? {
            id,
            off: 0,
            hd: EMPTY,
            snap: new Set<number>() as Set<number> | undefined,
          }
        : { ...this.st, snap: this.st.snap ? new Set(this.st.snap) : undefined }
      const atZero = !next.off
      const rows: Row[] = []
      let pos = next.off
      let pend = EMPTY
      let res: ReadRes
      try {
        while (pos < st.size) {
          const chunk = await readChunk(
            f,
            Math.min(st.size - pos, 1 << 20),
            pos,
          )
          if (!chunk.length) break
          pos += chunk.length
          const d = pend.length ? Buffer.concat([pend, chunk]) : chunk
          let s = 0
          for (let nl: number; (nl = d.indexOf(10, s)) >= 0; s = nl + 1) {
            const row = parseSlice(d.subarray(s, nl))
            if (row && !unlogged.has(String(row.status))) rows.push(row)
          }
          if (s) {
            const rem = Math.min(s, 1024 - next.hd.length)
            if (rem > 0) next.hd = Buffer.concat([next.hd, d.subarray(0, rem)])
            next.off += s
          }
          checkLen(d.length - s)
          pend = s < d.length ? Buffer.from(d.subarray(s)) : EMPTY
        }
        if (next.snap)
          for (const r of rows) {
            const i = int(Number(r.step_index))
            if (i !== undefined) next.snap.add(i)
          }
        const snap = !pend.length && next.snap?.size ? next.snap : undefined
        if (snap) next.snap = undefined
        res = { rows, reset, snapshotStepIndices: snap, mtimeMs: st.mtimeMs }
      } catch (e) {
        if (!(e instanceof SyntaxError)) throw e
        const cur = await f.stat().catch(() => null)
        if (
          atZero &&
          cur?.size === st.size &&
          (await headOk(next.hd).catch(() => false))
        )
          throw e
        Object.assign(next, { id: '', off: 0, hd: EMPTY, snap: new Set() })
        res = { rows: [], reset: true, mtimeMs: cur?.mtimeMs ?? st.mtimeMs }
      }
      await f.close()
      f = undefined
      this.st = next
      return res
    } catch (e) {
      await f?.close().catch(() => undefined)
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
  let f: FileH | undefined
  let lastStepIndex = -1
  try {
    f = await open(await resolveBrainPath(root, id, TRANSCRIPT), 'r')
    let end = (await f.stat()).size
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
      const b = Buffer.concat([await readChunk(f, end - start, start), prefix])
      let lineEnd = b.length
      for (let i = b.lastIndexOf(10); i >= 0;) {
        const hit = visit(b.subarray(i + 1, lineEnd))
        if (hit) return hit
        lineEnd = i
        i = i ? b.lastIndexOf(10, i - 1) : -1
      }
      prefix = Buffer.from(b.subarray(0, lineEnd))
      checkLen(prefix.length)
      end = start
    }
    return visit(prefix) ?? { lastStepIndex }
  } catch (e) {
    if (c.isMissing(e)) return { lastStepIndex: -1 }
    throw e
  } finally {
    await f?.close()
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

function readVarint(buf: Uint8Array, pos: number) {
  let val = 0n
  for (let sh = 0n; pos < buf.length && sh <= 63n; sh += 7n) {
    const b = buf[pos++]
    val |= BigInt(b & 0x7f) << sh
    if ((b & 0x80) === 0) return { val, next: pos }
  }
  return pos === buf.length && buf.length > 0
}
function walkProto(
  b: Uint8Array,
  path: number[],
  cb: ProtoCb,
  trOk = false,
  d = 0,
): boolean {
  for (let pos = 0; pos < b.length;) {
    const tag = readVarint(b, pos)
    if (typeof tag === 'boolean') return trOk && tag
    pos = tag.next
    const [f, w] = [Number(tag.val >> 3n), Number(tag.val & 7n)]
    if (f <= 0 || f > 0x1fff_ffff) return false
    if (w === 1 || w === 5) {
      if ((pos += w === 1 ? 8 : 4) > b.length) return trOk
      continue
    }
    if (w !== 0 && w !== 2) return false
    const n = readVarint(b, pos)
    if (typeof n === 'boolean') return trOk && n
    pos = n.next
    if (w === 0) {
      if (d === path.length) cb(f, 0, n.val, false)
      continue
    }
    if (n.val > MAX_SAFE) return false
    const end = pos + Number(n.val)
    const tr = end > b.length
    if (tr && !trOk) return false
    const sub = b.subarray(pos, tr ? b.length : end)
    if (d === path.length) cb(f, 2, sub, tr)
    else if (f === path[d] && !walkProto(sub, path, cb, trOk, d + 1))
      return false
    if (tr) return true
    pos = end
  }
  return true
}

async function resolveDb(brainRoot: string, id: string) {
  const app = await realpath(dirname(brainRoot))
  await safeLstat(join(app, 'conversations'), true)
  const conv = await realUnder(app, 'conversations')
  const cand = join(conv, `${id}.db`)
  const st = (await safeLstat(cand, false))!
  await Promise.all(
    ['-wal', '-shm'].map((s) => safeLstat(`${cand}${s}`, false, true)),
  )
  return { dbPath: await realUnder(conv, `${id}.db`), dev: st.dev, ino: st.ino }
}

export async function readConversationCompactionWindow(
  root: string,
  id: string,
  min = -1,
  o?: DbOpt,
) {
  if (!c.sessionIdPattern.test(id)) return { genIdx: min }
  let db: DatabaseSync | undefined
  let genIdx = min
  try {
    db = openDb((await resolveDb(root, id)).dbPath, o)
    const out: { maxTokens?: number; estimatedTokens?: number } = {}
    const q =
      'SELECT idx, data FROM gen_metadata WHERE idx > ? ORDER BY idx DESC'
    for (const r of db.prepare(q).iterate(min) as Iterable<{
      idx?: unknown
      data?: unknown
    }>) {
      const idx = int(r.idx)
      if (idx !== undefined && idx >= 0) genIdx = Math.max(genIdx, idx)
      if (!(r.data instanceof Uint8Array)) continue
      const cur: typeof out = {}
      if (
        walkProto(r.data, [1, 9, 10], (f, w, v) => {
          const n = w === 0 ? (v as bigint) : 0n
          if (n > 0n && n <= MAX_SAFE && (f === 4 || f === 1))
            cur[f === 4 ? 'maxTokens' : 'estimatedTokens'] = Number(n)
        })
      ) {
        if (cur.maxTokens !== undefined) out.maxTokens ??= cur.maxTokens
        if (cur.estimatedTokens !== undefined)
          out.estimatedTokens ??= cur.estimatedTokens
      }
      if (out.maxTokens !== undefined) break
    }
    return { ...out, genIdx }
  } catch (e) {
    if (e instanceof BrainEscapeError) throw e
    return { genIdx }
  } finally {
    db?.close()
  }
}

const parseApiErr = (s: string) => {
  const g = s.match(/Error (\d{3}), Message: (.+?), Status: ([A-Z_]+)/s)
  if (g) return { code: +g[1], name: g[3], detail: clean(g[2]) }
  const a = s.match(/(?<![A-Z_])([A-Z_]+) \(code (\d{3})\): (\P{Cc}+)/u)
  return a ? { code: +a[2], name: a[1], detail: clean(a[3]) } : undefined
}
export function classifyStepError(inp: {
  stepType?: number
  payloadText?: string
  shortError?: string
  userError?: string
  stopReason?: string
  reachedModel: boolean
}) {
  const { stepType, payloadText: txt = '', shortError: sh, stopReason } = inp
  const isErr = stepType === 17
  const isRef = stopReason === 'refusal'
  if (!isErr && !isRef) return
  if (isErr && !isRef) {
    const raw = sh || txt
    const s2 = raw.replace(/[\x00-\x08\x0b\x0c\x0e-\x1f\x7f\uFFFD]+/g, '')
    if (raw && [raw, s2].some((s) => isRetryWarningMessage(s.trim()))) return
  }
  const srcs = [sh, txt].filter((s): s is string => Boolean(s))
  const hit = (re: RegExp) => srcs.some((s) => re.test(s))
  const pick = (re: RegExp) => srcs.map((s) => s.match(re)?.[1]).find(Boolean)
  const api = srcs.map(parseApiErr).find(Boolean)
  if (hit(THINKING_RE))
    return 'Corrupted thinking block signature remains in native session history. Start a new session to continue.'
  if (
    hit(/\breason:QUOTA_EXHAUSTED\b|\bRESOURCE_EXHAUSTED\b/) ||
    api?.code === 429 ||
    /^(?:RESOURCE|QUOTA)_EXHAUSTED$/.test(api?.name ?? '') ||
    (isRef && hit(/\b(?:quota|rate[\s_-]?limit|too many requests|429)\b/i))
  ) {
    const [ts, dl] = [pick(RESET_TS_RE), pick(RESET_DELAY_RE)]
    const d = [ts && `resets at ${ts}`, dl && `retry in ${dl}`].filter(Boolean)
    return c.truncateDetached(
      `Quota exhausted or rate limited${d.length ? ` (${d.join(', ')})` : ''}.`,
    )
  }
  if (api)
    return c.truncateDetached(
      `${api.name} (${api.code})${api.detail ? `: ${api.detail}` : ''}`,
    )
  if (isRef)
    return inp.reachedModel
      ? 'Model refused to complete the turn.'
      : 'Request was refused before reaching the model (quota exhausted or rate limited).'
  const fb = [sh, inp.userError, txt].map((s) => clean(s ?? '')).find(Boolean)
  return c.truncateDetached(fb || 'Upstream API error recorded by agy')
}

export async function captureConversationStepBaseline(
  root: string,
  id: string,
  o?: DbOpt,
): Promise<StepErrorBaseline> {
  if (!c.sessionIdPattern.test(id)) return { maxIdx: -1 }
  let base: StepErrorBaseline = { maxIdx: -1 }
  let db: DatabaseSync | undefined
  try {
    const st = await resolveDb(root, id)
    base = { maxIdx: -1, dev: st.dev, ino: st.ino }
    db = openDb(st.dbPath, o)
    const r = db.prepare('SELECT COALESCE(MAX(idx), -1) m FROM steps').get() as
      { m?: unknown } | undefined
    const n = int(r?.m)
    return { ...base, maxIdx: n !== undefined && n >= -1 ? n : -1 }
  } catch (e) {
    if (base.dev !== undefined && String(e).includes('no such table'))
      return base
    return base.dev === undefined && c.isMissing(e)
      ? base
      : { ...base, unreadable: true }
  } finally {
    db?.close()
  }
}

export async function readConversationStepError(
  root: string,
  id: string,
  base: StepErrorBaseline,
  stop?: string,
  o?: DbOpt,
) {
  const fb = () =>
    stop === 'refusal'
      ? classifyStepError({ stopReason: 'refusal', reachedModel: false })
      : undefined
  const { maxIdx, dev, ino, unreadable } = base
  if (unreadable || !c.sessionIdPattern.test(id)) return fb()
  let db: DatabaseSync | undefined
  try {
    const st = await resolveDb(root, id)
    if ((dev ?? ino) !== undefined && (st.dev !== dev || st.ino !== ino))
      return fb()
    db = openDb(st.dbPath, o)
    type StepRow = { t?: unknown; p?: unknown; e?: unknown }
    const sel = (ex = '') =>
      db!
        .prepare(
          `SELECT step_type t,substr(step_payload,1,16384) p${ex} FROM steps WHERE idx>? ORDER BY idx DESC LIMIT 1`,
        )
        .get(maxIdx) as StepRow | undefined
    let row: StepRow | undefined
    try {
      row = sel(',substr(error_details,1,8192) e')
    } catch (e) {
      if (!String(e).includes('no such column')) throw e
      row = sel()
    }
    const qm = 'SELECT 1 FROM steps WHERE idx>? AND step_type=15 LIMIT 1'
    const reachedModel = db.prepare(qm).get(maxIdx) !== undefined
    const stepType = int(row?.t)
    let proto: { userError?: string; shortError?: string } = {}
    if (
      stepType === 17 &&
      row?.p instanceof Uint8Array &&
      !walkProto(
        row.p,
        [24, 3],
        (f, w, v, tr) => {
          if (w === 2 && !tr && (f === 1 || f === 2))
            proto[f === 1 ? 'userError' : 'shortError'] = utf8(v as Uint8Array)
        },
        true,
      )
    )
      proto = {}
    const payloadText =
      [stepType === 17 ? sqlText(row?.p) : '', sqlText(row?.e)]
        .filter(Boolean)
        .join('\n') || undefined
    return classifyStepError({
      ...proto,
      stepType,
      payloadText,
      stopReason: stop,
      reachedModel,
    })
  } catch {
    return fb()
  } finally {
    db?.close()
  }
}
