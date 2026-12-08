import { lstat, realpath } from 'node:fs/promises'
import { dirname, join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { BrainEscapeError, isRetryWarningMessage } from './brain-io.ts'
import * as c from './common.ts'

type DbOpt = { openDb?: (path: string) => DatabaseSync }
type Cb = (f: number, w: 0 | 2, v: bigint | Uint8Array, tr: boolean) => void
type GenRow = { idx?: unknown; data?: unknown }
type StepRow = { t?: unknown; p?: unknown; e?: unknown }
const MAX_SAFE = BigInt(Number.MAX_SAFE_INTEGER)
const int = (v: unknown) =>
  typeof v === 'number' && Number.isInteger(v) ? v : undefined
const utf8 = (v: Uint8Array) => Buffer.from(v).toString('utf8')
const sqlText = (v: unknown) =>
  typeof v === 'string' ? v : v instanceof Uint8Array ? utf8(v) : ''
const openDb = (p: string, o?: DbOpt) =>
  o?.openDb?.(p) ?? new DatabaseSync(p, { readOnly: true, timeout: 50 })

function readVarint(buf: Uint8Array, pos: number) {
  let val = 0n
  for (let sh = 0n; pos < buf.length && sh <= 63n; sh += 7n) {
    const b = buf[pos++]
    val |= BigInt(b & 0x7f) << sh
    if ((b & 0x80) === 0) return { val, next: pos }
  }
  return pos === buf.length && buf.length > 0
}
function walk(
  b: Uint8Array,
  path: number[],
  cb: Cb,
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
    else if (f === path[d] && !walk(sub, path, cb, trOk, d + 1)) return false
    if (tr) return true
    pos = end
  }
  return true
}
async function safeLstat(p: string, dir: boolean, opt = false) {
  const st = await lstat(p, { bigint: true }).catch((e) =>
    opt && c.isMissing(e) ? undefined : Promise.reject(e),
  )
  if (st && (st.isSymbolicLink() || (dir ? !st.isDirectory() : !st.isFile())))
    throw new BrainEscapeError()
  return st
}
async function resolveDb(brainRoot: string, id: string) {
  const app = await realpath(dirname(brainRoot))
  const convP = join(app, 'conversations')
  await safeLstat(convP, true)
  const conv = await realpath(convP)
  if (!c.isContainedIn(conv, app)) throw new BrainEscapeError()
  const cand = join(conv, `${id}.db`)
  const st = (await safeLstat(cand, false))!
  await Promise.all(
    ['-wal', '-shm'].map((s) => safeLstat(`${cand}${s}`, false, true)),
  )
  const dbPath = await realpath(cand)
  if (!c.isContainedIn(dbPath, conv)) throw new BrainEscapeError()
  return { dbPath, dev: st.dev, ino: st.ino }
}

export async function readConversationCompactionWindow(
  root: string,
  id: string,
  min = -1,
  o?: DbOpt,
) {
  if (!c.sessionIdPattern.test(id)) return { genIdx: min }
  let genIdx = min
  let db: DatabaseSync | undefined
  try {
    db = openDb((await resolveDb(root, id)).dbPath, o)
    const out: { maxTokens?: number; estimatedTokens?: number } = {}
    const sql =
      'SELECT idx, data FROM gen_metadata WHERE idx > ? ORDER BY idx DESC'
    for (const r of db.prepare(sql).iterate(min) as Iterable<GenRow>) {
      const idx = int(r.idx)
      if (idx !== undefined && idx >= 0) genIdx = Math.max(genIdx, idx)
      if (!(r.data instanceof Uint8Array)) continue
      const cur: typeof out = {}
      if (
        walk(r.data, [1, 9, 10], (f, w, v) => {
          const n = w === 0 ? (v as bigint) : 0n
          if (n > 0n && n <= MAX_SAFE && (f === 4 || f === 1))
            cur[f === 4 ? 'maxTokens' : 'estimatedTokens'] = Number(n)
        })
      )
        for (const k of ['maxTokens', 'estimatedTokens'] as const)
          if (cur[k] !== undefined) out[k] ??= cur[k]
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
export interface StepErrorBaseline {
  readonly maxIdx: number
  readonly dev?: bigint
  readonly ino?: bigint
  readonly unreadable?: boolean
}
const clean = (s: string) => s.replace(/[\p{Cc}\uFFFD\s]+/gu, ' ').trim()
const parseApiErr = (s: string) => {
  const g = s.match(/Error (\d{3}), Message: (.+?), Status: ([A-Z_]+)/s)
  if (g) return { code: +g[1], name: g[3], detail: clean(g[2]) }
  const a = s.match(/(?<![A-Z_])([A-Z_]+) \(code (\d{3})\): (\P{Cc}+)/u)
  return a ? { code: +a[2], name: a[1], detail: clean(a[3]) } : undefined
}
const THINKING_RE =
  /\bmessages\.\d+\.content\.\d+(?:\.thinking\.signature: Field required|: Invalid `signature` in `thinking` block)/
const RESET_TS_RE =
  /quotaResetTimeStamp["'=:\s\x00-\x1f]+([0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9:.+-]+Z?)/
const RESET_DELAY_RE =
  /(?:quotaResetDelay|retryDelay)["'=:\s\x00-\x1f]+((?:\d+(?:\.\d+)?(?:ns|[µμ]s|ms|s|m|h))+)/
type ErrInput = {
  stepType?: number
  payloadText?: string
  shortError?: string
  userError?: string
  stopReason?: string
  reachedModel: boolean
}

export function classifyStepError(inp: ErrInput) {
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
      !walk(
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
