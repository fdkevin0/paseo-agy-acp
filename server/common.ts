/** Shared primitives, type guards, bounded caches, and formatting helpers. */
import { sep } from 'node:path'

// Paseo's server bundler forbids importing root files outside client/, server/, or shared/.
export const PACKAGE_VERSION = '0.2.2'
export type Rec = Record<string, unknown>
export type EnvMap = Readonly<Record<string, string | undefined>>
export const sessionIdPattern = /^[a-f0-9]{8}-(?:[a-f0-9]{4}-){3}[a-f0-9]{12}$/i
export const cleanToolName = (n: string) => n.replace(/^default_api:/, '')
const unwrapToolTitle = (t: string) => cleanToolName(t.replace(/^Run\s+/i, ''))
export const normalizeToolCandidate = (exp?: string, title?: string | null) =>
  exp !== undefined ? cleanToolName(exp) : unwrapToolTitle(title ?? '')
type NativeTool =
  | 'invoke_subagent'
  | 'send_message'
  | 'manage_subagents'
  | 'manage_task'
  | 'schedule'
export const isNativeToolName = (n: string, expected: NativeTool) =>
  unwrapToolTitle(n) === expected
export const isAskQuestionName = (n: string) =>
  /^ask_question$/i.test(cleanToolName(n))
type PlanTool = 'switch_mode' | 'exit_plan_mode' | 'enter_plan_mode'
export function classifyPlanModeTool(
  exp?: string,
  title?: string | null,
  kind?: string | null,
) {
  const raw = normalizeToolCandidate(exp, title)
  const m = raw.match(/^(?:contrib:)?(switch_mode|(?:enter|exit)_plan_mode)$/i)
  if (m) return m[1].toLowerCase() as PlanTool
  const foreign =
    !/^(?:contrib|default_api):/i.test(raw) &&
    /^[a-z0-9_-]+:[a-z0-9_.-]+$/i.test(raw)
  if (exp !== undefined || kind !== 'switch_mode' || foreign) return
  return /^mcp_|^call_mcp_tool$/i.test(raw) ? undefined : 'switch_mode'
}
export const record = (v: unknown): Rec =>
  v && typeof v === 'object' && !Array.isArray(v) ? (v as Rec) : {}
export const str = (v: unknown) => (typeof v === 'string' ? v : undefined)
export const num = (v: unknown) =>
  typeof v === 'number' && Number.isFinite(v) ? v : undefined
export const nonnegative = (v: unknown): v is number =>
  typeof v === 'number' && Number.isFinite(v) && v >= 0
export const text = (v: unknown) =>
  typeof v === 'string' && v.trim() ? v.trim() : undefined
export const pickStr = (o: Rec, ...ks: string[]) =>
  ks.map((k) => str(o[k])).find((v) => v !== undefined)
export function mergeEnv(
  base: EnvMap | undefined,
  override?: EnvMap,
  ci = process.platform === 'win32',
) {
  const out: Record<string, string> = {},
    seen = ci ? new Map<string, string>() : undefined
  for (const src of [base, override])
    for (const [k, v] of Object.entries(src ?? {})) {
      if (typeof v !== 'string') continue
      const prev = seen?.get(k.toLowerCase())
      if (prev && prev !== k) delete out[prev]
      seen?.set(k.toLowerCase(), k)
      out[k] = v
    }
  return out
}
export const detachString = (v: string) =>
  v ? Buffer.from(v, 'utf16le').toString('utf16le') : ''
export function truncateDetached(v: string, max = 512) {
  const cs = v.length > max ? [...v] : undefined
  return detachString(
    cs && cs.length > max ? `${cs.slice(0, max - 1).join('')}…` : v,
  )
}
export const isContainedIn = (target: string, base: string) =>
  target.startsWith(base === sep ? sep : base + sep)
export const isMissing = (e: unknown) =>
  ['ENOENT', 'ENOTDIR'].includes((e as NodeJS.ErrnoException)?.code ?? '')
export function setBounded<K, V>(map: Map<K, V>, key: K, val: V, max: number) {
  map.delete(key)
  while (map.size >= max && map.size > 0) map.delete(map.keys().next().value!)
  map.set(key, val)
}
export function formatErrorMessage(e: unknown): string {
  if (!(e instanceof Error)) return String(e)
  const raw = (e as { data?: unknown }).data
  const d = text(raw) ?? text(record(raw).details) ?? text(record(raw).message)
  return d && !e.message.includes(d) ? `${e.message}: ${d}` : e.message
}
