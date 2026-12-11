import { z } from 'zod'
import type * as p from '@getpaseo/plugin/server/provider'
import * as c from './common.ts'

type ToolId = { name?: unknown; title?: string | null; rawInput?: unknown }
type Strs = readonly string[]

const m = z.record(z.string(), z.unknown()).nullish()
const s = z.string().min(1)
const K = z.enum(['allow_once', 'allow_always', 'reject_once', 'reject_always'])
const opt = z.object({ optionId: s, name: z.string(), kind: K, _meta: m })
const tc = z.object({
  toolCallId: s,
  title: z.string().nullish(),
  rawInput: z.json().optional(),
})
export const RequestPermissionRequestSchema = z
  .object({
    sessionId: s,
    toolCall: tc.passthrough(),
    options: z.array(opt.passthrough()).min(1),
    _meta: m,
  })
  .passthrough()

/** Resolve protocol MCP identities only; display labels must never become permission keys. */
export function resolveMcpToolIdentity(call: ToolId, servers: Strs = []) {
  const name = c.normalizeToolCandidate(c.str(call.name), call.title)
  if (name === 'call_mcp_tool') {
    const inp = c.record(call.rawInput)
    const server = c.pickStr(inp, 'ServerName', 'serverName', 'server')
    const tool = c.pickStr(inp, 'ToolName', 'toolName', 'tool')
    return server && tool ? { server, tool } : undefined
  }
  const cands = [...new Set(servers)].flatMap((s) =>
    s && name.startsWith(`mcp_${s}_`) && name.length > s.length + 5
      ? [{ server: s, tool: name.slice(s.length + 5) }]
      : [],
  )
  if (!cands.length && name.startsWith('mcp_paseo_') && name.length > 10)
    cands.push({ server: 'paseo', tool: name.slice(10) })
  return cands.length === 1 ? cands[0] : undefined
}
export const toolDisplayName = (call: ToolId, servers: Strs = []) => {
  const mcp = resolveMcpToolIdentity(call, servers)
  return mcp
    ? `${mcp.server}.${mcp.tool}`
    : c.cleanToolName(c.str(call.name) ?? call.title ?? 'Tool')
}
export function pickPermissionOption<
  T extends { optionId: string; kind: string },
>(options: readonly T[], behavior: 'allow' | 'deny', id?: string) {
  const pf = behavior === 'allow' ? 'allow' : 'reject'
  return id
    ? options.find((o) => o.optionId === id && o.kind.startsWith(pf))
    : (options.find((o) => o.kind === `${pf}_once`) ??
        options.find((o) => o.kind.startsWith(pf)))
}
export function permissionKind(
  req: {
    options: ReadonlyArray<{ kind: string }>
    toolCall: { toolCallId?: string; title?: string | null; kind?: unknown }
  },
  detail: p.ProviderToolCallDetail,
): 'question' | 'mode' | 'plan' | 'tool' {
  const t = req.toolCall
  const exp = c.str(c.record(t).name)
  const allow = req.options
    .map((o) => o.kind)
    .filter((k) => k.startsWith('allow'))
  if (
    t.toolCallId?.startsWith('interaction_') ||
    new Set(allow).size < allow.length ||
    c.isAskQuestionName(c.normalizeToolCandidate(exp, t.title))
  )
    return 'question'
  if (c.classifyPlanModeTool(exp, t.title, c.str(t.kind))) return 'mode'
  return detail.type === 'plan' ? 'plan' : 'tool'
}
export function extractSecurityWarning(req: {
  _meta?: unknown
  toolCall?: { _meta?: unknown }
  options: ReadonlyArray<{ optionId: string; _meta?: unknown }>
}) {
  const [warnings, warnedOptionIds] = [new Set<string>(), new Set<string>()]
  const add = (meta: unknown, id?: string) => {
    const raw = c.record(meta)['agy.security.warning']
    const o = c.record(raw)
    const w =
      c.text(raw) ??
      [c.text(o.title), c.text(o.message)].filter(Boolean).join(': ')
    if (!w) return
    warnings.add(w)
    if (id !== undefined) warnedOptionIds.add(id)
  }
  add(req._meta)
  add(req.toolCall?._meta)
  for (const o of req.options) add(o._meta, o.optionId)
  if (warnings.size)
    return {
      description: c.truncateDetached([...warnings].join('\n')),
      warnedOptionIds: warnedOptionIds as ReadonlySet<string>,
    }
}
export function isPreapprovedMcpTool(
  call: ToolId,
  policy: p.ProviderToolPolicy | undefined,
  servers: Strs = [],
) {
  const id = resolveMcpToolIdentity(call, servers)
  return Boolean(
    id &&
    policy?.preapproved.some(
      (g) => g.kind === 'mcp' && g.server === id.server && g.tool === id.tool,
    ),
  )
}
