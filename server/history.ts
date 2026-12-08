import type { ToolCall } from '@agentclientprotocol/sdk/unstable'
import type { ProviderTimelineItem } from '@getpaseo/plugin/server/provider'
import { sameJson, type InboxState, type SubagentRecord } from './brain-io.ts'
import { BrainTranscriptProjector } from './brain-projector.ts'
import { record } from './common.ts'
import { mergeSubagentChildId, toolDetail } from './mapping.ts'

export interface HistoryEntry {
  item: ProviderTimelineItem
  timestamp?: string
  resultProvided?: boolean
  verified?: boolean
  anchor?: boolean
}
type Entries = readonly HistoryEntry[]
type ToolItem = Extract<ProviderTimelineItem, { type: 'tool_call' }>
const userReqRe =
  /<USER_REQUEST>\r?\n([\s\S]*)\r?\n<\/USER_REQUEST>(?:\r?\n<ADDITIONAL_METADATA>[\s\S]*<\/ADDITIONAL_METADATA>)?((?:\n\[image\])*)\s*$/
const normUser = (t: string) => {
  const m = t.match(userReqRe)
  return m ? [m[1], m[2].replace(/^\n/, '')].filter(Boolean).join('\n') : t
}
const UNLOCATED =
  'History contains a context compaction whose exact position is unknown.'

export function alignReplayTools(
  rows: readonly Record<string, unknown>[],
  acpIds: readonly string[],
) {
  let slots = 0
  let first: number | undefined
  for (const raw of rows) {
    const r = record(raw)
    const s = Number(r.step_index)
    if (first === undefined && Number.isInteger(s)) first = s
    if (r.type === 'PLANNER_RESPONSE' && Array.isArray(r.tool_calls))
      slots += r.tool_calls.length
  }
  if (!slots || !acpIds.length || slots === acpIds.length) return [...acpIds]
  if (slots < acpIds.length && (first ?? 0) > 0) return acpIds.slice(-slots)
  return Array.from({ length: slots }, (_, i) => acpIds[i])
}

export function mergeCompactionHistory(acp: Entries, brain: Entries) {
  const idCnt = new Map<string, number>()
  const callCnt = new Map<string, number>()
  const acpTools = new Map<string, [ToolItem, number, boolean?]>()
  acp.forEach(({ item, resultProvided }, i) => {
    if ('id' in item) idCnt.set(item.id, (idCnt.get(item.id) ?? 0) + 1)
    if (item.type !== 'tool_call') return
    callCnt.set(item.callId, (callCnt.get(item.callId) ?? 0) + 1)
    acpTools.set(item.callId, [item, i, resultProvided])
  })
  const key = (e: HistoryEntry, b?: boolean) => {
    const it = e.item
    if (it.type === 'tool_call') {
      const m = (callCnt.get(it.callId) ?? 0) > 1
      const no =
        !e.verified || (e.anchor === false && (!m || it.status !== 'running'))
      if (b && no) return
      return `t\0${it.callId}${m ? `\0${it.status === 'running' ? 'r' : 't'}` : ''}`
    }
    if (!('text' in it) || (!b && (idCnt.get(it.id) ?? 0) > 1)) return
    const t = it.type === 'user_message' ? normUser(it.text) : it.text
    return t ? `${it.type}\0${t}` : undefined
  }
  const uniq = (l: Entries, lo: number, hi: number, b?: boolean) => {
    const m = new Map<string, number | null>()
    for (let i = lo; i < hi; i++) {
      const k = key(l[i], b)
      if (k) m.set(k, m.has(k) ? null : i)
    }
    return m
  }
  const match = (a0: number, a1: number, b0: number, b1: number) => {
    const aPos = uniq(acp, a0, a1)
    const bPos = uniq(brain, b0, b1, true)
    const out: [number, number, boolean][] = []
    for (let i = b0; i < b1; i++) {
      const k = key(brain[i], true)
      const p = k ? aPos.get(k) : undefined
      if (p != null && bPos.get(k!) === i)
        out.push([i, p, brain[i].item.type === 'tool_call'])
    }
    const ok = (l: typeof out) => l.every((a, i) => !i || l[i - 1][1] < a[1])
    const tools = out.filter((a) => a[2])
    return ok(out)
      ? ([out, false] as const)
      : ([ok(tools) ? tools : [], true] as const)
  }
  const [ga, conf] = match(0, acp.length, 0, brain.length)
  const anchors = conf
    ? [...ga]
    : ga.flatMap((a, i) => {
        const p = ga[i - 1]
        const gap =
          p && p[1] + 1 < a[1] && p[0] + 1 < a[0]
            ? match(p[1] + 1, a[1], p[0] + 1, a[0])[0]
            : []
        return [...gap, a]
      })
  const slots = new Map<number, HistoryEntry[]>()
  const trail: HistoryEntry[] = []
  const seenCp = new Set<string>()
  const ins = (i: number, e: HistoryEntry) =>
    slots.set(i, [...(slots.get(i) ?? []), e])
  let cur = 0
  brain.forEach((entry, idx) => {
    while (cur < anchors.length && anchors[cur][0] < idx) cur++
    const l = cur > 0 ? anchors[cur - 1][1] + 1 : 0
    const r = cur < anchors.length ? anchors[cur][1] : acp.length
    const it = entry.item
    if (it.type === 'compaction') {
      if (seenCp.has(it.id)) return
      seenCp.add(it.id)
      if (anchors.length && l === r) return void ins(l, entry)
      const item: ProviderTimelineItem = {
        id: `${it.id}:unlocated`,
        type: 'notification',
        level: 'info',
        message: UNLOCATED,
      }
      return void trail.push({ item })
    }
    if (it.type !== 'tool_call' || it.status === 'running') return
    const ex = acpTools.get(it.callId)
    if (!ex) return void (l === r ? ins(l, entry) : trail.push(entry))
    if (!entry.verified) return
    const [exIt, exIdx, hasRes] = ex
    if (exIt.status === 'running') return void ins(exIdx + 1, entry)
    if (!hasRes)
      return void ins(exIdx + 1, {
        ...entry,
        item: { ...exIt, detail: it.detail },
      })
    const detail = mergeSubagentChildId(exIt.detail, it.detail)
    if (detail !== exIt.detail) ins(exIdx + 1, { item: { ...exIt, detail } })
  })
  return acp
    .flatMap((e, i) => [...(slots.get(i) ?? []), e])
    .concat(slots.get(acp.length) ?? [], trail)
}

export function projectReplayHistory(p: {
  mcpServerNames?: readonly string[]
  sessionId: string
  rows: readonly Record<string, unknown>[]
  inbox: InboxState
  subagents: readonly SubagentRecord[]
  acpHistory: Entries
  acpToolCallIds: readonly string[]
  acpToolSnapshots: ReadonlyMap<string, Readonly<ToolCall>>
  acpResultProvided: (callId: string) => boolean
}) {
  const { rows, inbox: ib, subagents: subs, acpToolSnapshots: snaps } = p
  const proj = new BrainTranscriptProjector(
    p.sessionId,
    undefined,
    false,
    p.mcpServerNames,
  )
  const claimed = new Set(ib.stepCallIds.values())
  for (const s of subs) if (s.spawnCallId) claimed.add(s.spawnCallId)
  const aligned = alignReplayTools(rows, p.acpToolCallIds).map((id) =>
    id && claimed.has(id) ? undefined : id,
  )
  const ver = new Set<string>()
  let slot = 0
  for (const raw of rows) {
    const r = record(raw)
    if (r.type !== 'PLANNER_RESPONSE' || !Array.isArray(r.tool_calls)) continue
    r.tool_calls.forEach((v, idx) => {
      const t = record(v)
      const id = aligned[slot++]
      const sn = id ? snaps.get(id) : undefined
      const nat =
        (typeof t.id === 'string' && !!t.id) ||
        ib.stepCallIds.has(Number(r.step_index) + idx + 1)
      if (id && !nat && sn?.rawInput != null && sameJson(t.args, sn.rawInput))
        ver.add(id)
    })
  }
  proj.syncMetadata(ib, subs)
  proj.bindToolCallIds(aligned, ver)
  const brain: HistoryEntry[] = []
  let lastKnownStepIndex = -1
  for (const row of rows) {
    const step = Number(row.step_index)
    if (Number.isInteger(step) && step > lastKnownStepIndex)
      lastKnownStepIndex = step
    const ts =
      typeof row.created_at === 'string' ? { timestamp: row.created_at } : {}
    const projected = proj.project(row)
    if (proj.lastBackgroundAnchor)
      brain.push({ ...proj.lastBackgroundAnchor, anchor: true, ...ts })
    const isRes = row.type === 'GENERIC' || row.type === 'SYSTEM_MESSAGE'
    const noA = row.type === 'PLANNER_RESPONSE' || row.type === 'SYSTEM_MESSAGE'
    for (let item of projected) {
      let ok = false
      let anchor = true
      if (item.type === 'tool_call') {
        ok = proj.isVerifiedItem(item)
        anchor = !noA
        if (
          ok &&
          item.status !== 'running' &&
          isRes &&
          !p.acpResultProvided(item.callId)
        ) {
          const sn = snaps.get(item.callId)
          if (sn?.rawInput != null) {
            const d = toolDetail({ ...sn, rawOutput: proj.toolRawOutput(item) })
            item = { ...item, detail: mergeSubagentChildId(d, item.detail) }
          }
        }
      }
      brain.push({ item, verified: ok, anchor, ...ts })
    }
  }
  return {
    entries: mergeCompactionHistory(p.acpHistory, brain),
    lastKnownStepIndex,
  }
}
