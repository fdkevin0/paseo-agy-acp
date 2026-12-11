import type {
  ProviderEvent,
  ProviderTimelineItem,
} from '@getpaseo/plugin/server/provider'
import { isNativeToolName as isTool, sessionIdPattern } from './common.ts'
import {
  readSubagents,
  type SubagentRecord,
  type TranscriptReader,
} from './brain-store.ts'
import { watchBrain, type BrainWatchHandle } from './brain.ts'

export const isSubagentMessage = (name: string) => isTool(name, 'send_message')
type Opts = {
  sessionId: string
  cwd: string
  brainRoot: string
  capabilities: readonly string[]
  emit: (event: ProviderEvent) => void
  getNativeId: () => string
  isParentTurnActive: () => boolean
  isLoading: () => boolean
  isSuppressingReplay?: () => boolean
  isUnavailable: () => boolean
  retryTimeoutMs?: number
  mcpServerNames?: readonly string[]
  readSubagents?: typeof readSubagents
  createTranscriptReader?: () => TranscriptReader
}

export class SubagentRegistry {
  private children = new Map<string, BrainWatchHandle>()
  private parents = new Map<string, string>()
  private killed = new Set<string>()
  private canceling = false
  private cancelGen = 0
  private readonly o: Opts
  constructor(opts: Opts) {
    this.o = opts
  }
  private key = (id: string) => `${this.o.sessionId}:child:${id}`
  private list = () => [...this.children.values()]
  private blocked = () => this.canceling || !!this.o.isSuppressingReplay?.()
  hasChild = (id: string) => this.children.has(this.key(id))
  isChildResumable = (id: string) => {
    const k = this.key(id)
    return !this.killed.has(k) && !!this.children.get(k)?.isStopped()
  }
  hasRunningChildren = () => this.list().some((c) => c.isRunning())
  cancelRunning = () =>
    this.list().flatMap((c) => (c.isRunning() ? [c.cancel()] : []))
  waitCurrentReady = () =>
    Promise.all(this.list().map((c) => c.ready)).then(() => {})
  private async drain(
    run: (c: BrainWatchHandle) => Promise<void>,
    pick = (_: BrainWatchHandle) => true,
    stop?: () => boolean,
  ) {
    const seen = new Set<BrainWatchHandle>()
    while (!stop?.()) {
      const batch = this.list().filter((c) => !seen.has(c) && pick(c))
      if (!batch.length) break
      batch.forEach((c) => seen.add(c))
      await Promise.all(batch.map(run))
    }
  }
  flushActive = () =>
    this.drain(
      (c) => c.flush(),
      (c) => !c.isStopped(),
    )
  waitNestedReady = () => this.drain((c) => c.ready)
  async cancelAll() {
    const gen = ++this.cancelGen
    this.canceling = true
    try {
      const done = () => gen !== this.cancelGen
      await this.drain((c) => c.cancel(), undefined, done)
    } finally {
      if (gen === this.cancelGen) this.canceling = false
    }
  }
  forceStopAll() {
    this.cancelGen++
    this.canceling = false
    this.children.forEach((c) => c.forceCancel())
  }
  rememberSubagents = (
    subs: readonly SubagentRecord[],
    pid = this.o.getNativeId(),
  ) => {
    const rootId = this.o.getNativeId()
    for (const { conversationId: cid, state } of subs) {
      if (cid !== rootId && cid !== pid && !this.parents.has(cid))
        this.parents.set(cid, pid)
      if (state !== 'SUBAGENT_STATE_KILLED') continue
      const k = this.key(cid)
      this.killed.add(k)
      if (!this.o.isLoading()) void this.children.get(k)?.cancel()
    }
  }
  syncKilledChildren = async (
    subs?: readonly SubagentRecord[],
    pid = this.o.getNativeId(),
  ) => {
    const read = this.o.readSubagents ?? readSubagents
    const rows = subs ?? (await read(this.o.brainRoot, pid).catch(() => []))
    this.rememberSubagents(rows, pid)
    if (!this.o.isLoading())
      await Promise.all(
        [...this.killed].map((k) => this.children.get(k)?.cancel()),
      )
  }
  async prepareMessageItem(item: ProviderTimelineItem): Promise<boolean> {
    if (item.type !== 'tool_call' || item.detail.type !== 'sub_agent')
      return true
    if (!isSubagentMessage(item.name)) return true
    const id = item.detail.childSessionId
    delete item.detail.childSessionId
    if (this.blocked()) return false
    await this.syncKilledChildren()
    if (this.blocked() || this.o.isUnavailable()) return false
    if (id !== undefined) item.detail.childSessionId = id
    return true
  }
  canLinkChild = (id: string, pid: string, name: string) => {
    const { o } = this
    const k = this.key(id)
    const spawn = isTool(name, 'invoke_subagent')
    const p = this.parents.get(id)
    const alive =
      o.isLoading() || spawn || !this.killed.has(k) || this.children.has(k)
    return (
      !o.isUnavailable() &&
      (spawn || isSubagentMessage(name)) &&
      o.capabilities.includes('session.subsession') &&
      sessionIdPattern.test(id) &&
      id !== o.getNativeId() &&
      alive &&
      (p === pid || (spawn && !p))
    )
  }
  linkSubsession(parentSid: string, pid: string, item: ProviderTimelineItem) {
    if (item.type !== 'tool_call') return
    const { o } = this
    if (item.detail.type === 'sub_agent') {
      const id = item.detail.childSessionId
      delete item.detail.childSessionId
      if (this.blocked() || !id || !this.canLinkChild(id, pid, item.name))
        return
      this.parents.set(id, pid)
      const cid = this.key(id)
      const cur = this.children.get(cid)
      const canRes = cur && this.isChildResumable(id) && !o.isLoading()
      if (canRes && isSubagentMessage(item.name)) cur.resume()
      else if (!cur) {
        o.emit({
          type: 'session.opened',
          sessionId: cid,
          parentSessionId: parentSid,
          toolCallId: item.callId,
          cwd: o.cwd,
          capabilities: ['session.subsession'],
          restoration: 'parent',
          title: item.detail.subAgentType ?? 'Antigravity subagent',
        })
        o.emit({ type: 'session.ready', sessionId: cid })
        const onEv = (e: ProviderEvent) => {
          if (o.isUnavailable()) return
          if (e.type === 'timeline.item') this.linkSubsession(cid, id, e.item)
          o.emit(e)
        }
        const child = watchBrain(
          o.brainRoot,
          id,
          cid,
          onEv,
          1000,
          o.isParentTurnActive,
          (s) => this.rememberSubagents(s, id),
          o.retryTimeoutMs,
          o.mcpServerNames,
          o.createTranscriptReader?.(),
        )
        this.children.set(cid, child)
        void child.ready.then(() => {
          if (this.killed.has(cid)) return child.cancel()
        })
      }
      item.detail.childSessionId = cid
    }
    const mgmt =
      item.status === 'completed' && isTool(item.name, 'manage_subagents')
    if (!this.blocked() && mgmt) void this.syncKilledChildren(undefined, pid)
  }
  closeAll() {
    this.canceling = false
    for (const [id, stop] of this.children)
      (stop(), this.o.emit({ type: 'session.closed', sessionId: id }))
    this.children.clear()
  }
}
