import * as P from '@getpaseo/plugin/server/provider'
import { formatErrorMessage, record, str } from './common.ts'
import { configState } from './mapping.ts'
import * as pf from './preflight.ts'
import { ReportedRequestError, SessionManager } from './session.ts'
import * as tr from './transport.ts'
import { AgyUsageSource } from './usage.ts'

const supported =
  'prompt.message prompt.command prompt.image session.configure session.launch_wrap session.list session.persistence session.can_stop_runtime permission permission.tool_policy request.cancel session.subsession'.split(
    ' ',
  ) as Parameters<typeof P.negotiateProviderCapabilities>[1]
const CANCELED = 'Request canceled'
const CLOSED = 'Provider connection is closed'
const NOOP = () => {}
type Cat = { p: Promise<P.ProviderCatalog>; ac: AbortController; n: number }
type ProviderOpts = { connectAcp?: typeof tr.connectAcp }

/** Register the direct ACP provider and own every runtime for its connection. */
export function createProvider(
  usage = new AgyUsageSource(),
  opts?: ProviderOpts,
): P.ProviderRegistration {
  return {
    id: 'agy',
    label: 'Antigravity (ACP)',
    description: 'Native agy ACP with rich tools and history',
    command: ['agy', 'acp'],
    launchWrap: true,
    icon: 'icon.svg',
    catalogRefresh: 'on_demand',
    docsUrl: 'https://github.com/fdkevin0/paseo-agy-acp#readme',
    installation: {
      installUrl: 'https://antigravity.google/docs/getting-started?tab=cli',
      inspect: pf.inspectInstallation,
    },
    status: ({ launch }) => pf.providerStatus(launch),
    getCatalogCacheKey: ({ launch }) => pf.resolveCatalogCacheKey(launch),
    connect: (conn) => connectProvider(conn, usage, opts),
  }
}

async function connectProvider(
  conn: Parameters<P.ProviderRegistration['connect']>[0],
  usage: AgyUsageSource,
  opts?: ProviderOpts,
): Promise<P.ProviderConnection> {
  if (!conn.versions.includes(P.PROVIDER_PROTOCOL_VERSION))
    throw new Error(
      `Provider protocol version ${P.PROVIDER_PROTOCOL_VERSION} required`,
    )
  const { launch } = conn
  const caps = P.negotiateProviderCapabilities(conn.capabilities, supported)
  const listeners = new Set<(e: P.ProviderEvent) => void>()
  const emit = (e: P.ProviderEvent) => listeners.forEach((l) => l(e))
  const manager = new SessionManager({
    launch,
    usage,
    capabilities: caps,
    emit,
    connectAcp: opts?.connectAcp,
  })
  const pending = new Set<Promise<unknown>>()
  const catalogs = new Map<string, Cat>()
  const inFlight = new Map<string, AbortController>()
  let closed = false
  const runCtrl = <T>(
    cwd: string,
    fn: (t: tr.ControlTransport) => Promise<T>,
    signal: AbortSignal,
  ) => tr.withAcp(launch, cwd, fn, { signal, connect: opts?.connectAcp })
  const track = <T>(p: Promise<T>) => {
    const d = p.catch(NOOP)
    return (pending.add(d), void d.then(() => pending.delete(d)), p)
  }

  async function probe(
    cwd: string,
    s: AbortSignal,
  ): Promise<P.ProviderCatalog> {
    let id = '',
      dir = ''
    try {
      return await runCtrl(
        cwd,
        async (t) => {
          const res = await t.request(t.rpc.newSession({ cwd, mcpServers: [] }))
          id = res.sessionId
          dir = usage.remember(launch, {}, cwd)
          if (t.tier) usage.rememberTier(dir, t.tier)
          const c = configState({ ...res, models: t.models })
          await tr.closeDisposableSession(t, id)
          return {
            models: c.models,
            modes: c.modes,
            thinkingOptions: c.thinkingOptions,
            defaultModel: c.model,
            defaultMode: c.mode,
            defaultThinkingOption: c.thinkingOption,
          }
        },
        s,
      )
    } finally {
      if (id)
        await pf
          .removeSessionArtifacts(dir || pf.dataDirectory(launch, {}, cwd), id)
          .catch(NOOP)
    }
  }
  async function loadCatalog(cwd: string, s: AbortSignal) {
    let e = catalogs.get(cwd)
    if (!e) {
      const ac = new AbortController(),
        p = track(probe(cwd, ac.signal))
      catalogs.set(cwd, (e = { p, ac, n: 0 }))
      const clear = () => catalogs.get(cwd)?.p === p && catalogs.delete(cwd)
      void p.then(clear, clear)
    }
    e.n++
    const onAbort = () => {
      if (--e.n > 0) return
      if (catalogs.get(cwd) === e) catalogs.delete(cwd)
      e.ac.abort(new Error(CANCELED))
    }
    s.addEventListener('abort', onAbort, { once: true })
    try {
      return await tr.raceAbort(e.p, s, CANCELED)
    } finally {
      s.removeEventListener('abort', onAbort)
      if (!s.aborted) e.n--
    }
  }
  const listSessions = (
    cwd: string,
    req: Extract<P.ProviderInput, { type: 'sessions' }>,
    s: AbortSignal,
  ) =>
    runCtrl(
      cwd,
      async (t) => {
        const out = [],
          seen = new Set<string>(),
          q = req.query?.toLowerCase(),
          limit = req.limit ?? 100
        let cursor: string | undefined
        do {
          const res = await t.request(
            t.rpc.listSessions({ cwd: req.cwd, cursor }),
          )
          for (const r of res.sessions) {
            const sid = r.sessionId
            if (q && !`${r.title ?? ''} ${sid}`.toLowerCase().includes(q))
              continue
            const m = record(r._meta),
              desc = str(m.description) || str(m.lastPromptPreview)
            out.push({
              persistence: { version: 1 as const, data: { sessionId: sid } },
              cwd: r.cwd,
              title: r.title ?? undefined,
              ...(desc ? { description: desc } : {}),
              updatedAt: r.updatedAt ?? undefined,
            })
          }
          if ((cursor = res.nextCursor ?? undefined)) {
            if (seen.has(cursor))
              throw new Error('Repeated ACP session list cursor')
            seen.add(cursor)
          }
        } while (cursor && out.length < limit)
        return out.slice(0, limit)
      },
      s,
    )
  async function handle(req: P.ProviderInput) {
    if (req.type !== 'catalog' && req.type !== 'sessions')
      return manager.handle(req)
    const ac = new AbortController(),
      { signal } = ac
    inFlight.set(req.requestId, ac)
    try {
      const cwd = await pf.resolveSpawnCwd(req.cwd, launch, {
        allowMissingCwd: true,
      })
      if (signal.aborted) return
      if (req.type === 'catalog') {
        const catalog = await loadCatalog(cwd, signal)
        if (!signal.aborted)
          emit({ type: 'catalog', requestId: req.requestId, catalog })
      } else {
        const sessions = await listSessions(cwd, req, signal)
        if (!signal.aborted)
          emit({ type: 'sessions', requestId: req.requestId, sessions })
      }
    } catch (err) {
      if (signal.aborted && err instanceof Error && err.message === CANCELED)
        return
      throw err
    } finally {
      if (inFlight.get(req.requestId) === ac) inFlight.delete(req.requestId)
    }
  }
  const onError = (req: P.ProviderInput, err: unknown) => {
    if (err instanceof ReportedRequestError) return
    const error = { message: formatErrorMessage(err) }
    if ('requestId' in req)
      emit({ type: 'request.failed', requestId: req.requestId, error })
    else if (req.type === 'session.prompt')
      emit({
        type: 'session.prompt_result',
        sessionId: req.sessionId,
        clientMessageId: req.prompt.clientMessageId,
        result: { type: 'failed', error },
      })
  }
  return {
    version: P.PROVIDER_PROTOCOL_VERSION,
    capabilities: caps,
    onEvent: (l) => (listeners.add(l), () => void listeners.delete(l)),
    async send(req) {
      if (closed) throw new Error(CLOSED)
      req = P.ProviderInputSchema.parse(req)
      P.requireProviderCapabilities(caps, req)
      if (req.type === 'request.cancel')
        return void inFlight.get(req.requestId)?.abort(new Error(CANCELED))
      if (req.type === 'session.permission') return track(handle(req))
      void track(handle(req).catch((err) => onError(req, err)))
    },
    async close() {
      closed = true
      for (const ac of inFlight.values()) ac.abort(new Error(CLOSED))
      for (const { ac } of catalogs.values()) ac.abort(new Error(CLOSED))
      await Promise.all([manager.close(), ...pending])
      listeners.clear()
    },
  }
}
