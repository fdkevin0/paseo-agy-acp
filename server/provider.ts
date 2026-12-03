import {
  negotiateProviderCapabilities,
  requireProviderCapabilities,
  PROVIDER_PROTOCOL_VERSION,
  ProviderInputSchema,
} from '@getpaseo/plugin/server/provider'
import type {
  ProviderCatalog,
  ProviderLaunch,
  ProviderRegistration,
  ProviderConnection,
  ProviderEvent,
  ProviderInput,
} from '@getpaseo/plugin/server/provider'
import {
  dataDirectory,
  inspectInstallation,
  providerStatus,
  removeSessionArtifacts,
  resolveCatalogCacheKey,
  resolveSpawnCwd,
} from './preflight.ts'
import { configState } from './mapping.ts'
import {
  formatErrorMessage,
  record,
  sessionIdPattern,
  setBounded,
} from './common.ts'
import {
  closeDisposableSession,
  hasSkipPermissionsFlag,
  raceAbort,
  SharedControlRuntime,
  StandbyRuntimePool,
} from './runtime.ts'
import { AgyUsageSource } from './usage.ts'
import { ReportedRequestError, SessionManager } from './session.ts'

const CATALOG_CACHE_LIMIT = 100

const supported = [
  'prompt.message',
  'prompt.command',
  'prompt.image',
  'session.configure',
  'session.launch_wrap',
  'session.list',
  'session.persistence',
  'session.can_stop_runtime',
  'permission',
  'permission.tool_policy',
  'request.cancel',
  'session.subsession',
] as const

/** Register the direct ACP provider and own every runtime for its connection. */
export function createProvider(
  usage = new AgyUsageSource(),
): ProviderRegistration {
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
      inspect: inspectInstallation,
    },
    status: ({ launch }) => providerStatus(launch),
    async getCatalogCacheKey({ launch }) {
      return resolveCatalogCacheKey(launch)
    },
    async connect(connection): Promise<ProviderConnection> {
      if (!connection.versions.includes(PROVIDER_PROTOCOL_VERSION))
        throw new Error(
          `Provider protocol version ${PROVIDER_PROTOCOL_VERSION} required`,
        )
      const capabilities = negotiateProviderCapabilities(
        connection.capabilities,
        supported,
      )
      const listeners = new Set<(event: ProviderEvent) => void>()
      const emit = (event: ProviderEvent) => {
        for (const listener of listeners) listener(event)
      }
      const standbyPool = new StandbyRuntimePool({
        launch: connection.launch,
      })
      const manager = new SessionManager({
        launch: connection.launch,
        usage,
        capabilities,
        emit,
        standby: standbyPool,
      })
      const controlRuntime = new SharedControlRuntime({
        launch: connection.launch,
      })
      const pending = new Set<Promise<void>>()
      const pendingCatalogs = new Map<
        string,
        {
          promise: Promise<ProviderCatalog>
          controller: AbortController
          waiters: number
        }
      >()
      const inFlightRequests = new Map<string, AbortController>()
      let closed = false
      const warmStandby = (cwd: string) => {
        if (!closed && !hasSkipPermissionsFlag(connection.launch)) {
          standbyPool.warm(connection.launch, cwd, {})
        }
      }
      async function handle(input: ProviderInput) {
        if (input.type === 'catalog') {
          const requestController = new AbortController()
          inFlightRequests.set(input.requestId, requestController)
          try {
            const cwd = await resolveSpawnCwd(input.cwd, connection.launch, {
              allowMissingCwd: true,
            })
            if (requestController.signal.aborted) return
            let entry = pendingCatalogs.get(cwd)
            if (!entry) {
              const controller = new AbortController()
              const pendingCatalog = probeCatalog(
                controlRuntime,
                connection.launch,
                cwd,
                usage,
                controller.signal,
              )
              entry = { promise: pendingCatalog, controller, waiters: 0 }
              setBounded(pendingCatalogs, cwd, entry, CATALOG_CACHE_LIMIT)
              const clear = () => {
                if (pendingCatalogs.get(cwd)?.promise === pendingCatalog)
                  pendingCatalogs.delete(cwd)
              }
              void pendingCatalog.then(clear, clear)
            }
            const activeEntry = entry
            activeEntry.waiters++
            let released = false
            const releaseWaiter = (canceled: boolean) => {
              if (released) return
              released = true
              activeEntry.waiters--
              if (canceled && activeEntry.waiters <= 0) {
                activeEntry.controller.abort(new Error('Request canceled'))
              }
            }
            const onCancel = () => releaseWaiter(true)
            requestController.signal.addEventListener('abort', onCancel, {
              once: true,
            })
            let resolvedCatalog: ProviderCatalog
            try {
              resolvedCatalog = await raceAbort(
                activeEntry.promise,
                requestController.signal,
                'Request canceled',
              )
            } finally {
              requestController.signal.removeEventListener('abort', onCancel)
              releaseWaiter(requestController.signal.aborted)
            }
            if (requestController.signal.aborted) return
            warmStandby(cwd)
            emit({
              type: 'catalog',
              requestId: input.requestId,
              catalog: resolvedCatalog,
            })
          } finally {
            if (inFlightRequests.get(input.requestId) === requestController)
              inFlightRequests.delete(input.requestId)
          }
        } else if (input.type === 'sessions') {
          const requestController = new AbortController()
          inFlightRequests.set(input.requestId, requestController)
          try {
            await listSessions(
              controlRuntime,
              connection.launch,
              input,
              emit,
              warmStandby,
              requestController.signal,
            )
          } finally {
            if (inFlightRequests.get(input.requestId) === requestController)
              inFlightRequests.delete(input.requestId)
          }
        } else await manager.handle(input)
      }
      return {
        version: PROVIDER_PROTOCOL_VERSION,
        capabilities,
        onEvent(listener) {
          listeners.add(listener)
          return () => {
            listeners.delete(listener)
          }
        },
        async send(input) {
          if (closed) throw new Error('Provider connection is closed')
          input = ProviderInputSchema.parse(input)
          requireProviderCapabilities(capabilities, input)
          if (input.type === 'session.permission') {
            const task = handle(input)
            const tracked = task.then(
              () => undefined,
              () => undefined,
            )
            pending.add(tracked)
            void tracked.finally(() => pending.delete(tracked))
            return task
          }
          if (input.type === 'request.cancel') {
            inFlightRequests
              .get(input.requestId)
              ?.abort(new Error('Request canceled'))
            return
          }
          const task = handle(input).catch((error) => {
            if (error instanceof ReportedRequestError) return
            if (
              'requestId' in input &&
              error instanceof Error &&
              error.message === 'Request canceled'
            )
              return
            const message = formatErrorMessage(error)
            if ('requestId' in input)
              emit({
                type: 'request.failed',
                requestId: input.requestId,
                error: { message },
              })
            else if (input.type === 'session.prompt')
              emit({
                type: 'session.prompt_result',
                sessionId: input.sessionId,
                clientMessageId: input.prompt.clientMessageId,
                result: { type: 'failed', error: { message } },
              })
          })
          pending.add(task)
          void task.finally(() => pending.delete(task))
        },
        async close() {
          closed = true
          await Promise.all([
            manager.close(),
            controlRuntime.close(),
            standbyPool.close(),
          ])
          await Promise.all([...pending])
          listeners.clear()
        },
      }
    },
  }
}

async function probeCatalog(
  controlRuntime: SharedControlRuntime,
  launch: ProviderLaunch | undefined,
  cwd: string,
  usage: AgyUsageSource,
  signal?: AbortSignal,
): Promise<ProviderCatalog> {
  return controlRuntime.run(
    cwd,
    async (lease) => {
      const { transport } = lease
      let nativeId = ''
      try {
        const response = await transport.request(
          transport.rpc.newSession({ cwd, mcpServers: [] }),
        )
        nativeId = response.sessionId
        const dir = usage.remember(launch, {}, cwd)
        if (transport.tier?.name) usage.rememberTier(dir, transport.tier.name)
        const config = configState({
          ...response,
          models: transport.models,
        })
        return {
          models: config.models,
          modes: config.modes,
          thinkingOptions: config.thinkingOptions,
          defaultModel: config.model,
          defaultMode: config.mode,
          defaultThinkingOption: config.thinkingOption,
        }
      } finally {
        if (nativeId) {
          const closeOk = await closeDisposableSession(transport, nativeId)
          let canCleanup = closeOk
          if (!closeOk || !lease.reusable) {
            canCleanup = await lease.retire().then(
              () => true,
              () => false,
            )
          }
          if (canCleanup && sessionIdPattern.test(nativeId)) {
            await removeSessionArtifacts(
              dataDirectory(launch, {}, cwd),
              nativeId,
            ).catch(() => undefined)
          }
        }
      }
    },
    { serialize: true, signal },
  )
}

async function listSessions(
  controlRuntime: SharedControlRuntime,
  launch: ProviderLaunch | undefined,
  input: Extract<ProviderInput, { type: 'sessions' }>,
  emit: (event: ProviderEvent) => void,
  onReady: (spawnCwd: string) => void,
  signal?: AbortSignal,
) {
  const spawnCwd = await resolveSpawnCwd(input.cwd, launch, {
    allowMissingCwd: true,
  })
  const sessions = await controlRuntime.run(
    spawnCwd,
    async ({ transport }) => {
      const results = []
      let cursor: string | undefined
      const cursors = new Set<string>()
      do {
        const response = await transport.request(
          transport.rpc.listSessions({ cwd: input.cwd, cursor }),
        )
        results.push(
          ...response.sessions
            .filter(
              (s) =>
                !input.query ||
                `${s.title ?? ''} ${s.sessionId}`
                  .toLowerCase()
                  .includes(input.query.toLowerCase()),
            )
            .map((s) => {
              const meta = record(s._meta)
              const description = [
                meta.description,
                meta.lastPromptPreview,
              ].find((v): v is string => typeof v === 'string' && v.length > 0)
              return {
                persistence: {
                  version: 1,
                  data: { sessionId: s.sessionId },
                },
                cwd: s.cwd,
                title: s.title ?? undefined,
                ...(description ? { description } : {}),
                updatedAt: s.updatedAt ?? undefined,
              }
            }),
        )
        cursor = response.nextCursor ?? undefined
        if (cursor && cursors.has(cursor))
          throw new Error('Repeated ACP session list cursor')
        if (cursor) cursors.add(cursor)
      } while (cursor && results.length < (input.limit ?? 100))
      return results.slice(0, input.limit ?? 100)
    },
    { signal },
  )
  if (signal?.aborted) return
  onReady(spawnCwd)
  emit({
    type: 'sessions',
    requestId: input.requestId,
    sessions,
  })
}
