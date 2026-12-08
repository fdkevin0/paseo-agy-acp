/** Shared ACP initialization, transport tracking, and ephemeral control runner. */
import { PROTOCOL_VERSION } from '@agentclientprotocol/sdk/unstable'
import type { ProviderLaunch } from '@getpaseo/plugin/server/provider'
import { PACKAGE_VERSION } from './common.ts'
import { agyVersionDiagnostic } from './preflight.ts'
import { connectAcp, type AcpClient } from './transport.ts'

export type ControlTransport = ReturnType<typeof connectAcp>
export type InitializedAcp = Awaited<ReturnType<typeof initializeAcp>>
export const SKIP_PERMISSIONS_FLAG = '--dangerously-skip-permissions'

const CLOSED = 'Provider connection is closed'
const CANCELED = 'Request canceled'
const NOOP = () => {}
const FALSE = () => false
const CONTROL_CLIENT: AcpClient = {
  sessionUpdate: async () => {},
  requestPermission: async () => ({ outcome: { outcome: 'cancelled' } }),
  requestElicitation: async () => ({ action: 'cancel' }),
}
const INIT_REQ = {
  protocolVersion: PROTOCOL_VERSION,
  clientInfo: { name: 'paseo-agy-acp', version: PACKAGE_VERSION },
  clientCapabilities: {
    fs: { readTextFile: false, writeTextFile: false },
    terminal: false,
    elicitation: { form: {} },
  },
}

export const abortError = (s: AbortSignal, m = CLOSED) =>
  s.reason instanceof Error ? s.reason : new Error(m)

export async function raceAbort<T>(p: Promise<T>, s?: AbortSignal, m?: string) {
  if (!s) return p
  if (s.aborted) throw (void p.catch(NOOP), abortError(s, m))
  let off!: () => void
  const ab = new Promise<never>((_, rej) => {
    const fn = () => rej(abortError(s, m))
    s.addEventListener('abort', fn, { once: true })
    off = () => s.removeEventListener('abort', fn)
  })
  const v = await Promise.race([p, ab]).finally(off)
  if (s.aborted) throw abortError(s, m)
  return v
}

export const closeDisposableSession = (t: ControlTransport, sid: string) =>
  t
    .request(t.rpc.closeSession({ sessionId: sid }), {
      timeoutMs: 1500,
      fatalOnTimeout: false,
    })
    .then(() => !t.closed, FALSE)

export class TransportTracker {
  private active = new Set<ControlTransport>()
  track(t: ControlTransport) {
    if (!this.active.has(t))
      (this.active.add(t), void t.stopped.finally(() => this.active.delete(t)))
  }
  async closeAll() {
    const all = [...this.active]
    this.active.clear()
    await Promise.all(all.map((t) => t.close().catch(NOOP)))
  }
}

export async function initializeAcp(t: ControlTransport, s?: AbortSignal) {
  if (s?.aborted) throw abortError(s)
  const init = await raceAbort(t.request(t.rpc.initialize(INIT_REQ)), s)
  const diag = agyVersionDiagnostic(init.agentInfo?.version)
  if (diag) throw new Error(diag)
  return init
}

export async function runControlTransport<T>(
  launch: ProviderLaunch | undefined,
  cwd: string,
  fn: (t: ControlTransport) => Promise<T>,
  o: {
    tracker: TransportTracker
    signal?: AbortSignal
    connect?: typeof connectAcp
  },
) {
  const { tracker, signal: s, connect = connectAcp } = o
  if (s?.aborted) throw abortError(s, CANCELED)
  const t = connect(launch, cwd, {}, CONTROL_CLIENT, NOOP)
  tracker.track(t)
  const close = () => void t.close().catch(NOOP)
  s?.addEventListener('abort', close, { once: true })
  try {
    await initializeAcp(t, s)
    return await raceAbort(fn(t), s, CANCELED)
  } finally {
    s?.removeEventListener('abort', close)
    await t.close().catch(NOOP)
  }
}
