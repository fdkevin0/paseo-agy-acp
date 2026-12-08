import { test } from 'node:test'
import assert from 'node:assert/strict'
import { mkdtemp, readFile, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { fileURLToPath } from 'node:url'
import {
  PROVIDER_CAPABILITIES,
  type ProviderLaunch,
} from '@getpaseo/plugin/server/provider'
import { createProvider } from '../server/provider.ts'
import {
  initializeAcp,
  runControlTransport,
  TransportTracker,
  type ControlTransport,
} from '../server/runtime.ts'
import { SessionManager } from '../server/session.ts'
import { AgyUsageSource } from '../server/usage.ts'
import { deferred, isolatedEnv, waitForPidExit } from './helpers.ts'

const mock = fileURLToPath(new URL('./mock-acp.ts', import.meta.url))

function mockLaunch(
  home: string,
  extraEnv: Record<string, string> = {},
): ProviderLaunch {
  return {
    command: process.execPath,
    args: [mock],
    env: isolatedEnv(home, extraEnv),
  }
}

function fakeTransport(opts: {
  init?: () => Promise<{ agentInfo?: { version?: string } }>
  onClose?: () => void
}) {
  let closed = false
  const stopped = deferred<void>()
  const transport = {
    rpc: {
      initialize: () =>
        opts.init?.() ?? Promise.resolve({ agentInfo: { version: '1.5.16' } }),
    },
    request: <T>(p: Promise<T>) => p,
    get closed() {
      return closed
    },
    stopped: stopped.promise,
    close: async () => {
      if (closed) return
      closed = true
      opts.onClose?.()
      stopped.resolve()
    },
  } as unknown as ControlTransport
  return transport
}

test('initializeAcp aborts immediately when signal aborts before or during initialize', async () => {
  const preAborted = new AbortController()
  preAborted.abort(new Error('already canceled'))
  await assert.rejects(
    initializeAcp(fakeTransport({}), preAborted.signal),
    /already canceled/,
  )

  const ac = new AbortController()
  const hanging = deferred<{ agentInfo?: { version?: string } }>()
  const pending = initializeAcp(
    fakeTransport({ init: () => hanging.promise }),
    ac.signal,
  )
  ac.abort(new Error('canceled mid-init'))
  await assert.rejects(pending, /canceled mid-init/)
})

test('runControlTransport closes ephemeral transport on success, error, and abort', async () => {
  const tracker = new TransportTracker()
  let closes = 0
  const connect = (() =>
    fakeTransport({
      onClose: () => {
        closes++
      },
    })) as unknown as NonNullable<
    Parameters<typeof runControlTransport>[3]['connect']
  >

  const ok = await runControlTransport(
    undefined,
    process.cwd(),
    async () => 'done',
    { tracker, connect },
  )
  assert.equal(ok, 'done')
  assert.equal(closes, 1)

  await assert.rejects(
    runControlTransport(
      undefined,
      process.cwd(),
      async () => {
        throw new Error('boom')
      },
      { tracker, connect },
    ),
    /boom/,
  )
  assert.equal(closes, 2)

  const ac = new AbortController()
  const gate = deferred<void>()
  const aborted = runControlTransport(
    undefined,
    process.cwd(),
    async () => {
      await gate.promise
    },
    { tracker, signal: ac.signal, connect },
  )
  ac.abort(new Error('Request canceled'))
  await assert.rejects(aborted, /Request canceled/)
  assert.equal(closes, 3)
  gate.resolve()
})

test('SessionManager.close during cold initializeAcp aborts and closes transport cleanly', async () => {
  const home = await mkdtemp(join(tmpdir(), 'agy-close-init-'))
  try {
    const initEntered = deferred<void>()
    const initGate = deferred<{ agentInfo?: { version?: string } }>()
    let closed = false
    const manager = new SessionManager({
      launch: mockLaunch(home),
      usage: new AgyUsageSource({ env: isolatedEnv(home) }),
      capabilities: [...PROVIDER_CAPABILITIES],
      emit: () => {},
      connectAcp: (() =>
        fakeTransport({
          init: () => {
            initEntered.resolve()
            return initGate.promise
          },
          onClose: () => {
            closed = true
          },
        })) as unknown as NonNullable<
        ConstructorParameters<typeof SessionManager>[0]['connectAcp']
      >,
    })
    const opening = manager.handle({
      type: 'session.open',
      requestId: 'open-1',
      sessionId: 's-1',
      config: {
        cwd: home,
        env: {},
        mcpServers: {},
        settings: {},
        persist: true,
      },
      history: 'skip',
    })
    await initEntered.promise
    await manager.close()
    await assert.rejects(opening, /Provider connection is closed/)
    assert.equal(closed, true)
    initGate.resolve({ agentInfo: { version: '1.5.16' } })
  } finally {
    await rm(home, { recursive: true, force: true })
  }
})

test('ProviderConnection.close shuts down active sessions and closes their processes cleanly', async () => {
  const home = await mkdtemp(join(tmpdir(), 'agy-provider-close-'))
  const pidLog = join(home, 'pids')
  try {
    const provider = await createProvider(
      new AgyUsageSource({ env: isolatedEnv(home) }),
    ).connect({
      versions: [1],
      capabilities: [...PROVIDER_CAPABILITIES],
      launch: mockLaunch(home, { AGY_TEST_PID_LOG: pidLog }),
    })
    const ready = deferred<void>()
    provider.onEvent((e) => {
      if (e.type === 'session.ready') ready.resolve()
    })
    await provider.send({
      type: 'session.open',
      requestId: 'open-1',
      sessionId: 's-1',
      config: {
        cwd: home,
        env: {},
        mcpServers: {},
        settings: {},
        persist: true,
      },
      history: 'skip',
    })
    await ready.promise
    const pids = (await readFile(pidLog, 'utf8'))
      .trim()
      .split('\n')
      .map(Number)
      .filter(Number.isInteger)
    assert.equal(pids.length, 1)
    await provider.close()
    await waitForPidExit(pids[0], 3000)
  } finally {
    await rm(home, { recursive: true, force: true })
  }
})
