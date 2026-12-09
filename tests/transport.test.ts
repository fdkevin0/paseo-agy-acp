import assert from 'node:assert/strict'
import { once } from 'node:events'
import { test, type TestContext } from 'node:test'
import { spawn } from 'node:child_process'
import { readFileSync } from 'node:fs'
import { chmod, mkdir, readFile, stat, writeFile } from 'node:fs/promises'
import { join } from 'node:path'
import { fileURLToPath } from 'node:url'
import {
  connectAcp,
  initializeAcp,
  withAcp,
  type AcpClient,
  type ControlTransport,
} from '../server/transport.ts'
import {
  createFakeAcp,
  createProviderHarness,
  createSessionHarness,
  deferred,
  deq,
  eq,
  isolatedEnv,
  killProcessGroupIgnoreMissing as killPg,
  tmpDir,
  waitForPidExit,
} from './helpers.ts'

const ACP = fileURLToPath(new URL('./transport-acp.ts', import.meta.url))
const NOOP: AcpClient = {
  sessionUpdate: async () => {},
  requestPermission: async () => ({ outcome: { outcome: 'cancelled' } }),
}
const INIT = { protocolVersion: 1, clientCapabilities: {} }
const IDLE_CHILD = `
const rl = require('node:readline').createInterface({ input: process.stdin });
rl.on('line', (line) => {
  const m = JSON.parse(line);
  if (m.method === 'initialize') {
    const b = JSON.stringify({ jsonrpc: '2.0', id: m.id, result: { protocolVersion: 1, agentCapabilities: {} } }) + '\\n';
    const parts = [0, 12, 24, 40, 56, 72].map((s, i, a) => b.slice(s, a[i + 1]));
    let i = 0;
    const send = () => { process.stdout.write(parts[i++]); if (i < parts.length) setTimeout(send, 70); };
    send();
  } else if (m.method === 'session/prompt') {
    process.stdout.write('{"jsonrpc":"2.0"');
    setInterval(() => process.stdout.write(' '), 30);
  }
});`

const connectNode = (
  args: string[],
  home: string,
  ex: Record<string, string> = {},
  onExit: (e: Error) => void = () => {},
  client: AcpClient = NOOP,
  opts?: Parameters<typeof connectAcp>[5],
) =>
  connectAcp(
    { command: process.execPath, args, env: isolatedEnv(home, ex) },
    home,
    {},
    client,
    onExit,
    opts,
  )
const initNew = async (tr: ControlTransport, cwd: string) => (
  await tr.rpc.initialize(INIT),
  tr.rpc.newSession({ cwd, mcpServers: [] })
)
const readPid = async (p: string) => Number(await readFile(p, 'utf8'))
const killSafe = (pid: number) => {
  try {
    process.kill(pid, 'SIGKILL')
  } catch {}
}

async function runShutdown(t: TestContext, shutdown: 'graceful' | 'stubborn') {
  const home = await tmpDir(t, 'agy-transport-')
  const other = spawn(
    process.execPath,
    [
      '-e',
      "setTimeout(() => require('node:fs').writeFileSync(process.argv[1], 'survived'), 700)",
      join(home, 'unrelated-result'),
    ],
    { stdio: 'ignore', env: isolatedEnv(home) },
  )
  const otherExit = once(other, 'exit')
  const tr = connectNode([ACP], home, {
    PATH: '/usr/bin:/bin',
    AGY_SHUTDOWN: shutdown,
  })
  let cmdPid: number | undefined
  t.after(async () => {
    await tr.close()
    other.kill()
    if (cmdPid) killPg(cmdPid)
  })
  await initNew(tr, home)
  cmdPid = await readPid(join(home, 'command.pid'))
  process.kill(cmdPid, 0)
  await tr.close()
  await waitForPidExit(cmdPid)
  await otherExit
  eq(
    await stat(join(home, 'old-result')).then(
      () => true,
      () => false,
    ),
    false,
  )
  eq(await readFile(join(home, 'unrelated-result'), 'utf8'), 'survived')
}

test(
  'transport graceful shutdown stops detached native commands without touching other processes',
  { skip: process.platform === 'win32', timeout: 5000 },
  (t) => runShutdown(t, 'graceful'),
)
test(
  'transport stubborn shutdown stops detached native commands without touching other processes',
  { skip: process.platform === 'win32', timeout: 5000 },
  (t) => runShutdown(t, 'stubborn'),
)

test(
  'transport shutdown handles missing or hanging ps within termination budget',
  { skip: process.platform === 'win32' },
  async (t) => {
    const h1 = await tmpDir(t, 'agy-transport-nops-')
    const tr1 = connectNode([ACP], h1, {
      PATH: join(h1, 'no-such-bin'),
      AGY_SHUTDOWN: 'stubborn',
    })
    t.after(() => tr1.close())
    await initNew(tr1, h1)
    const p1 = await readPid(join(h1, 'command.pid'))
    t.after(() => killPg(p1))
    await tr1.close()
    await tr1.exited

    const h2 = await tmpDir(t, 'agy-transport-hangps-')
    const bin = join(h2, 'bin')
    await mkdir(bin, { recursive: true })
    const [psPath, inv] = [join(bin, 'ps'), join(h2, 'ps-invoked')]
    await writeFile(
      psPath,
      `#!/bin/sh\ntrap '' TERM\nprintf '%s' "$$" > ${JSON.stringify(`${inv}.tmp`)} && mv ${JSON.stringify(`${inv}.tmp`)} ${JSON.stringify(inv)}\nexec sleep 60\n`,
    )
    await chmod(psPath, 0o755)
    const tr2 = connectNode([ACP], h2, {
      PATH: `${bin}:/usr/bin:/bin`,
      AGY_SHUTDOWN: 'stubborn',
    })
    t.after(async () => {
      try {
        killSafe(Number(readFileSync(inv, 'utf8')))
      } catch {}
      await tr2.close()
    })
    await initNew(tr2, h2)
    const p2 = await readPid(join(h2, 'command.pid'))
    t.after(() => killSafe(-p2))
    await tr2.close()
    await tr2.exited
    const psPid = await readPid(inv)
    assert.ok(Number.isInteger(psPid) && psPid > 0)
    await waitForPidExit(psPid)
  },
)

test('transport surfaces stderr on startup failure and notifies onExit on request timeout', async (t) => {
  const home = await tmpDir(t, 'agy-transport-errors-')
  const exited = deferred<Error>()
  const crash = connectNode(
    ['-e', 'process.stderr.write("OAuth token expired\\n"); process.exit(2)'],
    home,
    {},
    exited.resolve,
  )
  t.after(() => crash.close())
  await assert.rejects(crash.rpc.initialize(INIT))
  assert.match((await exited.promise).message, /code 2.*OAuth token expired/s)

  let exitErr: Error | undefined
  const hung = connectNode(
    ['-e', 'setInterval(() => {}, 1000)'],
    home,
    {},
    (e) => void (exitErr = e),
    NOOP,
    { requestTimeoutMs: 60 },
  )
  t.after(() => hung.close())
  await assert.rejects(
    hung.request(new Promise(() => {}), {
      timeoutMs: 20,
      fatalOnTimeout: false,
    }),
    /ACP request timed out/,
  )
  eq(exitErr, undefined)
  await assert.rejects(
    hung.request(new Promise(() => {})),
    /ACP request timed out/,
  )
  eq((exitErr as Error | undefined)?.message, 'ACP request timed out')
})

test(
  'transport request idleTimeoutMs resets on partial wire bytes while enforcing silence and maxTimeoutMs',
  { timeout: 5000 },
  async (t) => {
    const home = await tmpDir(t, 'agy-transport-idle-')
    let err: Error | undefined
    const tr = connectNode(['-e', IDLE_CHILD], home, {}, (e) => void (err = e))
    t.after(() => tr.close())

    const init = await tr.request(tr.rpc.initialize(INIT), {
      idleTimeoutMs: 250,
      maxTimeoutMs: 3000,
    })
    eq(init.protocolVersion, 1)
    eq(err, undefined)
    await assert.rejects(
      tr.request(tr.rpc.newSession({ cwd: home, mcpServers: [] }), {
        idleTimeoutMs: 80,
        maxTimeoutMs: 5000,
        fatalOnTimeout: false,
      }),
      /ACP request timed out/,
    )
    eq(err, undefined)
    await assert.rejects(
      tr.request(tr.rpc.prompt({ sessionId: 's1', prompt: [] }), {
        idleTimeoutMs: 150,
        maxTimeoutMs: 220,
      }),
      /ACP request timed out/,
    )
    eq((err as Error | undefined)?.message, 'ACP request timed out')
  },
)

test(
  'transport wire intercepts handle omitted elicitation items.type, cancel malformed permissions, and sniff models/tier over real stdio',
  { timeout: 5000 },
  async (t) => {
    const home = await tmpDir(t, 'agy-transport-wire-')
    const elicit: Array<Record<string, unknown>> = []
    let perms = 0
    const tr = connectNode([ACP], home, { AGY_WIRE_TEST: '1' }, () => {}, {
      sessionUpdate: async () => {},
      requestPermission: async () => (
        perms++,
        { outcome: { outcome: 'cancelled' } }
      ),
      requestElicitation: async (p) => (
        elicit.push(p),
        { action: 'accept', content: { tags: ['a'] } }
      ),
    })
    t.after(() => tr.close())

    const { sessionId } = await initNew(tr, home)
    eq(tr.tier, 'Google AI Ultra')
    eq(tr.models?.currentModelId, 'gemini-3-pro')
    deq(tr.models?.availableModels, [
      { modelId: 'gemini-3-pro', name: 'Gemini 3 Pro' },
    ])

    const res = await tr.rpc.prompt({
      sessionId,
      prompt: [{ type: 'text', text: 'wire check' }],
    })
    eq(res.stopReason, 'end_turn')
    eq(perms, 0)
    eq(elicit.length, 1)
    deq(elicit[0].requestedSchema, {
      type: 'object',
      properties: { tags: { type: 'array', items: { enum: ['a', 'b'] } } },
    })
    deq((res._meta as { replies?: unknown })?.replies, {
      elicit: { result: { action: 'accept', content: { tags: ['a'] } } },
      perm: { result: { outcome: { outcome: 'cancelled' } } },
    })
  },
)

test('initializeAcp aborts on signal and withAcp closes ephemeral transports on success, error, and abort', async () => {
  const mkTr = (h?: Parameters<typeof createFakeAcp>[0]) =>
    createFakeAcp(h).connectAcp(undefined, process.cwd(), {}, NOOP, () => {})
  const pre = new AbortController()
  pre.abort(new Error('already canceled'))
  await assert.rejects(initializeAcp(mkTr(), pre.signal), /already canceled/)

  const ac1 = new AbortController()
  const t2 = mkTr({
    initialize: () => deferred<{ protocolVersion: number }>().promise,
  })
  const pending = initializeAcp(t2, ac1.signal)
  ac1.abort(new Error('canceled mid-init'))
  await assert.rejects(pending, /canceled mid-init/)

  const acp = createFakeAcp()
  const run = <T>(fn: () => Promise<T>, signal?: AbortSignal) =>
    withAcp(undefined, process.cwd(), fn, { signal, connect: acp.connectAcp })
  eq(await run(async () => 'done'), 'done')
  await assert.rejects(
    run(async () => Promise.reject(new Error('boom'))),
    /boom/,
  )
  const ac2 = new AbortController()
  const gate = deferred<void>()
  const aborted = run(() => gate.promise, ac2.signal)
  ac2.abort(new Error('Request canceled'))
  await assert.rejects(aborted, /Request canceled/)
  gate.resolve()
  deq(
    acp.runtimes.map((r) => r.closeCount),
    [1, 1, 1],
  )
})

test('SessionManager.close aborts cold initializeAcp and ProviderConnection.close terminates active child PIDs', async (t) => {
  const entered = deferred<void>()
  const gate = deferred<{
    protocolVersion: number
    agentInfo: { name: string; version: string }
    agentCapabilities: Record<string, unknown>
  }>()
  const sh = await createSessionHarness(t, {
    acp: { initialize: () => (entered.resolve(), gate.promise) },
  })
  const opening = sh.open({ requestId: 'open-1', sessionId: 's-1' })
  await entered.promise
  await sh.close()
  await assert.rejects(opening, /Provider connection is closed/)
  eq(sh.acp.runtimes[0].closed, true)
  gate.resolve({
    protocolVersion: 1,
    agentInfo: { name: 'agy', version: '1.5.16' },
    agentCapabilities: {},
  })

  const home = await tmpDir(t, 'agy-provider-close-')
  const pidLog = join(home, 'pids')
  const env = isolatedEnv(home, {
    AGY_WIRE_TEST: '1',
    AGY_TEST_PID_LOG: pidLog,
  })
  const ph = await createProviderHarness(t, {
    acp: null,
    cwd: home,
    launch: { command: process.execPath, args: [ACP], env },
  })
  await ph.openReady({ requestId: 'open-1', sessionId: 's-1' })
  const pids = (await readFile(pidLog, 'utf8'))
    .trim()
    .split('\n')
    .map(Number)
    .filter(Number.isInteger)
  eq(pids.length, 1)
  await ph.close()
  await waitForPidExit(pids[0], 3000)
})
