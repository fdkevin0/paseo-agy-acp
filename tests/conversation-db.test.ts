import assert from 'node:assert/strict'
import { mkdir, rename, symlink, writeFile } from 'node:fs/promises'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { test, type TestContext } from 'node:test'
import {
  captureConversationStepBaseline as capBase,
  classifyStepError as classifyRaw,
  readConversationCompactionWindow as readWin,
  readConversationStepError as readErr,
} from '../server/brain-store.ts'
import {
  encodeStepErrorPayload as encErr,
  writeConversationDb as wrDb,
} from './brain-fixtures.ts'
import { deq, eq, tmpDir } from './helpers.ts'

const ID_A = '11111111-1111-4111-8111-111111111111'
const ID_B = '22222222-2222-4222-8222-222222222222'
const ID_C = '33333333-3333-4333-8333-333333333333'
const ID_D = '44444444-4444-4444-8444-444444444444'
const PRE_REF =
  'Request was refused before reaching the model (quota exhausted or rate limited).'
const MODEL_REF = 'Model refused to complete the turn.'

type StepRow = readonly [
  number,
  number,
  Uint8Array | string | null,
  (Uint8Array | string | null)?,
]
type ClsOpts = Partial<Omit<Parameters<typeof classifyRaw>[0], 'payloadText'>>
type Base = Parameters<typeof readErr>[2]
type ReadOpts = Parameters<typeof readErr>[4]
type ProtoF = Parameters<typeof encErr>[0]

async function mkEnv(t: TestContext) {
  const home = await tmpDir(t, 'agy-conv-db-test-')
  const app = join(home, '.gemini', 'antigravity-cli')
  const [brainRoot, convDir] = [join(app, 'brain'), join(app, 'conversations')]
  await mkdir(brainRoot, { recursive: true })
  await mkdir(convDir, { recursive: true })
  return { home, brainRoot, convDir }
}

function addSteps(
  dbPath: string,
  rows: readonly StepRow[],
  schema = 'idx INTEGER PRIMARY KEY, step_type INTEGER, step_payload BLOB, error_details BLOB',
) {
  const db = new DatabaseSync(dbPath)
  try {
    db.exec(`CREATE TABLE IF NOT EXISTS steps (${schema})`)
    const det = schema.includes('error_details')
    const sql = det
      ? 'INSERT INTO steps (idx, step_type, step_payload, error_details) VALUES (?, ?, ?, ?)'
      : 'INSERT INTO steps (idx, step_type, step_payload) VALUES (?, ?, ?)'
    const ins = db.prepare(sql)
    for (const [idx, st, p, d = null] of rows)
      det ? ins.run(idx, st, p, d) : ins.run(idx, st, p)
  } finally {
    db.close()
  }
}

function openCounter() {
  let calls = 0
  return {
    openDb: (p: string) => (
      (calls += 1),
      new DatabaseSync(p, { readOnly: true })
    ),
    get calls() {
      return calls
    },
  }
}

const cls = (payloadText: string | undefined, o: ClsOpts = {}) =>
  classifyRaw({
    stepType: 17,
    stopReason: 'end_turn',
    reachedModel: false,
    payloadText,
    ...o,
  })
const mCls = (text: string, re: RegExp, o?: ClsOpts) =>
  assert.match(cls(text, o) ?? '', re)
const eqCls = (
  text: string | undefined,
  want: string | undefined,
  o?: ClsOpts,
) => eq(cls(text, o), want)

async function failClosed(
  root: string,
  id: string,
  base: Base,
  opts?: ReadOpts,
) {
  eq(await readErr(root, id, base, 'end_turn', opts), undefined)
  eq(await readErr(root, id, base, 'refusal', opts), PRE_REF)
}

test('readConversationCompactionWindow returns fresh copies on repeated reads', async (t) => {
  const { brainRoot, convDir } = await mkEnv(t)
  wrDb(convDir, ID_A, {
    gen: [{ idx: 1, maxTokens: 200_000, estimatedTokens: 30_000 }],
  })
  const c = openCounter()
  const want = { maxTokens: 200_000, estimatedTokens: 30_000, genIdx: 1 }
  const read = () => readWin(brainRoot, ID_A, -1, { openDb: c.openDb })

  const first = await read()
  eq(c.calls, 1)
  deq(first, want)
  Object.assign(first, { maxTokens: 1, estimatedTokens: 2, genIdx: 999 })
  const second = await read()
  deq(second, want)
  second.maxTokens = 3
  deq(await read(), want)
})

test('classifyStepError classifies thinking signature, quota delays, Go/agy formats, length caps, refusals, and retries', () => {
  mCls(
    'Error 400, Message: messages.4.content.0.thinking.signature: Field required, Status: INVALID_ARGUMENT',
    /new session/i,
  )
  mCls(
    'messages.12.content.1: Invalid `signature` in `thinking` block',
    /new session/i,
    { reachedModel: true },
  )
  mCls(
    'reason:QUOTA_EXHAUSTED quotaResetTimeStamp:"2026-11-23T06:00:00Z" quotaResetDelay:"1h2m3.5s"',
    /Quota exhausted.*2026-11-23T06:00:00Z.*1h2m3\.5s/i,
  )
  mCls('RESOURCE_EXHAUSTED retryDelay="500\u00b5s"', /retry in 500\u00b5s/)
  mCls('RESOURCE_EXHAUSTED retryDelay="500\u03bcs"', /retry in 500\u03bcs/)
  mCls(
    'Error 429, Message: Too many requests, Status: RESOURCE_EXHAUSTED',
    /Quota exhausted/,
  )
  mCls(
    'RESOURCE_EXHAUSTED (code 429): rate limit exceeded retryDelay=45s',
    /retry in 45s/,
  )
  mCls('HTTP 429 Too Many Requests retryDelay="250ms"', /retry in 250ms/, {
    stepType: undefined,
    stopReason: 'refusal',
    reachedModel: true,
  })
  mCls(
    'Error 503, Message: The model is overloaded.\nPlease retry later., Status: UNAVAILABLE',
    /^UNAVAILABLE \(503\): The model is overloaded/,
    { reachedModel: true },
  )
  eqCls(
    '\x0a\x10INTERNAL (code 500): upstream gateway failed\x00\x01binary-tail',
    'INTERNAL (500): upstream gateway failed',
  )

  const longMsg =
    cls(`Error 502, Message: ${'x'.repeat(1000)}, Status: BAD_GATEWAY`) ?? ''
  assert.ok([...longMsg].length <= 512)
  const sur = cls(
    `Error 502, Message: ${'🔥'.repeat(600)}, Status: BAD_GATEWAY`,
  )
  eq([...(sur ?? '')].length, 512)
  eq(sur?.endsWith('🔥…'), true)

  eqCls(undefined, PRE_REF, { stepType: undefined, stopReason: 'refusal' })
  eqCls(undefined, MODEL_REF, {
    stepType: undefined,
    stopReason: 'refusal',
    reachedModel: true,
  })
  eqCls('\x00\x07  upstream timeout  \x1f', 'upstream timeout')
  eqCls('\x00\x01\x02', 'Upstream API error recorded by agy')
  eqCls(
    'The stream was interrupted. Please continue the task you were working on.',
    undefined,
    { reachedModel: true },
  )
  eqCls('API error (attempt 2): temporary 503', undefined, {
    reachedModel: true,
  })
  eqCls(
    'There was a problem with the request.\nRetries remaining: 3',
    undefined,
    { reachedModel: true },
  )
  mCls(
    'There was a problem with the request.\nRetries remaining: 0',
    /Retries remaining: 0/,
  )
  eqCls('RESOURCE_EXHAUSTED', undefined, { stepType: 15, reachedModel: true })
})

test('captureConversationStepBaseline and readConversationStepError read BLOB, TEXT, and cold-start DBs', async (t) => {
  const { brainRoot, convDir } = await mkEnv(t)
  const read = (
    id: string,
    b: Base,
    stop: 'end_turn' | 'refusal' = 'end_turn',
  ) => readErr(brainRoot, id, b, stop)

  const dbA = join(convDir, `${ID_A}.db`)
  addSteps(dbA, [
    [0, 17, Buffer.from('Error 500, Message: stale, Status: INTERNAL')],
  ])
  const baseA = await capBase(brainRoot, ID_A)
  eq(baseA.maxIdx, 0)
  eq(typeof baseA.dev, 'bigint')
  eq(typeof baseA.ino, 'bigint')
  eq(await read(ID_A, baseA), undefined)

  const detail = Buffer.from(
    'quotaResetTimeStamp="2026-11-23T08:00:00Z" quotaResetDelay="2m30s"',
  )
  addSteps(dbA, [
    [1, 15, Buffer.from('planner')],
    [2, 17, Buffer.from('\x0a\x20reason:QUOTA_EXHAUSTED'), detail],
  ])
  eq(
    await read(ID_A, baseA),
    'Quota exhausted or rate limited (resets at 2026-11-23T08:00:00Z, retry in 2m30s).',
  )

  const baseB = await capBase(brainRoot, ID_B)
  deq(baseB, { maxIdx: -1 })
  wrDb(convDir, ID_B, {
    steps: [
      {
        idx: 0,
        stepType: 17,
        payload: Buffer.from('INTERNAL (code 500): cold-start failure'),
      },
    ],
  })
  eq(await read(ID_B, baseB), 'INTERNAL (500): cold-start failure')

  const dbD = join(convDir, `${ID_D}.db`)
  const txtSchema =
    'idx INTEGER PRIMARY KEY, step_type INTEGER, step_payload TEXT'
  addSteps(dbD, [[0, 15, 'assistant partial']], txtSchema)
  eq(await read(ID_D, { maxIdx: -1 }, 'refusal'), MODEL_REF)
  addSteps(dbD, [[1, 17, 'API error (attempt 1): transient 503']], txtSchema)
  eq(await read(ID_D, { maxIdx: 0 }), undefined)
  addSteps(
    dbD,
    [[2, 17, 'Error 503, Message: text payload overload, Status: UNAVAILABLE']],
    txtSchema,
  )
  eq(
    await read(ID_D, { maxIdx: 1 }),
    'UNAVAILABLE (503): text payload overload',
  )
})

test('step error read fails closed on (dev, ino) mismatch, symlink escape, missing table, corrupt DB, invalid UUID, and SQLITE_BUSY', async (t) => {
  const { home, brainRoot, convDir } = await mkEnv(t)

  deq(await capBase(brainRoot, '../escape'), { maxIdx: -1 })
  await failClosed(brainRoot, '../escape', { maxIdx: -1 })

  const outDb = join(home, 'outside.db')
  addSteps(outDb, [
    [0, 17, Buffer.from('Error 500, Message: escaped, Status: INTERNAL')],
  ])
  await symlink(outDb, join(convDir, `${ID_A}.db`))
  deq(await capBase(brainRoot, ID_A), { maxIdx: -1, unreadable: true })
  await failClosed(brainRoot, ID_A, { maxIdx: -1 })

  const noSteps = new DatabaseSync(join(convDir, `${ID_B}.db`))
  noSteps.exec('CREATE TABLE other (id INTEGER PRIMARY KEY)')
  noSteps.close()
  const miss = await capBase(brainRoot, ID_B)
  eq(miss.maxIdx, -1)
  eq(miss.unreadable, undefined)
  await failClosed(brainRoot, ID_B, miss)

  await writeFile(join(convDir, `${ID_D}.db`), 'definitely-not-sqlite')
  const corrupt = await capBase(brainRoot, ID_D)
  eq(corrupt.unreadable, true)
  await failClosed(brainRoot, ID_D, corrupt)

  const dbC = wrDb(convDir, ID_C, {
    steps: [{ idx: 0, stepType: 15, payload: Buffer.from('ok') }],
  })
  const baseC = await capBase(brainRoot, ID_C)
  eq(baseC.maxIdx, 0)
  await rename(dbC, join(convDir, `${ID_C}.old.db`))
  wrDb(convDir, ID_C, {
    steps: [
      {
        idx: 1,
        stepType: 17,
        payload: Buffer.from('Error 500, Message: replaced, Status: INTERNAL'),
      },
    ],
  })
  const swapC = openCounter()
  await failClosed(brainRoot, ID_C, baseC, { openDb: swapC.openDb })
  eq(swapC.calls, 0)

  const busyBase = await capBase(brainRoot, ID_C, {
    openDb: () => {
      throw new Error('SQLITE_BUSY')
    },
  })
  eq(busyBase.unreadable, true)
  const busyC = openCounter()
  await failClosed(brainRoot, ID_C, busyBase, { openDb: busyC.openDb })
  eq(busyC.calls, 0)
})

test('readConversationStepError ignores non-17 step_payload prose on refusal', async (t) => {
  const { brainRoot, convDir } = await mkEnv(t)
  const dbPath = join(convDir, `${ID_A}.db`)
  addSteps(dbPath, [
    [
      0,
      14,
      Buffer.from(
        'User asked about Error 500, Message: fake boom, Status: INTERNAL and HTTP 429 retryDelay="10s"',
      ),
    ],
  ])
  eq(await readErr(brainRoot, ID_A, { maxIdx: -1 }, 'refusal'), PRE_REF)
  addSteps(dbPath, [
    [
      1,
      15,
      Buffer.from(
        'Assistant mentioned reason:QUOTA_EXHAUSTED and HTTP 429 before refusing',
      ),
    ],
  ])
  eq(await readErr(brainRoot, ID_A, { maxIdx: -1 }, 'refusal'), MODEL_REF)
})

test('readConversationStepError filters protobuf retry rows including >16 KiB truncated payloads and surfaces clean protobuf terminal errors', async (t) => {
  const { brainRoot, convDir } = await mkEnv(t)
  const dbPath = join(convDir, `${ID_A}.db`)
  const big = `stack frame\n${'x'.repeat(20_000)}`
  const add = (idx: number, f: ProtoF) =>
    addSteps(dbPath, [[idx, 17, encErr(f)]])
  const after = (maxIdx: number) =>
    readErr(brainRoot, ID_A, { maxIdx }, 'end_turn')

  add(1, {
    shortError: 'API error (attempt 1): stream reading error: unexpected EOF',
    errorId: `${ID_A}-1`,
  })
  eq(await after(0), undefined)

  add(2, {
    userError: 'Model produced invalid output.',
    shortError:
      'model output error: model output must contain either output text or tool calls, these cannot both be empty, please try again',
    fullError: big,
  })
  eq(await after(1), undefined)

  add(3, {
    userError: 'Agent execution terminated due to error.',
    shortError: 'NOT_FOUND (code 404): Requested entity was not found.',
    fullError: big,
    terminalFlag: true,
  })
  eq(await after(2), 'NOT_FOUND (404): Requested entity was not found.')

  addSteps(dbPath, [[4, 15, Buffer.from('planner')]])
  add(5, {
    userError: 'Agent execution terminated due to error.',
    shortError: 'UNAUTHENTICATED (code 401): Invalid credentials.',
    terminalFlag: true,
  })
  eq(await after(3), 'UNAUTHENTICATED (401): Invalid credentials.')

  const netErr =
    'agent executor error: generating and executing: request failed: Post "https://example.invalid/stream": EOF'
  add(6, {
    userError: 'Network issue.',
    shortError: netErr,
    fullError: big,
    terminalFlag: true,
  })
  eq(await after(5), netErr)

  add(7, {
    userError: 'Individual quota reached.',
    shortError: 'RESOURCE_EXHAUSTED (code 429): Individual quota reached.',
    retryInfoJson:
      '{"@type":"type.googleapis.com/google.rpc.RetryInfo","retryDelay":"45s"}',
    terminalFlag: true,
  })
  eq(await after(6), 'Quota exhausted or rate limited (retry in 45s).')

  add(8, {
    shortError: 'messages.0.content.0.thinking.signature: Field required',
    terminalFlag: true,
  })
  assert.match((await after(7)) ?? '', /new session/i)

  add(9, {
    shortError: 'RESOURCE_EXHAUSTED: You have exceeded your current quota.',
    terminalFlag: true,
  })
  assert.match((await after(8)) ?? '', /Quota exhausted/)

  const truncated = Buffer.concat([
    encErr({ shortError: 'API error (attempt 1): temporary 503' }),
    Buffer.alloc(12, 0x80),
  ])
  addSteps(dbPath, [[10, 17, truncated]])
  assert.ok(await after(9))
})
