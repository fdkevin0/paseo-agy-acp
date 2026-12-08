import assert from 'node:assert/strict'
import {
  mkdtemp,
  mkdir,
  rename,
  rm,
  symlink,
  writeFile,
} from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { test, type TestContext } from 'node:test'
import {
  captureConversationStepBaseline,
  classifyStepError,
  readConversationCompactionWindow,
  readConversationStepError,
} from '../server/conversation-db.ts'
import {
  encodeGenMetadataContextUsage,
  encodeStepErrorPayload,
} from './brain-fixtures.ts'

const ID_A = '11111111-1111-4111-8111-111111111111'
const ID_B = '22222222-2222-4222-8222-222222222222'
const ID_C = '33333333-3333-4333-8333-333333333333'
const ID_D = '44444444-4444-4444-8444-444444444444'

async function createEnv(t: TestContext) {
  const home = await mkdtemp(join(tmpdir(), 'agy-conv-db-test-'))
  t.after(() => rm(home, { recursive: true, force: true }))
  const appRoot = join(home, '.gemini', 'antigravity-cli')
  const brainRoot = join(appRoot, 'brain')
  const convDir = join(appRoot, 'conversations')
  await mkdir(brainRoot, { recursive: true })
  await mkdir(convDir, { recursive: true })
  return { home, brainRoot, convDir }
}

const encodeCompactionMetadata = (maxTokens: number, estimatedTokens: number) =>
  encodeGenMetadataContextUsage({ maxTokens, estimatedTokens })

test('readConversationCompactionWindow returns fresh copies on repeated reads', async (t) => {
  const { brainRoot, convDir } = await createEnv(t)
  const dbPath = join(convDir, `${ID_A}.db`)
  const db = new DatabaseSync(dbPath)
  try {
    db.exec('CREATE TABLE gen_metadata (idx INTEGER PRIMARY KEY, data BLOB)')
    db.prepare('INSERT INTO gen_metadata (idx, data) VALUES (?, ?)').run(
      1,
      encodeCompactionMetadata(200_000, 30_000),
    )
  } finally {
    db.close()
  }

  let openCalls = 0
  const openDb = (path: string) => {
    openCalls += 1
    return new DatabaseSync(path, { readOnly: true })
  }

  const first = await readConversationCompactionWindow(brainRoot, ID_A, -1, {
    openDb,
  })
  assert.equal(openCalls, 1)
  assert.deepEqual(first, {
    maxTokens: 200_000,
    estimatedTokens: 30_000,
    genIdx: 1,
  })

  first.maxTokens = 1
  first.estimatedTokens = 2
  first.genIdx = 999

  const second = await readConversationCompactionWindow(brainRoot, ID_A, -1, {
    openDb,
  })
  assert.deepEqual(second, {
    maxTokens: 200_000,
    estimatedTokens: 30_000,
    genIdx: 1,
  })
  second.maxTokens = 3

  const third = await readConversationCompactionWindow(brainRoot, ID_A, -1, {
    openDb,
  })
  assert.deepEqual(third, {
    maxTokens: 200_000,
    estimatedTokens: 30_000,
    genIdx: 1,
  })
})

test('classifyStepError prioritizes invalid thinking signature variants', () => {
  const fieldRequired = classifyStepError({
    stepType: 17,
    payloadText:
      'Error 400, Message: messages.4.content.0.thinking.signature: Field required, Status: INVALID_ARGUMENT',
    stopReason: 'end_turn',
    reachedModel: false,
  })
  assert.match(fieldRequired ?? '', /new session/i)

  const invalidBlock = classifyStepError({
    stepType: 17,
    payloadText:
      'messages.12.content.1: Invalid `signature` in `thinking` block',
    stopReason: 'end_turn',
    reachedModel: true,
  })
  assert.match(invalidBlock ?? '', /new session/i)
})

test('classifyStepError classifies quota exhaustion with reset timestamp and retry delays', () => {
  const withTimestampAndDelay = classifyStepError({
    stepType: 17,
    payloadText:
      'reason:QUOTA_EXHAUSTED quotaResetTimeStamp:"2026-11-23T06:00:00Z" quotaResetDelay:"1h2m3.5s"',
    stopReason: 'end_turn',
    reachedModel: false,
  })
  assert.match(withTimestampAndDelay ?? '', /Quota exhausted/i)
  assert.match(withTimestampAndDelay ?? '', /2026-11-23T06:00:00Z/)
  assert.match(withTimestampAndDelay ?? '', /1h2m3\.5s/)

  assert.match(
    classifyStepError({
      stepType: 17,
      payloadText: 'RESOURCE_EXHAUSTED retryDelay="500\u00b5s"',
      stopReason: 'end_turn',
      reachedModel: false,
    }) ?? '',
    /retry in 500\u00b5s/,
  )

  assert.match(
    classifyStepError({
      stepType: 17,
      payloadText: 'RESOURCE_EXHAUSTED retryDelay="500\u03bcs"',
      stopReason: 'end_turn',
      reachedModel: false,
    }) ?? '',
    /retry in 500\u03bcs/,
  )

  assert.match(
    classifyStepError({
      stepType: 17,
      payloadText:
        'Error 429, Message: Too many requests, Status: RESOURCE_EXHAUSTED',
      stopReason: 'end_turn',
      reachedModel: false,
    }) ?? '',
    /Quota exhausted/,
  )

  assert.match(
    classifyStepError({
      stepType: 17,
      payloadText:
        'RESOURCE_EXHAUSTED (code 429): rate limit exceeded retryDelay=45s',
      stopReason: 'end_turn',
      reachedModel: false,
    }) ?? '',
    /retry in 45s/,
  )

  assert.match(
    classifyStepError({
      stopReason: 'refusal',
      payloadText: 'HTTP 429 Too Many Requests retryDelay="250ms"',
      reachedModel: true,
    }) ?? '',
    /retry in 250ms/,
  )
})

test('classifyStepError parses Go and agy 1.5 error formats and caps message length', () => {
  const goError = classifyStepError({
    stepType: 17,
    payloadText:
      'Error 503, Message: The model is overloaded.\nPlease retry later., Status: UNAVAILABLE',
    stopReason: 'end_turn',
    reachedModel: true,
  })
  assert.match(goError ?? '', /^UNAVAILABLE \(503\): The model is overloaded/)

  const agyError = classifyStepError({
    stepType: 17,
    payloadText:
      '\x0a\x10INTERNAL (code 500): upstream gateway failed\x00\x01binary-tail',
    stopReason: 'end_turn',
    reachedModel: false,
  })
  assert.equal(agyError, 'INTERNAL (500): upstream gateway failed')

  const longGoError = classifyStepError({
    stepType: 17,
    payloadText: `Error 502, Message: ${'x'.repeat(1000)}, Status: BAD_GATEWAY`,
    stopReason: 'end_turn',
    reachedModel: false,
  })
  assert.ok([...(longGoError ?? '')].length <= 512)

  const surrogateGoError = classifyStepError({
    stepType: 17,
    payloadText: `Error 502, Message: ${'🔥'.repeat(600)}, Status: BAD_GATEWAY`,
    stopReason: 'end_turn',
    reachedModel: false,
  })
  assert.equal([...(surrogateGoError ?? '')].length, 512)
  assert.equal(surrogateGoError?.endsWith('🔥…'), true)
})

test('classifyStepError handles refusal fallbacks, generic step 17 fallback, retry warnings, and non-17 steps', () => {
  assert.equal(
    classifyStepError({ stopReason: 'refusal', reachedModel: false }),
    'Request was refused before reaching the model (quota exhausted or rate limited).',
  )
  assert.equal(
    classifyStepError({ stopReason: 'refusal', reachedModel: true }),
    'Model refused to complete the turn.',
  )
  assert.equal(
    classifyStepError({
      stepType: 17,
      payloadText: '\x00\x07  upstream timeout  \x1f',
      stopReason: 'end_turn',
      reachedModel: false,
    }),
    'upstream timeout',
  )
  assert.equal(
    classifyStepError({
      stepType: 17,
      payloadText: '\x00\x01\x02',
      stopReason: 'end_turn',
      reachedModel: false,
    }),
    'Upstream API error recorded by agy',
  )
  assert.equal(
    classifyStepError({
      stepType: 17,
      payloadText:
        'The stream was interrupted. Please continue the task you were working on.',
      stopReason: 'end_turn',
      reachedModel: true,
    }),
    undefined,
  )
  assert.equal(
    classifyStepError({
      stepType: 17,
      payloadText: 'API error (attempt 2): temporary 503',
      stopReason: 'end_turn',
      reachedModel: true,
    }),
    undefined,
  )
  assert.equal(
    classifyStepError({
      stepType: 17,
      payloadText:
        'There was a problem with the request.\nRetries remaining: 3',
      stopReason: 'end_turn',
      reachedModel: true,
    }),
    undefined,
  )
  assert.match(
    classifyStepError({
      stepType: 17,
      payloadText:
        'There was a problem with the request.\nRetries remaining: 0',
      stopReason: 'end_turn',
      reachedModel: false,
    }) ?? '',
    /Retries remaining: 0/,
  )
  assert.equal(
    classifyStepError({
      stepType: 15,
      payloadText: 'RESOURCE_EXHAUSTED',
      stopReason: 'end_turn',
      reachedModel: true,
    }),
    undefined,
  )
})

test('captureConversationStepBaseline and readConversationStepError read BLOB step_payload and error_details', async (t) => {
  const { brainRoot, convDir } = await createEnv(t)
  const dbPath = join(convDir, `${ID_A}.db`)
  const db = new DatabaseSync(dbPath)
  try {
    db.exec(
      'CREATE TABLE steps (idx INTEGER PRIMARY KEY, step_type INTEGER, step_payload BLOB, error_details BLOB)',
    )
    db.prepare(
      'INSERT INTO steps (idx, step_type, step_payload, error_details) VALUES (?, ?, ?, ?)',
    ).run(
      0,
      17,
      Buffer.from('Error 500, Message: stale, Status: INTERNAL'),
      null,
    )
  } finally {
    db.close()
  }

  const baseline = await captureConversationStepBaseline(brainRoot, ID_A)
  assert.equal(baseline.maxIdx, 0)
  assert.equal(typeof baseline.dev, 'bigint')
  assert.equal(typeof baseline.ino, 'bigint')
  assert.equal(
    await readConversationStepError(brainRoot, ID_A, baseline, 'end_turn'),
    undefined,
  )

  const dbWrite = new DatabaseSync(dbPath)
  try {
    dbWrite
      .prepare(
        'INSERT INTO steps (idx, step_type, step_payload, error_details) VALUES (?, ?, ?, ?)',
      )
      .run(1, 15, Buffer.from('planner step'), null)
    dbWrite
      .prepare(
        'INSERT INTO steps (idx, step_type, step_payload, error_details) VALUES (?, ?, ?, ?)',
      )
      .run(
        2,
        17,
        Buffer.from('\x0a\x20reason:QUOTA_EXHAUSTED'),
        Buffer.from(
          'quotaResetTimeStamp="2026-11-23T08:00:00Z" quotaResetDelay="2m30s"',
        ),
      )
  } finally {
    dbWrite.close()
  }

  const detected = await readConversationStepError(
    brainRoot,
    ID_A,
    baseline,
    'end_turn',
  )
  assert.equal(
    detected,
    'Quota exhausted or rate limited (resets at 2026-11-23T08:00:00Z, retry in 2m30s).',
  )
})

test('readConversationStepError reads newly created DB when baseline predated DB creation', async (t) => {
  const { brainRoot, convDir } = await createEnv(t)
  const baseline = await captureConversationStepBaseline(brainRoot, ID_B)
  assert.deepEqual(baseline, { maxIdx: -1 })

  const db = new DatabaseSync(join(convDir, `${ID_B}.db`))
  try {
    db.exec(
      'CREATE TABLE steps (idx INTEGER PRIMARY KEY, step_type INTEGER, step_payload BLOB)',
    )
    db.prepare(
      'INSERT INTO steps (idx, step_type, step_payload) VALUES (?, ?, ?)',
    ).run(
      0,
      17,
      Buffer.from('INTERNAL (code 500): cold-start upstream failure'),
    )
  } finally {
    db.close()
  }

  assert.equal(
    await readConversationStepError(brainRoot, ID_B, baseline, 'end_turn'),
    'INTERNAL (500): cold-start upstream failure',
  )
})

test('readConversationStepError handles TEXT payloads, refusal after model step, and retry warnings in SQLite', async (t) => {
  const { brainRoot, convDir } = await createEnv(t)
  const dbPath = join(convDir, `${ID_D}.db`)
  const db = new DatabaseSync(dbPath)
  try {
    db.exec(
      'CREATE TABLE steps (idx INTEGER PRIMARY KEY, step_type INTEGER, step_payload TEXT)',
    )
    db.prepare(
      'INSERT INTO steps (idx, step_type, step_payload) VALUES (?, ?, ?)',
    ).run(0, 15, 'assistant partial output')
  } finally {
    db.close()
  }

  assert.equal(
    await readConversationStepError(brainRoot, ID_D, { maxIdx: -1 }, 'refusal'),
    'Model refused to complete the turn.',
  )

  const dbWrite = new DatabaseSync(dbPath)
  try {
    dbWrite
      .prepare(
        'INSERT INTO steps (idx, step_type, step_payload) VALUES (?, ?, ?)',
      )
      .run(1, 17, 'API error (attempt 1): transient 503')
  } finally {
    dbWrite.close()
  }
  assert.equal(
    await readConversationStepError(brainRoot, ID_D, { maxIdx: 0 }, 'end_turn'),
    undefined,
  )

  const dbWrite2 = new DatabaseSync(dbPath)
  try {
    dbWrite2
      .prepare(
        'INSERT INTO steps (idx, step_type, step_payload) VALUES (?, ?, ?)',
      )
      .run(
        2,
        17,
        'Error 503, Message: text payload overload, Status: UNAVAILABLE',
      )
  } finally {
    dbWrite2.close()
  }
  assert.equal(
    await readConversationStepError(brainRoot, ID_D, { maxIdx: 1 }, 'end_turn'),
    'UNAVAILABLE (503): text payload overload',
  )
})

test('readConversationStepError fails closed on (dev, ino) mismatch without opening SQLite', async (t) => {
  const { brainRoot, convDir } = await createEnv(t)
  const dbPath = join(convDir, `${ID_C}.db`)
  const db1 = new DatabaseSync(dbPath)
  try {
    db1.exec(
      'CREATE TABLE steps (idx INTEGER PRIMARY KEY, step_type INTEGER, step_payload BLOB)',
    )
    db1
      .prepare(
        'INSERT INTO steps (idx, step_type, step_payload) VALUES (?, ?, ?)',
      )
      .run(0, 15, Buffer.from('ok'))
  } finally {
    db1.close()
  }

  const baseline = await captureConversationStepBaseline(brainRoot, ID_C)
  assert.equal(baseline.maxIdx, 0)

  await rename(dbPath, join(convDir, `${ID_C}.old.db`))
  const db2 = new DatabaseSync(dbPath)
  try {
    db2.exec(
      'CREATE TABLE steps (idx INTEGER PRIMARY KEY, step_type INTEGER, step_payload BLOB)',
    )
    db2
      .prepare(
        'INSERT INTO steps (idx, step_type, step_payload) VALUES (?, ?, ?)',
      )
      .run(1, 17, Buffer.from('Error 500, Message: replaced, Status: INTERNAL'))
  } finally {
    db2.close()
  }

  let openCalls = 0
  const openDb = (path: string) => {
    openCalls += 1
    return new DatabaseSync(path, { readOnly: true })
  }

  assert.equal(
    await readConversationStepError(brainRoot, ID_C, baseline, 'end_turn', {
      openDb,
    }),
    undefined,
  )
  assert.equal(openCalls, 0)

  assert.equal(
    await readConversationStepError(brainRoot, ID_C, baseline, 'refusal', {
      openDb,
    }),
    'Request was refused before reaching the model (quota exhausted or rate limited).',
  )
  assert.equal(openCalls, 0)
})

test('baseline capture and step error read fail closed on symlink escape, missing steps table, corrupt DB, and invalid UUID', async (t) => {
  const { home, brainRoot, convDir } = await createEnv(t)
  const preModelRefusal =
    'Request was refused before reaching the model (quota exhausted or rate limited).'

  assert.deepEqual(
    await captureConversationStepBaseline(brainRoot, '../escape'),
    { maxIdx: -1 },
  )
  assert.equal(
    await readConversationStepError(
      brainRoot,
      '../escape',
      { maxIdx: -1 },
      'end_turn',
    ),
    undefined,
  )
  assert.equal(
    await readConversationStepError(
      brainRoot,
      '../escape',
      { maxIdx: -1 },
      'refusal',
    ),
    preModelRefusal,
  )

  const outsidePath = join(home, 'outside.db')
  const outsideDb = new DatabaseSync(outsidePath)
  try {
    outsideDb.exec(
      'CREATE TABLE steps (idx INTEGER PRIMARY KEY, step_type INTEGER, step_payload BLOB)',
    )
    outsideDb
      .prepare(
        'INSERT INTO steps (idx, step_type, step_payload) VALUES (?, ?, ?)',
      )
      .run(0, 17, Buffer.from('Error 500, Message: escaped, Status: INTERNAL'))
  } finally {
    outsideDb.close()
  }
  await symlink(outsidePath, join(convDir, `${ID_A}.db`))
  assert.deepEqual(await captureConversationStepBaseline(brainRoot, ID_A), {
    maxIdx: -1,
    unreadable: true,
  })
  assert.equal(
    await readConversationStepError(
      brainRoot,
      ID_A,
      { maxIdx: -1 },
      'end_turn',
    ),
    undefined,
  )
  assert.equal(
    await readConversationStepError(brainRoot, ID_A, { maxIdx: -1 }, 'refusal'),
    preModelRefusal,
  )

  const noStepsDb = new DatabaseSync(join(convDir, `${ID_B}.db`))
  try {
    noStepsDb.exec('CREATE TABLE other (id INTEGER PRIMARY KEY)')
  } finally {
    noStepsDb.close()
  }
  const missingStepsBaseline = await captureConversationStepBaseline(
    brainRoot,
    ID_B,
  )
  assert.equal(missingStepsBaseline.maxIdx, -1)
  assert.equal(missingStepsBaseline.unreadable, undefined)
  assert.equal(
    await readConversationStepError(
      brainRoot,
      ID_B,
      missingStepsBaseline,
      'end_turn',
    ),
    undefined,
  )
  assert.equal(
    await readConversationStepError(
      brainRoot,
      ID_B,
      missingStepsBaseline,
      'refusal',
    ),
    preModelRefusal,
  )

  await writeFile(join(convDir, `${ID_D}.db`), 'definitely-not-sqlite')
  const corruptBaseline = await captureConversationStepBaseline(brainRoot, ID_D)
  assert.equal(corruptBaseline.unreadable, true)
  assert.equal(
    await readConversationStepError(
      brainRoot,
      ID_D,
      corruptBaseline,
      'end_turn',
    ),
    undefined,
  )
  assert.equal(
    await readConversationStepError(
      brainRoot,
      ID_D,
      corruptBaseline,
      'refusal',
    ),
    preModelRefusal,
  )
})

test('readConversationStepError ignores non-17 step_payload prose on refusal', async (t) => {
  const { brainRoot, convDir } = await createEnv(t)
  const dbPath = join(convDir, `${ID_A}.db`)
  const db = new DatabaseSync(dbPath)
  try {
    db.exec(
      'CREATE TABLE steps (idx INTEGER PRIMARY KEY, step_type INTEGER, step_payload BLOB, error_details BLOB)',
    )
    db.prepare(
      'INSERT INTO steps (idx, step_type, step_payload, error_details) VALUES (?, ?, ?, ?)',
    ).run(
      0,
      14,
      Buffer.from(
        'User asked about Error 500, Message: fake boom, Status: INTERNAL and HTTP 429 rate limit retryDelay="10s"',
      ),
      null,
    )
  } finally {
    db.close()
  }

  assert.equal(
    await readConversationStepError(brainRoot, ID_A, { maxIdx: -1 }, 'refusal'),
    'Request was refused before reaching the model (quota exhausted or rate limited).',
  )

  const dbWrite = new DatabaseSync(dbPath)
  try {
    dbWrite
      .prepare(
        'INSERT INTO steps (idx, step_type, step_payload, error_details) VALUES (?, ?, ?, ?)',
      )
      .run(
        1,
        15,
        Buffer.from(
          'Assistant mentioned reason:QUOTA_EXHAUSTED and HTTP 429 rate limit in explanation before refusing',
        ),
        null,
      )
  } finally {
    dbWrite.close()
  }

  assert.equal(
    await readConversationStepError(brainRoot, ID_A, { maxIdx: -1 }, 'refusal'),
    'Model refused to complete the turn.',
  )
})

test('readConversationStepError does not re-attribute stale errors when baseline capture hits transient SQLite failure', async (t) => {
  const { brainRoot, convDir } = await createEnv(t)
  const dbPath = join(convDir, `${ID_B}.db`)
  const db = new DatabaseSync(dbPath)
  try {
    db.exec(
      'CREATE TABLE steps (idx INTEGER PRIMARY KEY, step_type INTEGER, step_payload BLOB)',
    )
    db.prepare(
      'INSERT INTO steps (idx, step_type, step_payload) VALUES (?, ?, ?)',
    ).run(
      0,
      17,
      Buffer.from(
        'Error 500, Message: stale prior-turn error, Status: INTERNAL',
      ),
    )
  } finally {
    db.close()
  }

  const baseline = await captureConversationStepBaseline(brainRoot, ID_B, {
    openDb: () => {
      throw new Error('SQLITE_BUSY')
    },
  })
  assert.equal(baseline.unreadable, true)

  let postOpenCalls = 0
  const postOpenDb = (path: string) => {
    postOpenCalls += 1
    return new DatabaseSync(path, { readOnly: true })
  }

  assert.equal(
    await readConversationStepError(brainRoot, ID_B, baseline, 'end_turn', {
      openDb: postOpenDb,
    }),
    undefined,
  )
  assert.equal(postOpenCalls, 0)

  assert.equal(
    await readConversationStepError(brainRoot, ID_B, baseline, 'refusal', {
      openDb: postOpenDb,
    }),
    'Request was refused before reaching the model (quota exhausted or rate limited).',
  )
  assert.equal(postOpenCalls, 0)
})

test('readConversationStepError filters protobuf retry rows including >16 KiB truncated payloads and surfaces clean protobuf terminal errors', async (t) => {
  const { brainRoot, convDir } = await createEnv(t)
  const dbPath = join(convDir, `${ID_A}.db`)
  const db = new DatabaseSync(dbPath)
  t.after(() => db.close())
  db.exec(
    'CREATE TABLE steps (idx INTEGER PRIMARY KEY, step_type INTEGER, step_payload BLOB)',
  )
  const insert = db.prepare(
    'INSERT INTO steps (idx, step_type, step_payload) VALUES (?, ?, ?)',
  )

  insert.run(
    1,
    17,
    encodeStepErrorPayload({
      shortError: 'API error (attempt 1): stream reading error: unexpected EOF',
      errorId: `${ID_A}-1`,
    }),
  )
  assert.equal(
    await readConversationStepError(brainRoot, ID_A, { maxIdx: 0 }, 'end_turn'),
    undefined,
  )

  const largeStack = `stack frame\n${'x'.repeat(20_000)}`
  insert.run(
    2,
    17,
    encodeStepErrorPayload({
      userError: 'Model produced invalid output.',
      shortError:
        'model output error: model output must contain either output text or tool calls, these cannot both be empty, please try again',
      fullError: largeStack,
    }),
  )
  assert.equal(
    await readConversationStepError(brainRoot, ID_A, { maxIdx: 1 }, 'end_turn'),
    undefined,
  )

  insert.run(
    3,
    17,
    encodeStepErrorPayload({
      userError: 'Agent execution terminated due to error.',
      shortError: 'NOT_FOUND (code 404): Requested entity was not found.',
      fullError: largeStack,
      terminalFlag: true,
    }),
  )
  assert.equal(
    await readConversationStepError(brainRoot, ID_A, { maxIdx: 2 }, 'end_turn'),
    'NOT_FOUND (404): Requested entity was not found.',
  )

  insert.run(4, 15, Buffer.from('planner step'))
  insert.run(
    5,
    17,
    encodeStepErrorPayload({
      userError: 'Agent execution terminated due to error.',
      shortError:
        'UNAUTHENTICATED (code 401): Request had invalid authentication credentials.',
      terminalFlag: true,
    }),
  )
  assert.equal(
    await readConversationStepError(brainRoot, ID_A, { maxIdx: 3 }, 'end_turn'),
    'UNAUTHENTICATED (401): Request had invalid authentication credentials.',
  )

  insert.run(
    6,
    17,
    encodeStepErrorPayload({
      userError:
        'There was a network issue connecting to the server, please try again.',
      shortError:
        'agent executor error: generating and executing: request failed: Post "https://example.invalid/stream": EOF',
      fullError: largeStack,
      terminalFlag: true,
    }),
  )
  assert.equal(
    await readConversationStepError(brainRoot, ID_A, { maxIdx: 5 }, 'end_turn'),
    'agent executor error: generating and executing: request failed: Post "https://example.invalid/stream": EOF',
  )

  insert.run(
    7,
    17,
    encodeStepErrorPayload({
      userError: 'Individual quota reached.',
      shortError: 'RESOURCE_EXHAUSTED (code 429): Individual quota reached.',
      retryInfoJson:
        '{"@type":"type.googleapis.com/google.rpc.RetryInfo","retryDelay":"45s"}',
      terminalFlag: true,
    }),
  )
  assert.equal(
    await readConversationStepError(brainRoot, ID_A, { maxIdx: 6 }, 'end_turn'),
    'Quota exhausted or rate limited (retry in 45s).',
  )

  insert.run(
    8,
    17,
    encodeStepErrorPayload({
      shortError: 'messages.0.content.0.thinking.signature: Field required',
      terminalFlag: true,
    }),
  )
  assert.match(
    (await readConversationStepError(
      brainRoot,
      ID_A,
      { maxIdx: 7 },
      'end_turn',
    )) ?? '',
    /new session/i,
  )

  insert.run(
    9,
    17,
    encodeStepErrorPayload({
      shortError: 'RESOURCE_EXHAUSTED: You have exceeded your current quota.',
      terminalFlag: true,
    }),
  )
  assert.match(
    (await readConversationStepError(
      brainRoot,
      ID_A,
      { maxIdx: 8 },
      'end_turn',
    )) ?? '',
    /Quota exhausted/,
  )

  const corruptVarint = Buffer.concat([
    encodeStepErrorPayload({
      shortError: 'API error (attempt 1): temporary 503',
    }),
    Buffer.alloc(12, 0x80),
  ])
  insert.run(10, 17, corruptVarint)
  assert.ok(
    await readConversationStepError(brainRoot, ID_A, { maxIdx: 9 }, 'end_turn'),
  )
})
