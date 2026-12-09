import { randomUUID } from 'node:crypto'
import {
  appendFile,
  mkdir,
  mkdtemp,
  open,
  readFile,
  rm,
  writeFile,
} from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { writeFileAtomic, writeTimedDb } from './helpers.ts'

export type Row = Record<string, unknown>
export const parent = '11111111-1111-4111-8111-111111111111'
export const child = '22222222-2222-4222-8222-222222222222'
export const grandchild = '33333333-3333-4333-8333-333333333333'

export const encode = (rows: readonly Row[]) =>
  rows.map((r) => `${JSON.stringify(r)}\n`).join('')
export const done = (s: number, content = 'finished') => plannerStep(s, content)
export const invoke = (id: string): Row[] => [
  userStep(1, 'work'),
  plannerStep(2, {
    toolCalls: [{ id: 'invoke', name: 'invoke_subagent', args: {} }],
  }),
  genericStep(3, JSON.stringify({ conversationId: id })),
  done(4, 'waiting'),
]
export const report = (
  Recipient: string,
  Message: string,
  start = 1,
): Row[] => [
  plannerStep(start, {
    toolCalls: [
      {
        id: `report-${start}`,
        name: 'send_message',
        args: { Recipient, Message },
      },
    ],
  }),
  genericStep(start + 1, 'Message sent'),
  done(start + 2, 'I sent the report.'),
]
export const modelRow = (
  s: number,
  inputTokens: number,
  content = 'model text',
) => plannerStep(s, { inputTokens, outputTokens: 1, content })
export const checkpointRow = (step_index: number, extra: Row = {}): Row => ({
  step_index,
  type: 'CHECKPOINT',
  status: 'DONE',
  ...extra,
})
export const checkpointStep = checkpointRow

function varint(value: number): Buffer {
  const out: number[] = []
  let v = BigInt(value)
  while (v >= 0x80n) {
    out.push(Number(v & 0x7fn) | 0x80)
    v >>= 7n
  }
  out.push(Number(v))
  return Buffer.from(out)
}

export const encodeProtoField = (
  field: number,
  payload: number | Uint8Array,
): Buffer =>
  typeof payload === 'number'
    ? Buffer.concat([varint(field << 3), varint(payload)])
    : Buffer.concat([varint((field << 3) | 2), varint(payload.length), payload])

export function encodeGenMetadataContextUsage(f: {
  maxTokens?: number
  estimatedTokens?: number
}): Buffer {
  const parts: Buffer[] = []
  if (f.estimatedTokens !== undefined)
    parts.push(encodeProtoField(1, f.estimatedTokens))
  if (f.maxTokens !== undefined) parts.push(encodeProtoField(4, f.maxTokens))
  return encodeProtoField(
    1,
    encodeProtoField(9, encodeProtoField(10, Buffer.concat(parts))),
  )
}

export const encodeGenMetadataMaxContext = (maxTokens: number) =>
  encodeGenMetadataContextUsage({ maxTokens })

type StepErrFields = {
  userError?: string
  shortError?: string
  fullError?: string
  errorId?: string
  retryInfoJson?: string
  terminalFlag?: boolean
}

export function encodeStepErrorPayload(f: StepErrFields): Buffer {
  const fields: [number, string | undefined][] = [
    [1, f.userError],
    [2, f.shortError],
    [3, f.fullError],
    [6, f.errorId],
    [10, f.retryInfoJson],
  ]
  const errs = fields
    .filter((x): x is [number, string] => x[1] !== undefined)
    .map(([n, s]) => encodeProtoField(n, Buffer.from(s, 'utf8')))
  const step = [encodeProtoField(3, Buffer.concat(errs))]
  if (f.terminalFlag) step.push(encodeProtoField(5, 1))
  // Leading step metadata envelope bytes matching real agy 1.5.18 SQLite rows.
  const uuid = Buffer.from('e6b81e75-87d0-4ef7-9d3c-3174267c5a46', 'utf8')
  return Buffer.concat([
    encodeProtoField(1, uuid),
    encodeProtoField(24, Buffer.concat(step)),
  ])
}

export async function fixture() {
  const root = await mkdtemp(join(tmpdir(), 'agy-brain-test-'))
  const path = (id: string) =>
    join(root, id, '.system_generated/logs/transcript_full.jsonl')
  return {
    root,
    path,
    put: (id: string, rows: Row[]) =>
      writeTranscript(root, id, rows).then(() => undefined),
    /** Rewrite like agy's WriteFullTranscript: O_TRUNC on the same inode. */
    async rewrite(id: string, rows: Row[], whileEmpty?: () => Promise<void>) {
      const file = await open(path(id), 'r+')
      try {
        await file.truncate(0)
        await whileEmpty?.()
        await file.write(encode(rows), 0)
      } finally {
        await file.close()
      }
    },
    subagent: (
      p: string,
      c: string,
      state = 'SUBAGENT_STATE_ALIVE',
      spawnStepIndex = 3,
      spawnCallId = 'invoke',
    ) => writeSubagent(root, p, c, { state, spawnStepIndex, spawnCallId }),
    deliver: (
      to: string,
      sender: string,
      content: string,
      read = true,
      id: string = randomUUID(),
      tool?: InboxOpts['tool'],
    ) => writeInbox(root, to, { id, sender, content, read, tool }),
    close: () => rm(root, { recursive: true, force: true }),
  }
}

export const userStep = (
  step_index: number,
  content = 'work',
  extra: Row = {},
): Row => ({
  step_index,
  type: 'USER_INPUT',
  content,
  ...extra,
})

type PlannerOpts = {
  content?: string
  thinking?: string
  status?: string
  toolCalls?: readonly { id?: string; name: string; args?: unknown }[]
  inputTokens?: number
  outputTokens?: number
  cacheReadTokens?: number
  cacheWriteTokens?: number
  extra?: Row
}

const PLANNER_KEYS = [
  ['content', 'content'],
  ['thinking', 'thinking'],
  ['toolCalls', 'tool_calls'],
  ['inputTokens', 'input_tokens'],
  ['outputTokens', 'output_tokens'],
  ['cacheReadTokens', 'cache_read_tokens'],
  ['cacheWriteTokens', 'cache_write_tokens'],
] as const

export function plannerStep(
  step_index: number,
  opts: string | PlannerOpts = {},
): Row {
  const o = typeof opts === 'string' ? { content: opts } : opts
  const row: Row = {
    step_index,
    type: 'PLANNER_RESPONSE',
    status: o.status ?? 'DONE',
  }
  for (const [k, out] of PLANNER_KEYS) if (o[k] !== undefined) row[out] = o[k]
  return o.extra ? { ...row, ...o.extra } : row
}

export const genericStep = (
  step_index: number,
  content?: unknown,
  status = 'DONE',
  extra: Row = {},
): Row => ({
  step_index,
  type: 'GENERIC',
  status,
  ...(content !== undefined ? { content } : {}),
  ...extra,
})

export const errorStep = (
  step_index: number,
  text: string,
  o: {
    source?: string | null
    status?: string
    createdAt?: string
    field?: 'error' | 'content'
    extra?: Row
  } = {},
): Row => ({
  step_index,
  type: 'ERROR_MESSAGE',
  ...(o.status ? { status: o.status } : {}),
  ...(o.source !== undefined ? { source: o.source } : {}),
  ...(o.createdAt ? { created_at: o.createdAt } : {}),
  [o.field ?? (o.source === 'SYSTEM' ? 'error' : 'content')]: text,
  ...o.extra,
})

export const systemStep = (
  step_index: number,
  sender: string,
  content: string,
  o: { priority?: string; timestamp?: string } = {},
): Row => ({
  step_index,
  type: 'SYSTEM_MESSAGE',
  content: `<SYSTEM_MESSAGE>\n[Message] timestamp=${o.timestamp ?? '2026-11-08T17:00:00Z'} sender=${sender} priority=${o.priority ?? 'MESSAGE_PRIORITY_HIGH'} content=${content}\n</SYSTEM_MESSAGE>`,
})
export const message = systemStep

export async function writeTranscript(
  root: string,
  id: string,
  rows: readonly Row[],
  o: { append?: boolean; partial?: string; mtime?: Date } = {},
): Promise<string> {
  const dir = join(root, id, '.system_generated/logs')
  const file = join(dir, 'transcript_full.jsonl')
  const payload = encode(rows) + (o.partial ?? '')
  await mkdir(dir, { recursive: true })
  if (o.append) await appendFile(file, payload)
  else if (o.mtime) await writeFileAtomic(file, payload, o.mtime)
  else await writeFile(file, payload)
  return file
}

export const appendTranscript = (
  root: string,
  id: string,
  rows: readonly Row[],
) => writeTranscript(root, id, rows, { append: true })

type InboxOpts = {
  id?: string
  sender: string
  content: string
  read?: boolean
  priority?: string
  timestamp?: string
  tool?: {
    conversationId?: string
    stepIndex: number
    callId: string
    name: string
    args?: Row
  }
}

export async function writeInbox(
  root: string,
  recipient: string,
  o: InboxOpts,
): Promise<string> {
  const id = o.id ?? randomUUID()
  const dir = join(root, recipient, '.system_generated/messages')
  const t = o.tool
  const sourceMetadata = t && {
    tool: {
      conversationId: t.conversationId ?? o.sender,
      stepIndex: t.stepIndex,
      toolCall: {
        id: t.callId,
        name: t.name,
        argumentsJson: JSON.stringify(t.args ?? {}),
      },
    },
  }
  const msg = {
    id,
    sender: o.sender,
    recipient,
    priority: o.priority ?? 'MESSAGE_PRIORITY_HIGH',
    content: o.content,
    timestamp: o.timestamp ?? new Date().toISOString(),
    ...(sourceMetadata ? { sourceMetadata } : {}),
  }
  await writeFileAtomic(join(dir, `${id}.json`), JSON.stringify(msg))
  const readPath = join(dir, 'read.json')
  const map = await readFile(readPath, 'utf8').then(
    (s) => JSON.parse(s) as Record<string, boolean>,
    () => ({}) as Record<string, boolean>,
  )
  if (o.read ?? true) map[id] = true
  else delete map[id]
  await writeFileAtomic(readPath, JSON.stringify(map))
  return id
}

type SubagentOpts = {
  state?: string
  spawnStepIndex?: number
  spawnCallId?: string
  role?: string
  typeName?: string
  initContent?: string
  initRead?: boolean
  skipInit?: boolean
}

export async function writeSubagent(
  root: string,
  parentId: string,
  childId: string,
  o: SubagentOpts = {},
): Promise<void> {
  const idx = o.spawnStepIndex ?? 3
  const dir = join(root, parentId, '.system_generated/subagents')
  const desc = {
    typeName: o.typeName ?? 'research',
    role: o.role ?? 'Researcher',
  }
  const body = {
    conversationId: childId,
    subagentDescriptor: desc,
    spawnStepIndex: idx,
    state: o.state ?? 'SUBAGENT_STATE_ALIVE',
  }
  await writeFileAtomic(join(dir, `${childId}.json`), JSON.stringify(body))
  if (o.skipInit) return
  await writeInbox(root, childId, {
    id: 'init',
    sender: parentId,
    content: o.initContent ?? 'work',
    read: o.initRead ?? true,
    tool: {
      conversationId: parentId,
      stepIndex: idx,
      callId: o.spawnCallId ?? 'invoke',
      name: 'invoke_subagent',
    },
  })
}

let dbEpoch = 1_700_000_000

type ConvDbEntries = {
  gen?: readonly {
    idx: number
    data?: Uint8Array
    maxTokens?: number
    estimatedTokens?: number
  }[]
  steps?: readonly {
    idx: number
    stepType: number
    payload?: Uint8Array | string | null
    errorDetails?: string | null
    errorFields?: StepErrFields
  }[]
  epochSeconds?: number
}

const GEN_DDL =
  'CREATE TABLE IF NOT EXISTS gen_metadata (idx INTEGER PRIMARY KEY, data BLOB)'
const GEN_INS = 'INSERT OR REPLACE INTO gen_metadata (idx, data) VALUES (?, ?)'
const STEP_DDL =
  'CREATE TABLE IF NOT EXISTS steps (idx INTEGER PRIMARY KEY, step_type INTEGER, step_payload BLOB, error_details TEXT)'
const STEP_INS =
  'INSERT OR REPLACE INTO steps (idx, step_type, step_payload, error_details) VALUES (?, ?, ?, ?)'

export function writeConversationDb(
  dir: string,
  nativeId: string,
  e: ConvDbEntries,
): string {
  const dbPath = join(dir, `${nativeId}.db`)
  writeTimedDb(
    dbPath,
    (db) => {
      if (e.gen) {
        db.exec(GEN_DDL)
        const ins = db.prepare(GEN_INS)
        for (const r of e.gen)
          ins.run(r.idx, r.data ?? encodeGenMetadataContextUsage(r))
      }
      if (e.steps) {
        db.exec(STEP_DDL)
        const ins = db.prepare(STEP_INS)
        for (const r of e.steps)
          ins.run(
            r.idx,
            r.stepType,
            r.payload !== undefined
              ? r.payload
              : r.errorFields
                ? encodeStepErrorPayload(r.errorFields)
                : null,
            r.errorDetails ?? null,
          )
      }
    },
    e.epochSeconds ?? ++dbEpoch,
  )
  return dbPath
}
