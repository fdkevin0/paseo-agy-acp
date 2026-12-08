import assert from 'node:assert/strict'
import { test } from 'node:test'
import { BrainTranscriptProjector } from '../server/brain-projector.ts'
import { watchForegroundTranscript } from '../server/brain.ts'
import { mergeCompactionHistory } from '../server/history.ts'
import { ScriptedTranscriptReader } from './helpers.ts'

const planner = (step_index: number, id?: string) => ({
  step_index,
  type: 'PLANNER_RESPONSE',
  status: 'DONE',
  tool_calls: [
    { ...(id ? { id } : {}), name: 'read_file', args: { Path: '/file' } },
  ],
})
const metadata = (step: number, id: string) => ({
  messages: [],
  readIds: new Set<string>(),
  unconsumedHighPriority: [],
  consumedNonUserCount: 0,
  stepCallIds: new Map([[step, id]]),
})

test('raw checkpoint observation reconciles only confirmed snapshot deletion before step reuse', async (t) => {
  const items: unknown[] = []
  const cp = { step_index: 2, type: 'CHECKPOINT', status: 'DONE' }
  const reader = new ScriptedTranscriptReader([
    { rows: [cp], reset: true, snapshotStepIndices: new Set([2]) },
    { rows: [], reset: true },
    { rows: [cp], reset: false },
    { rows: [], reset: false, snapshotStepIndices: new Set([1]) },
    { rows: [cp], reset: false },
  ])
  const watcher = watchForegroundTranscript({
    root: '',
    nativeId: '',
    sessionId: 's',
    minStepIndex: -1,
    pollIntervalMs: 60_000,
    reader,
    isCurrent: () => true,
    onUsage: () => {},
    onItem: (item) => items.push(item),
  })
  t.after(() => watcher.stop())
  await watcher.poll()
  await watcher.poll()
  await watcher.poll()
  assert.equal(
    items.length,
    1,
    'unconfirmed empty/torn replay retains identity',
  )
  await watcher.poll()
  await watcher.poll()
  assert.equal(
    items.length,
    2,
    'confirmed deletion permits a later checkpoint occurrence',
  )
})

function assertVerifiedProvenance(spec: {
  toolId?: string
  beforePlanner?: (p: BrainTranscriptProjector) => void
  beforeGeneric?: (p: BrainTranscriptProjector) => void
  expectedRunningVerified: boolean
  expectedCompactions: number
  expectedNotifications: number
}) {
  const p = new BrainTranscriptProjector('s')
  spec.beforePlanner?.(p)
  const items = p.project(planner(1, spec.toolId))
  spec.beforeGeneric?.(p)
  items.push(
    ...p.project({
      step_index: 2,
      type: 'GENERIC',
      status: 'DONE',
      content: 'result',
    }),
  )
  const tools = items.filter((item) => item.type === 'tool_call')
  assert.deepEqual(
    tools.map((item) => item.status),
    ['running', 'completed'],
  )
  assert.equal(tools[1].callId, 'native')
  assert.deepEqual(
    tools.map((item) => p.isVerifiedItem(item)),
    [spec.expectedRunningVerified, true],
  )
  items.push(
    ...p.project({ step_index: 3, type: 'CHECKPOINT', status: 'DONE' }),
  )
  const merged = mergeCompactionHistory(
    [{ item: tools[1], resultProvided: true }],
    items.map((item) => ({
      item,
      verified: p.isVerifiedItem(item),
      anchor: item.type !== 'tool_call' || item.status !== 'running',
    })),
  )
  assert.equal(
    merged.filter(({ item }) => item.type === 'compaction').length,
    spec.expectedCompactions,
  )
  assert.equal(
    merged.filter(({ item }) => item.type === 'notification').length,
    spec.expectedNotifications,
  )
}

test('tool_id emissions retain verified provenance through compaction history', () => {
  assertVerifiedProvenance({
    toolId: 'native',
    expectedRunningVerified: true,
    expectedCompactions: 1,
    expectedNotifications: 0,
  })
})

test('step_metadata emissions retain verified provenance through compaction history', () => {
  assertVerifiedProvenance({
    beforeGeneric: (p) => p.syncMetadata(metadata(2, 'native'), []),
    expectedRunningVerified: false,
    expectedCompactions: 1,
    expectedNotifications: 0,
  })
})

test('verified ACP emissions retain verified provenance through compaction history', () => {
  assertVerifiedProvenance({
    beforePlanner: (p) => p.bindToolCallIds(['native'], new Set(['native'])),
    expectedRunningVerified: true,
    expectedCompactions: 1,
    expectedNotifications: 0,
  })
})

function assertSupersededVerified(spec: {
  toolId?: string
  beforePlanner?: (p: BrainTranscriptProjector) => void
}) {
  const p = new BrainTranscriptProjector('s')
  spec.beforePlanner?.(p)
  const emitted = p.project(planner(1, spec.toolId))
  emitted.push(...p.project(planner(3, 'next')))
  const canceled = emitted.filter(
    (item): item is Extract<typeof item, { type: 'tool_call' }> =>
      item.type === 'tool_call' && item.status === 'canceled',
  )
  assert.equal(canceled.length, 1)
  assert.equal(canceled[0].callId, 'native')
  assert.equal(p.isVerifiedItem(canceled[0]), true)
}

test('superseded terminal emissions inherit verified pending identity', () => {
  assertSupersededVerified({ toolId: 'native' })
  assertSupersededVerified({
    beforePlanner: (p) => p.bindToolCallIds(['native'], new Set(['native'])),
  })
})

function assertBrainJsonData(output: unknown) {
  const p = new BrainTranscriptProjector('s')
  p.bindToolCallIds(['acp-id'], new Set(['acp-id']))
  const running = p.project({
    step_index: 1,
    type: 'PLANNER_RESPONSE',
    status: 'DONE',
    tool_calls: [{ name: 'Vendor.custom', args: { nested: null } }],
  })
  const completed = p.project({
    step_index: 2,
    type: 'GENERIC',
    status: 'DONE',
    content: output,
  })
  assert.equal(running.length, 1)
  assert.equal(completed.length, 1)
  const item = completed[0]
  assert.ok(item?.type === 'tool_call' && item.detail.type === 'unknown')
  assert.equal(item.callId, 'acp-id')
  assert.equal(item.status, 'completed')
  assert.deepEqual(item.detail.input, { nested: null })
  assert.deepEqual(item.detail.output, output)
  assert.equal(p.isVerifiedItem(item), true)
}

test('Brain JSON null remains data with verified ACP identity', () => {
  assertBrainJsonData(null)
})

test('Brain JSON content remains data with verified ACP identity', () => {
  assertBrainJsonData({
    content: [{ type: 'text', text: 'real tool content' }],
    nested: null,
  })
})
