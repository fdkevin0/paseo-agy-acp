import assert from 'node:assert/strict'
import {
  appendFile,
  mkdir,
  open,
  writeFile,
  type FileHandle,
} from 'node:fs/promises'
import { join } from 'node:path'
import { test, type TestContext } from 'node:test'
import { StepDedupe, TranscriptReader } from '../server/brain-store.ts'
import { ModelUsageObserver } from '../server/brain.ts'
import { checkpointRow as cp, plannerStep } from './brain-fixtures.ts'
import { deq, eq, tmpDir } from './helpers.ts'

const id = '11111111-1111-4111-8111-111111111111'
const plan = (step: number, content: string) =>
  plannerStep(step, { content, inputTokens: 70, outputTokens: 3 })
const line = (row: object) => Buffer.from(`${JSON.stringify(row)}\n`)

async function fixture(t: TestContext) {
  const root = await tmpDir(t, 'agy-reader-io-')
  const dir = join(root, id, '.system_generated/logs')
  await mkdir(dir, { recursive: true })
  const path = join(dir, 'transcript_full.jsonl')
  await writeFile(path, '')
  return { root, path }
}

function faultyOpen() {
  let failReadAt: number | undefined
  let readFailed = false
  let failCloseAt: number | undefined
  let closeFailed = false
  const openFile = (async (
    ...args: Parameters<typeof open>
  ): Promise<FileHandle> => {
    const h = await open(...args)
    let armedClose = false
    return {
      stat: () => h.stat(),
      read: async (buf: Buffer, off: number, len: number, pos: number) => {
        // Exclude small identity/probe reads; interrupt an actual payload chunk.
        if (
          failReadAt !== undefined &&
          !readFailed &&
          pos === failReadAt &&
          len > 4096
        ) {
          readFailed = true
          throw Object.assign(new Error('controlled payload EBUSY'), {
            code: 'EBUSY',
          })
        }
        const res = await h.read(buf, off, len, pos)
        if (failCloseAt !== undefined && !closeFailed && pos === failCloseAt)
          armedClose = true
        return res
      },
      close: async () => {
        await h.close()
        if (armedClose) {
          armedClose = false
          closeFailed = true
          throw Object.assign(new Error('controlled close EIO'), {
            code: 'EIO',
          })
        }
      },
    } as unknown as FileHandle
  }) as typeof open
  return {
    openFile,
    failReadOnceAt: (pos: number) => (
      (failReadAt = pos),
      (readFailed = false),
      () => readFailed
    ),
    failCloseAfterReadAt: (pos: number) => (
      (failCloseAt = pos),
      (closeFailed = false),
      () => closeFailed
    ),
  }
}

async function assertRecoveryAt(t: TestContext, pos: number) {
  const f = await fixture(t)
  await writeFile(
    f.path,
    Buffer.concat([line(cp(1)), line(plan(2, 'x'.repeat(1_400_000)))]),
  )
  const fault = faultyOpen()
  const reader = new TranscriptReader(fault.openFile)
  const failed = fault.failReadOnceAt(pos)
  const usage = new ModelUsageObserver(-1, () => {})
  const dedupe = new StepDedupe()
  await assert.rejects(reader.read(f.root, id), /controlled payload EBUSY/)
  eq(failed(), true)
  const res = await reader.read(f.root, id)
  usage.observe(res)
  eq(usage.latest?.inputTokens, 70)
  eq(
    res.rows.filter((r) => r.type === 'CHECKPOINT' && dedupe.fresh(r)).length,
    1,
  )
  eq((await reader.read(f.root, id)).rows.length, 0)
}

test('reader recovery delivers an unreturned prefix once after I/O at 0 and 1048576', async (t) => {
  await assertRecoveryAt(t, 0)
  await assertRecoveryAt(t, 1024 * 1024)
})

test('append I/O rollback retains already-delivered prefix and torn UTF-8 remainder', async (t) => {
  const f = await fixture(t)
  const fault = faultyOpen()
  const reader = new TranscriptReader(fault.openFile)
  const content = '界'.repeat(500_000)
  const row = line(plan(2, content))
  const cut = row.indexOf(Buffer.from('界')) + 1
  await writeFile(f.path, Buffer.concat([line(cp(1)), row.subarray(0, cut)]))
  const first = await reader.read(f.root, id)
  deq(first.rows, [cp(1)])
  eq(first.snapshotStepIndices, undefined)
  await appendFile(f.path, Buffer.concat([row.subarray(cut), line(cp(3))]))
  const failed = fault.failReadOnceAt(line(cp(1)).length + 1024 * 1024)
  await assert.rejects(reader.read(f.root, id), /controlled payload EBUSY/)
  eq(failed(), true)
  const rec = await reader.read(f.root, id)
  eq(rec.reset, false)
  deq(rec.rows, [plan(2, content), cp(3)])
  deq(rec.snapshotStepIndices, new Set([1, 2, 3]))
  deq((await reader.read(f.root, id)).rows, [])
})

test('rewrite I/O rollback cannot prune old identities before replacement UTF-8 tail completes', async (t) => {
  const f = await fixture(t)
  const fault = faultyOpen()
  const reader = new TranscriptReader(fault.openFile)
  const dedupe = new StepDedupe()
  await writeFile(f.path, Buffer.concat([line(cp(1)), line(cp(8))]))
  const old = await reader.read(f.root, id)
  deq(old.snapshotStepIndices, new Set([1, 8]))
  deq(
    old.rows.map((r) => dedupe.fresh(r)),
    [true, true],
  )
  const tail = line(plan(9, '界'))
  const cut = tail.indexOf(Buffer.from('界')) + 1
  const repl = [cp(1), plan(2, 'x'.repeat(1_400_000)), cp(3)]
  await writeFile(
    f.path,
    Buffer.concat([...repl.map(line), tail.subarray(0, cut)]),
  )
  const failed = fault.failReadOnceAt(1024 * 1024)
  await assert.rejects(reader.read(f.root, id), /controlled payload EBUSY/)
  eq(failed(), true)
  eq(dedupe.fresh(cp(8)), false)
  const rec = await reader.read(f.root, id)
  eq(rec.reset, true)
  deq(rec.rows, repl)
  eq(rec.snapshotStepIndices, undefined)
  eq(dedupe.fresh(cp(1)), false)
  eq(dedupe.fresh(cp(3)), true)
  eq(dedupe.fresh(cp(8)), false)
  await appendFile(f.path, tail.subarray(cut))
  const complete = await reader.read(f.root, id)
  eq(complete.reset, false)
  deq(complete.rows, [plan(9, '界')])
  deq(complete.snapshotStepIndices, new Set([1, 2, 3, 9]))
  dedupe.prune(complete.snapshotStepIndices!)
  eq(dedupe.fresh(cp(8)), true)
  eq(dedupe.fresh(cp(3)), false)
})

test('close failure rolls back snapshot candidates without retaining undelivered indices', async (t) => {
  const f = await fixture(t)
  const fault = faultyOpen()
  const reader = new TranscriptReader(fault.openFile)
  const row = line(plan(2, '界'))
  const cut = row.indexOf(Buffer.from('界')) + 1
  const init = Buffer.concat([line(cp(1)), row.subarray(0, cut)])
  await writeFile(f.path, init)
  deq((await reader.read(f.root, id)).rows, [cp(1)])
  await appendFile(f.path, Buffer.concat([row.subarray(cut), line(cp(3))]))
  const failed = fault.failCloseAfterReadAt(line(cp(1)).length)
  await assert.rejects(reader.read(f.root, id), /controlled close EIO/)
  eq(failed(), true)
  await writeFile(f.path, Buffer.concat([init, row.subarray(cut), line(cp(4))]))
  const rec = await reader.read(f.root, id)
  eq(rec.reset, false)
  deq(rec.rows, [plan(2, '界'), cp(4)])
  deq(rec.snapshotStepIndices, new Set([1, 2, 4]))
})
