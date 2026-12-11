import assert from 'node:assert/strict'
import { mkdir, rm, symlink, writeFile } from 'node:fs/promises'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { test, type TestContext as TCtx } from 'node:test'
import {
  extractStepUsage as extU,
  readConversationCompactionWindow as readWin,
  readLastStepIndex as lastIdx,
  readLatestStepUsage as latestU,
} from '../server/brain-store.ts'
import { promptUsage as pu } from '../server/mapping.ts'
import {
  appendTranscript as app,
  encodeGenMetadataContextUsage as encCtx,
  encodeGenMetadataMaxContext as encMax,
  encodeProtoField as encF,
  genericStep as gen,
  plannerStep as pln,
  systemStep as sys,
  userStep as usr,
  writeConversationDb as wrDb,
  writeTranscript as wr,
  type Row,
} from './brain-fixtures.ts'
import {
  CAN,
  createSessionHarness as mkH,
  defaultConfigOptions as defCfg,
  deq,
  END,
  eq,
  sequenceDouble as seqD,
  tmpDir,
  type FakeAcpHandlers as AcpH,
  type FakeAcpRuntime as AcpRt,
} from './helpers.ts'

type H = Awaited<ReturnType<typeof mkH>>
type PFn = NonNullable<AcpH['prompt']>
type GR = NonNullable<Parameters<typeof wrDb>[2]['gen']>
type SnapFn = (r: string, id: string) => Promise<unknown>

const seqP = (fns: readonly PFn[]): PFn => seqD(fns)
const uid = (d: string) => `88888888-8888-4888-8888-8888888888${d}`
const NATIVE = '11111111-1111-4111-8111-111111111111'
const BIG = { inputTokens: 600_000, outputTokens: 4405, totalTokens: 604_405 }
const bill = (i: number, o: number) => ({
  inputTokens: i,
  outputTokens: o,
  totalTokens: i + o,
})
const pT = (s: number, i: number, o = 0, content?: string) =>
  pln(s, { inputTokens: i, outputTokens: o, ...(content ? { content } : {}) })
const mods = () =>
  defCfg({
    models: [
      ['test', 'Test'],
      ['gpt-oss-120b-medium', 'GPT-OSS 120B'],
      ['model-b', 'Model B'],
    ],
  })
const db = (h: H, id: string, g: GR) => wrDb(h.conversationsDir, id, { gen: g })
const gR = (idx: number, maxTokens?: number, estimatedTokens?: number) => ({
  idx,
  maxTokens,
  estimatedTokens,
})
const wE = (genIdx: number, maxTokens?: number, estimatedTokens?: number) => ({
  ...(maxTokens !== undefined && { maxTokens }),
  ...(estimatedTokens !== undefined && { estimatedTokens }),
  genIdx,
})
const uUp = (rt: AcpRt, sid: string, used: number, size: number) =>
  rt.emitUpdate({ sessionUpdate: 'usage_update', used, size }, sid)
const stT = (u: number, s: number, b = true): PFn => {
  const res = { ...END, ...(b ? { usage: BIG } : {}) }
  return async (p, rt) => (await uUp(rt, p.sessionId, u, s), res)
}
const wins = (h: H, n = 0, sid?: string) =>
  h
    .eventsOf('session.usage', sid)
    .slice(n)
    .map((e) => e.usage.contextWindowMaxTokens)
const stepW = async (h: H, fn: () => Promise<unknown>, sid?: string) => {
  const m = h.eventsOf('session.usage', sid).length
  await fn()
  return wins(h, m, sid)
}
const uV = (h: H, sid?: string) => {
  const u = h.latestUsage(sid)
  return [
    u.contextWindowUsedTokens,
    u.contextWindowMaxTokens,
    u.inputTokens,
    u.outputTokens,
  ]
}
const openP = (
  h: H,
  sid: string,
  id: string,
  model = 'test',
  history?: 'replay' | 'skip',
) =>
  h.open({
    sessionId: sid,
    requestId: `o-${sid}`,
    history,
    persistence: { version: 1, data: { sessionId: id } },
    config: { model },
  })
const mk = (t: TCtx, prompt?: PFn, acp: AcpH = {}) =>
  mkH(t, { prefix: 'agy-cu-', acp: { configOptions: mods, prompt, ...acp } })
const ext = (r: Record<string, unknown>) =>
  extU({ type: 'PLANNER_RESPONSE', ...r })
const appP =
  (getH: () => H, rows: () => Row[], res: Awaited<ReturnType<PFn>>): PFn =>
  async (p) => (await app(getH().brainRoot, p.sessionId, rows()), res)

const chkSym = async (
  br: string,
  cd: string,
  out: string,
  id: string,
  suf: '' | '-wal' | '-shm',
) => {
  wrDb(cd, id, { gen: [gR(0, 512e3)] })
  await readWin(br, id)
  if (!suf) await rm(join(cd, `${id}.db`))
  await symlink(out, join(cd, `${id}.db${suf}`))
  await assert.rejects(readWin(br, id), { name: 'BrainEscapeError' })
}

test('latest usage respects turn boundaries, incomplete/zero/cache rows, and no-LF/torn tails', async (t) => {
  const root = await tmpDir(t, 'agy-cu-r-')
  deq(await latestU(root, NATIVE), { lastStepIndex: -1 })
  await wr(root, NATIVE, [
    pT(28, 70207, 256),
    usr(29, ''),
    pln(30, { thinking: 'none' }),
  ])
  const ls = (await latestU(root, NATIVE)).lastStepUsage
  eq(pu(BIG, { lastStep: ls }).contextWindowUsedTokens, 70463)
  deq(await latestU(root, NATIVE, 28), { lastStepIndex: 30 })
  deq(await latestU(root, NATIVE, 29), { lastStepIndex: 30 })
  const cU = ext({ cache_read_tokens: 90, cache_write_tokens: 10 })
  eq(pu(null, { lastStep: cU }).contextWindowUsedTokens, 100)
  const z = { input_tokens: 0, output_tokens: 0, cache_read_tokens: 0 }
  eq(ext({ ...z, cache_write_tokens: 0 }), undefined)
  eq(ext({ input_tokens: -1, output_tokens: NaN }), undefined)
  eq(extU({ type: 'GENERIC', input_tokens: 10 }), undefined)

  const file = join(
    root,
    NATIVE,
    '.system_generated/logs/transcript_full.jsonl',
  )
  const prev = JSON.stringify(pT(1, 10))
  const lat = JSON.stringify(pT(2, 70, 3, '中'.repeat(30000)))
  const latB = Buffer.from(lat)
  const torn = latB.subarray(0, latB.indexOf(Buffer.from('中')) + 1)
  const ck = async (d: string | Buffer, s: number, i?: number) => {
    await writeFile(file, d)
    const r = await latestU(root, NATIVE)
    eq(await lastIdx(root, NATIVE), s)
    deq([r.lastStepIndex, r.lastStepUsage?.inputTokens], [s, i])
    deq(await latestU(root, NATIVE, s), { lastStepIndex: s })
  }
  await ck(`${prev}\n${lat}\n`, 2, 70)
  await ck(`${prev}\n${lat}`, 2, 70)
  await ck(`${prev}\n{"step_index":2`, 1, 10)
  await ck(Buffer.concat([Buffer.from(`${prev}\n`), torn]), 1, 10)
  await ck('{"step_index":2', -1)
  const big = [
    'old'.repeat(100000),
    JSON.stringify(pT(21, 70, 3, '中'.repeat(30000))),
    JSON.stringify(gen(22)),
    '{"step_index":23',
  ].join('\n')
  await writeFile(file, big)
  const exp = { inputTokens: 70, outputTokens: 3, cachedReadTokens: 0 }
  deq(await latestU(root, NATIVE, 20), {
    lastStepUsage: exp,
    lastStepIndex: 22,
  })
})

test('persisted restore, live compaction window, model switches, settlement upgrade, and unsolicited config updates', async (t) => {
  const ps = [stT(15e3, 1_048_576), stT(30e3, 1e6), stT(35e3, 1e6)]
  const h = await mk(t, seqP(ps))
  await wr(h.brainRoot, NATIVE, [pT(1, 70, 3)])
  db(h, NATIVE, [gR(0, 512e3)])
  await openP(h, 's1', NATIVE)
  deq(uV(h, 's1'), [73, 512e3, undefined, undefined])
  await openP(h, 's2', NATIVE, 'gpt-oss-120b-medium')
  deq(uV(h, 's2'), [73, undefined, undefined, undefined])

  const { nativeId } = await h.open()
  const sw = (fn: () => Promise<unknown>) => stepW(h, fn)
  db(h, nativeId, [gR(0, 512e3)])
  deq(await sw(() => h.prompt('t1')), [512e3, 512e3])
  eq(uV(h)[0], 15e3)
  deq(await sw(() => h.configure({ model: 'model-b' })), [undefined])
  deq(await sw(() => h.prompt('t2')), [1e6, 1e6])
  db(h, nativeId, [gR(1, 256e3)])
  deq(await sw(() => h.prompt('t3')), [256e3, 256e3])
  deq(await sw(() => h.configure({ model: 'test' })), [512e3])

  const opt = [{ optionId: 'y', name: 'Allow', kind: 'allow_once' as const }]
  const h2 = await mk(t, async (p, rt) => {
    await uUp(rt, p.sessionId, 15e3, 1_048_576)
    await rt.requestPermission({
      toolCall: { toolCallId: 'b', title: 'b' },
      options: opt,
    })
    return { ...END, usage: BIG }
  })
  const { nativeId: nid2 } = await h2.open()
  const run2 = h2.prompt('wait')
  const perm = await h2.waitForEvent((e) => e.type === 'session.permission')
  assert.ok(perm.type === 'session.permission')
  eq(uV(h2)[1], 1_048_576)
  db(h2, nid2, [gR(0, 512e3)])
  await h2.respondPermission(perm.request.id, {
    behavior: 'allow',
    selectedActionId: 'y',
  })
  await run2
  deq(wins(h2), [1_048_576, 512e3])
  eq(uV(h2)[0], 15e3)

  const arch = 'aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa'
  const swP: PFn = async (p, rt) => {
    const opts = mods()
    opts[0].currentValue = 'model-b'
    rt.configOptions = opts
    const u = {
      sessionUpdate: 'config_option_update' as const,
      configOptions: opts,
    }
    await rt.emitUpdate(u, p.sessionId)
    return END
  }
  const loadH: AcpH['loadSessionHandler'] = async (p, rt) => {
    await uUp(rt, p.sessionId, 300, 256e3)
    await uUp(rt, p.sessionId, 900, 256e3)
    rt.emitCommands(undefined, p.sessionId)
    return { configOptions: structuredClone(rt.configOptions) }
  }
  const h3 = await mk(
    t,
    seqP([stT(12e3, 1_048_576, false), swP, stT(20e3, 1e6)]),
    { loadSessionHandler: loadH },
  )
  db(h3, arch, [gR(0, 200e3)])
  await openP(h3, 'rep', arch, 'gpt-oss-120b-medium', 'replay')
  deq(wins(h3, 0, 'rep'), [200e3, 200e3, undefined])
  const { nativeId: nid3 } = await h3.open({ sessionId: 's', requestId: 'o-s' })
  await h3.prompt('p1')
  db(h3, nid3, [gR(0, 512e3)])
  eq((await stepW(h3, () => h3.prompt('p2'), 's')).at(-1), undefined)
  deq(await stepW(h3, () => h3.prompt('p3'), 's'), [1e6, 1e6])
})

test('SQLite compaction reader handles idx DESC, WAL, cursors, estimatedTokens, and symlink escapes', async (t) => {
  const home = await tmpDir(t, 'agy-sql-r-')
  const [br, cd, eBr] = ['a/brain', 'a/conversations', 'e/brain'].map((p) =>
    join(home, p),
  )
  await Promise.all([br, cd, eBr].map((d) => mkdir(d, { recursive: true })))
  const chkW = async (id: string, g: GR, exp: unknown) => {
    wrDb(cd, id, { gen: g })
    deq(await readWin(br, id), exp)
  }

  const big = Buffer.concat([encF(99, Buffer.alloc(40e3, 0x41)), encMax(512e3)])
  const g0: GR = [
    gR(0, 1e6),
    { idx: 1, data: big },
    { idx: 2, data: encF(1, encF(2, 1)) },
    { idx: 3, data: encF(1, encF(2, 2)) },
  ]
  await chkW(uid('80'), g0, wE(3, 512e3))
  await writeFile(join(cd, `${uid('89')}.db`), 'bad')
  deq(
    [await readWin(br, uid('8a')), await readWin(br, uid('89'))],
    [wE(-1), wE(-1)],
  )
  await chkW(
    uid('81'),
    [gR(0, 1e6, 5e3), gR(1, 512e3, 18500)],
    wE(1, 512e3, 18500),
  )
  await chkW(uid('82'), [gR(0, 1e6, 9e3), gR(1, 512e3, 0)], wE(1, 512e3))
  await chkW(
    uid('83'),
    [gR(0, 512e3, 1e4), gR(1, undefined, 22e3)],
    wE(1, 512e3, 22e3),
  )
  deq(await readWin(br, uid('83'), 0), wE(1, undefined, 22e3))

  let opens = 0
  const openDb = (p: string) => (
    opens++,
    new DatabaseSync(p, { readOnly: true, timeout: 50 })
  )
  const wal = new DatabaseSync(join(cd, `${uid('84')}.db`))
  t.after(() => wal.close())
  wal.exec(
    'PRAGMA journal_mode=WAL; CREATE TABLE gen_metadata(idx INTEGER PRIMARY KEY, data BLOB)',
  )
  const ins = wal.prepare('INSERT INTO gen_metadata (idx, data) VALUES (?, ?)')
  ins.run(0, encCtx({ maxTokens: 512e3, estimatedTokens: 1e4 }))
  const w0 = wE(0, 512e3, 1e4)
  deq(await readWin(br, uid('84'), -1, { openDb }), w0)
  eq(opens, 1)
  deq(await readWin(br, uid('84'), 0, { openDb }), wE(0))
  deq(await readWin(br, uid('84'), -1, { openDb }), w0)
  ins.run(1, encCtx({ maxTokens: 256e3, estimatedTokens: 33e3 }))
  deq(await readWin(br, uid('84'), 0, { openDb }), wE(1, 256e3, 33e3))

  const out = join(home, 'out.db')
  await writeFile(out, 'out')
  await chkSym(br, cd, out, uid('85'), '')
  await chkSym(br, cd, out, uid('86'), '-wal')
  await chkSym(br, cd, out, uid('87'), '-shm')
  await symlink(home, join(home, 'e/conversations'))
  await assert.rejects(readWin(eBr, uid('8a')), { name: 'BrainEscapeError' })
})

test('native capacity isolation, snapshot-only cancel billing, and late/no-LF restore boundaries', async (t) => {
  let step = 0
  const wrS = (sid: string, l: string) =>
    app(h.brainRoot, sid, [usr((step += 10), l), pT(step + 1, 70207, 256)])
  const canS: PFn = async (p) => (await wrS(p.sessionId, 'cancel'), CAN)
  const natS: PFn = async (p, rt) => (
    await wrS(p.sessionId, 'native'),
    await uUp(rt, p.sessionId, 1234, 128e3),
    END
  )
  const h = await mk(t, seqP([natS, canS, canS, canS]))
  await h.open()
  await h.prompt('p1')
  await h.prompt('p2')
  eq(uV(h)[1], 128e3)
  await h.configure({ model: 'gpt-oss-120b-medium' })
  await h.prompt('p3')
  eq(uV(h)[1], undefined)
  await h.configure({ model: 'test' })
  await h.prompt('p4')
  eq(uV(h)[1], 128e3)

  const b1 = [
    usr(10, 's'),
    pT(11, 100, 10, 'F'),
    sys(12, 'bg', 'r'),
    pT(13, 40, 4, 'W'),
  ]
  const h2 = await mk(
    t,
    seqP([
      async (p) => (
        await wr(h2.brainRoot, p.sessionId, b1),
        { ...END, usage: bill(100, 10) }
      ),
      appP(
        () => h2,
        () => [usr(20, 's'), pT(21, 20, 2)],
        CAN,
      ),
      async () => ({ ...CAN, usage: bill(100, 10) }),
    ]),
  )
  await h2.open()
  await h2.prompt('p1')
  deq(uV(h2).slice(2), [140, 14])
  await h2.prompt('p2')
  deq([uV(h2)[0], uV(h2)[2]], [22, 140])
  await h2.prompt('p3')
  deq(uV(h2).slice(2), [100, 10])

  const cg = (r: string, id: string, i: number, o: number) =>
    wr(r, id, [pT(1, i, o), gen(2, undefined, 'CANCELED')])
  const chkSnap = async (t1: SnapFn, aft: SnapFn, e1: number, eR: number) => {
    const p1: PFn = async (p) => (await t1(hs.brainRoot, p.sessionId), CAN)
    const hs = await mk(t, seqP([p1, async () => CAN]))
    const { nativeId, opened } = await hs.open()
    await hs.prompt('p1')
    eq(uV(hs)[0], e1)
    await aft(hs.brainRoot, nativeId)
    const n = hs.eventsOf('session.usage').length
    await hs.prompt('p2')
    eq(hs.eventsOf('session.usage').length, n)
    await hs.closeSession('s')
    await hs.open({
      sessionId: 'r',
      requestId: 'r',
      persistence: opened!.persistence,
    })
    deq([uV(hs, 'r')[0], uV(hs, 'r')[2]], [eR, undefined])
  }
  await chkSnap(
    (r, id) => cg(r, id, 70, 3),
    (r, id) => cg(r, id, 700, 30),
    73,
    730,
  )
  const partial = JSON.stringify(pT(2, 70207, 256))
  const th: SnapFn = async (r, id) => {
    await wr(r, id, [usr(1, '')], { partial })
    throw new Error('RPC fail')
  }
  await chkSnap(th, async () => {}, 70463, 70463)
})

test('SQLite estimated_tokens_used fallback and mid-turn usage_update caching/refresh work across turns and restore', async (t) => {
  let step = 0
  const pA = appP(
    () => h,
    () => [usr((step += 10), 'e'), pln(step + 1, 'No')],
    { ...END, usage: BIG },
  )
  const pC = appP(
    () => h,
    () => [usr((step += 10), 'c'), pT(step + 1, 70207, 256)],
    CAN,
  )
  const h = await mk(
    t,
    seqP([
      pA,
      async () => CAN,
      async () => CAN,
      stT(15e3, 1_048_576, false),
      pC,
    ]),
  )
  const { nativeId } = await h.open()
  db(h, nativeId, [gR(0, 512e3, 18500)])
  await h.prompt('p1')
  deq(uV(h).slice(0, 3), [18500, 512e3, 600e3])
  const n1 = h.eventsOf('session.usage').length
  await h.prompt('p2')
  eq(h.eventsOf('session.usage').length, n1)
  db(h, nativeId, [gR(1, 512e3, 24e3)])
  await h.prompt('p3')
  deq([uV(h)[0], uV(h)[2]], [24e3, 600e3])
  db(h, nativeId, [gR(2, 512e3, 99999)])
  await h.prompt('p4')
  eq(uV(h)[0], 15e3)
  db(h, nativeId, [gR(3, 512e3, 88888)])
  await h.prompt('p5')
  eq(uV(h)[0], 70463)

  db(h, uid('89'), [gR(0, 256e3, 31400)])
  await openP(h, 'r-est', uid('89'))
  deq(uV(h, 'r-est').slice(0, 3), [31400, 256e3, undefined])
  await wr(h.brainRoot, uid('90'), [pT(1, 70, 3)])
  db(h, uid('90'), [gR(0, 256e3, 99999)])
  await openP(h, 'r-tx', uid('90'))
  deq(uV(h, 'r-tx').slice(0, 2), [73, 256e3])

  const wRows = [
    usr(1, 'r'),
    pln(2, 'w'),
    sys(3, uid('55'), 'd'),
    pln(4, 'reply'),
  ]
  const h1 = await mk(t, async (p, rt) => {
    db(h1, p.sessionId, [gR(0, 512e3, 88e3)])
    await uUp(rt, p.sessionId, 40e3, 1e6)
    await wr(h1.brainRoot, p.sessionId, wRows)
    return END
  })
  await h1.open()
  await h1.prompt('go')
  deq(uV(h1).slice(0, 2), [88e3, 512e3])

  const rId = uid('dd')
  const seen: Array<number | undefined> = []
  const cfg = () => defCfg({ models: [['model-a', 'Model A']] })
  const h2 = await mk(
    t,
    async (p, rt) => {
      await uUp(rt, p.sessionId, 12e3, 1_048_576)
      seen.push(uV(h2)[1])
      db(h2, rId, [gR(1, 512e3)])
      await uUp(rt, p.sessionId, 25e3, 1_048_576)
      seen.push(uV(h2)[1])
      return END
    },
    { resume: true, configOptions: cfg },
  )
  await wr(h2.brainRoot, rId, [pT(1, 100, 10)])
  db(h2, rId, [gR(0, 200e3)])
  await openP(h2, 's', rId, 'model-a')
  eq(uV(h2)[1], 200e3)
  await h2.prompt('go')
  deq(seen, [200e3, 512e3])
  deq(uV(h2).slice(0, 2), [25e3, 512e3])
})
