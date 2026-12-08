import { record, text, type Rec } from './common.ts'

export interface NormalizedQuestion {
  id: string
  header: string
  question: string
  options: { id: string; label: string; description?: string }[]
  multiSelect: boolean
  allowOther: boolean
}
type Qs = readonly NormalizedQuestion[]
type QRes = { behavior: 'allow' | 'deny'; updatedInput?: Rec }
const opt = (id: string, label?: string, desc?: unknown) => ({
  id,
  label: label ?? id,
  ...(text(desc) ? { description: text(desc) } : {}),
})
const answerFor = (r: QRes, h: string) =>
  text(record(record(r.updatedInput).answers)[h])

/** Parse agy's `elicitation/create` requestedSchema into normalized Paseo questions. */
export function normalizeElicitationQuestions(p: Rec): NormalizedQuestion[] {
  const props = record(record(p.requestedSchema).properties)
  const keys = Object.keys(props)
  if (!keys.length) return normalizeAskQuestionInput({ question: p.message })
  const ids = new Set(keys.map((k) => k.replace(/_other$/, '')))
  ids.delete('')
  return [...ids].map((id, i) => {
    const prop = record(props[id])
    const other = record(props[`${id}_other`])
    const multiSelect = prop.type === 'array'
    const tgt = multiSelect ? record(prop.items) : prop
    const raw = multiSelect
      ? (tgt.anyOf ?? tgt.oneOf)
      : (prop.oneOf ?? prop.anyOf)
    const options = Array.isArray(raw)
      ? raw.map((x, j) => {
          const r = record(x)
          return opt(String(r.const ?? j), text(r.title), r.description)
        })
      : Array.isArray(tgt.enum)
        ? tgt.enum.flatMap((e) => (e == null ? [] : [opt(String(e))]))
        : []
    const header = `Question ${i + 1}`
    const ot = text(other.title)
    const question =
      text(prop.title) ??
      text(prop.description) ??
      (ot !== 'Other' ? ot : undefined) ??
      text(other.description)?.replace(
        /^Optional free-form answer to:\s*/i,
        '',
      ) ??
      header
    return {
      id,
      header,
      question,
      options,
      multiSelect,
      allowOther: `${id}_other` in props,
    }
  })
}
/** Parse raw `ask_question` tool arguments into normalized Paseo questions. */
export function normalizeAskQuestionInput(raw: Rec): NormalizedQuestion[] {
  const items = Array.isArray(raw.questions)
    ? raw.questions
    : text(raw.question)
      ? [raw]
      : []
  const used = new Set<string>()
  return items.flatMap((item, i) => {
    if (!item || typeof item !== 'object') return []
    const q = record(item)
    const base = text(q.header) ?? `Question ${i + 1}`
    const header = used.has(base) ? `${base} (${i + 1})` : base
    used.add(header)
    const options = (Array.isArray(q.options) ? q.options : []).flatMap(
      (o, j) => {
        const r = record(o)
        const lbl =
          typeof o === 'string' ? text(o) : (text(r.label) ?? text(r.title))
        return lbl ? [opt(String(j), lbl, r.description)] : []
      },
    )
    return [
      {
        id: text(q.id) ?? `q${i + 1}`,
        header,
        question: text(q.question) ?? header,
        options,
        multiSelect: Boolean(q.is_multi_select ?? q.multiSelect),
        allowOther: q.allowOther !== false,
      },
    ]
  })
}
export const toQuestionPermissionInput = (qs: Qs) => ({
  questions: qs.map(({ id: _, options, ...r }) => ({
    ...r,
    options: options.map(({ id: _i, ...o }) => o),
  })),
})
export function buildElicitationResponse(qs: Qs, res: QRes) {
  if (res.behavior === 'deny') return { action: 'decline' as const }
  const content: Rec = {}
  for (const q of qs) {
    const ans = answerFor(res, q.header)
    if (!ans) continue
    const byLbl = (l: string) => q.options.find((o) => o.label === l)
    if (!q.multiSelect) {
      const o = byLbl(ans)
      content[o ? q.id : q.allowOther ? `${q.id}_other` : q.id] = o ? o.id : ans
      continue
    }
    const cands = [
      ...new Set(q.options.map((o) => o.label.trim()).filter(Boolean)),
    ].sort((a, b) => b.length - a.length)
    const [ids, cust]: [string[], string[]] = [[], []]
    for (let rem = ans; rem;) {
      const hit = cands.find((c) => rem === c || rem.startsWith(`${c}, `))
      const i = hit ? hit.length : rem.indexOf(', ')
      const tok = (i < 0 ? rem : rem.slice(0, i)).trim()
      if (hit) {
        const o = byLbl(hit)
        if (o) ids.push(o.id)
      } else if (tok) cust.push(tok)
      rem = i < 0 ? '' : rem.slice(i + 2).trimStart()
    }
    if (ids.length) content[q.id] = ids
    if (cust.length && q.allowOther) content[`${q.id}_other`] = cust.join(', ')
  }
  return { action: 'accept' as const, content }
}
export const formatQuestionAnswersText = (qs: Qs, res: QRes) =>
  res.behavior === 'deny'
    ? 'Declined'
    : qs
        .flatMap((q) => {
          const a = answerFor(res, q.header)
          return a ? [qs.length === 1 ? a : `${q.question}\nAnswer: ${a}`] : []
        })
        .join('\n\n')
const qKey = (q: NormalizedQuestion) =>
  JSON.stringify([
    q.question.trim(),
    q.multiSelect,
    q.options.map((o) => o.label.trim()),
  ])
export const sameNormalizedQuestions = (a: Qs, b: Qs) =>
  a.length > 0 &&
  a.length === b.length &&
  a.every((q, i) => qKey(q) === qKey(b[i]))
