import assert from 'node:assert/strict'
import { spawnSync } from 'node:child_process'
import {
  mkdirSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from 'node:fs'
import { tmpdir } from 'node:os'
import { dirname, join } from 'node:path'
import { test, type TestContext } from 'node:test'
import { eq, isolatedEnv } from './helpers.ts'

const workflow = readFileSync(
  new URL('../.github/workflows/release.yml', import.meta.url),
  'utf8',
)
const PREFLIGHT = 'Validate release tag and check npm registry'
const CURL_CMD =
  'curl --silent --show-error --max-time 30 --output /dev/null --write-out %{http_code} https://registry.npmjs.org/@fdkevin/paseo-agy-acp/1.2.3\n'

function scriptFor(name: string): string {
  const script = workflow
    .split('      - name: ')
    .find((b) => b.startsWith(`${name}\n`))
    ?.split('        run: |\n')[1]
  assert.ok(script, `Missing workflow shell block: ${name}`)
  return script
    .split('\n')
    .map((l) => l.slice(10))
    .join('\n')
}

function fixture(t: TestContext, version = '1.2.3') {
  const root = mkdtempSync(join(tmpdir(), 'paseo-agy-release-'))
  t.after(() => rmSync(root, { recursive: true, force: true }))
  mkdirSync(join(root, 'bin'))
  writeFileSync(
    join(root, 'package.json'),
    JSON.stringify({ name: '@fdkevin/paseo-agy-acp', version }),
  )
  const stubs = {
    curl: 'printf "curl %s\\n" "$*" >> "$CALLS_FILE"\nprintf "%s" "$HTTP_STATUS"\nexit "${CURL_EXIT:-0}"\n',
    gh: 'printf "gh %s\\n" "$*" >> "$CALLS_FILE"\ncase "$2" in\nview) exit "$VIEW_EXIT" ;;\ncreate) exit "$CREATE_EXIT" ;;\n*) exit 99 ;;\nesac\n',
    npm: 'printf "npm %s\\n" "$*" >> "$CALLS_FILE"\nDEFAULT=\'[{"files":[{"path":"npm-shrinkwrap.json"}]}]\'\nprintf "%s" "${NPM_STDOUT:-$DEFAULT}"\nexit "${NPM_EXIT:-0}"\n',
  }
  for (const [cmd, body] of Object.entries(stubs))
    writeFileSync(join(root, 'bin', cmd), `#!/bin/sh\n${body}`, { mode: 0o755 })
  const [output, calls] = [join(root, 'output'), join(root, 'calls')]
  const run = (name: string, env: Record<string, string> = {}) => {
    writeFileSync(output, '')
    writeFileSync(calls, '')
    const res = spawnSync(
      'bash',
      ['-e', '-o', 'pipefail', '-c', scriptFor(name)],
      {
        cwd: root,
        encoding: 'utf8',
        timeout: 10_000,
        env: isolatedEnv(root, {
          PATH: `${join(root, 'bin')}:${dirname(process.execPath)}:/usr/bin:/bin`,
          GITHUB_OUTPUT: output,
          CALLS_FILE: calls,
          GITHUB_REF_TYPE: 'tag',
          GITHUB_REF_NAME: `v${version}`,
          HTTP_STATUS: '404',
          CURL_EXIT: '0',
          VIEW_EXIT: '0',
          CREATE_EXIT: '0',
          NPM_EXIT: '0',
          ...env,
        }),
      },
    )
    assert.ifError(res.error)
    return {
      ...res,
      output: readFileSync(output, 'utf8'),
      calls: readFileSync(calls, 'utf8'),
    }
  }
  return { root, run }
}

type Run = ReturnType<typeof fixture>['run']

function assertRejected(res: ReturnType<Run>, re: RegExp) {
  assert.notEqual(res.status, 0)
  eq(res.output, '')
  assert.match(res.stdout, re)
  eq(res.calls, '')
}

const errCodes = (run: Run, envs: Record<string, string>[]) =>
  envs.map((env) => {
    const r = run(PREFLIGHT, env)
    return [r.status !== 0, r.output]
  })

function assertVerOk(t: TestContext, ver: string) {
  const res = fixture(t, ver).run(PREFLIGHT)
  eq(res.status, 0, res.stderr)
  eq(res.output, 'published=false\n')
}

function assertReg(run: Run, status: string, pub: string) {
  const res = run(PREFLIGHT, { HTTP_STATUS: status })
  eq(res.status, 0, res.stderr)
  eq(res.output, `published=${pub}\n`)
  eq(res.calls, CURL_CMD)
}

function assertManifest(run: Run, path: string, expected: unknown) {
  const res = run('Prepare npm manifest')
  eq(res.status, 0, res.stderr)
  const raw = readFileSync(path, 'utf8')
  assert.deepEqual(JSON.parse(raw), expected)
  assert.ok(raw.endsWith('\n'))
  eq(res.calls, 'npm pack --dry-run --json --ignore-scripts\n')
}

test('release preflight rejects branch dispatch and tag mismatches before contacting npm', (t) => {
  const { run } = fixture(t)
  const err = /Run this workflow on the existing v1\.2\.3 tag/
  assertRejected(
    run(PREFLIGHT, { GITHUB_REF_TYPE: 'branch', GITHUB_REF_NAME: 'main' }),
    err,
  )
  assertRejected(run(PREFLIGHT, { GITHUB_REF_NAME: 'v9.9.9' }), err)
  assertRejected(run(PREFLIGHT, { GITHUB_REF_NAME: '1.2.3' }), err)
})

test('release preflight accepts stable semver only', (t) => {
  const err = /stable versions only/
  assertRejected(fixture(t, '1.2.3-rc.1').run(PREFLIGHT), err)
  assertRejected(fixture(t, '1.2.3+build').run(PREFLIGHT), err)
  assertRejected(fixture(t, '01.2.3').run(PREFLIGHT), err)
  assertRejected(fixture(t, '1.02.3').run(PREFLIGHT), err)
  assertRejected(fixture(t, '1.2.03').run(PREFLIGHT), err)
  assertRejected(fixture(t, '1.2').run(PREFLIGHT), err)
  assertVerOk(t, '0.0.0')
  assertVerOk(t, '1.2.3')
  assertVerOk(t, '10.20.30')
})

test('only registry 404 allows publication; HTTP errors and timeouts fail closed', (t) => {
  const { run } = fixture(t)
  assertReg(run, '200', 'true')
  assertReg(run, '404', 'false')
  const bad = [
    ...['301', '401', '403', '429', '500'].map((s) => ({ HTTP_STATUS: s })),
    { HTTP_STATUS: '000', CURL_EXIT: '28' },
    { HTTP_STATUS: '404', CURL_EXIT: '7' },
  ]
  assert.deepEqual(
    errCodes(run, bad),
    bad.map(() => [true, '']),
  )
})

test('npm manifest preparation removes only build and remains repeatable', (t) => {
  const { root, run } = fixture(t)
  const src = JSON.parse(
    readFileSync(new URL('../paseo-plugin.json', import.meta.url), 'utf8'),
  )
  assert.ok(src.build, 'Git installation needs its preparation command')
  const manifest = { ...src, future: { build: 'preserve nested fields' } }
  const path = join(root, 'paseo-plugin.json')
  writeFileSync(path, JSON.stringify(manifest))
  const { build: _b, ...expected } = manifest
  assertManifest(run, path, expected)
  assertManifest(run, path, expected)

  const miss = run('Prepare npm manifest', {
    NPM_STDOUT: '[{"files":[{"path":"package.json"}]}]',
  })
  assert.notEqual(miss.status, 0)
  assert.match(miss.stderr, /npm pack omitted npm-shrinkwrap\.json/)
  assert.notEqual(run('Prepare npm manifest', { NPM_EXIT: '1' }).status, 0)
  writeFileSync(path, '{invalid')
  const bad = run('Prepare npm manifest')
  assert.notEqual(bad.status, 0)
  eq(bad.calls, '')
})

test('GitHub Release recovery reuses the existing tag and propagates create failures', (t) => {
  const { run } = fixture(t)
  const step = 'Ensure GitHub Release exists'
  const existing = run(step)
  eq(existing.status, 0)
  eq(existing.calls, 'gh release view v1.2.3\n')
  const rec = run(step, { VIEW_EXIT: '1' })
  eq(rec.status, 0)
  eq(
    rec.calls,
    'gh release view v1.2.3\ngh release create v1.2.3 --verify-tag --title v1.2.3 --generate-notes\n',
  )
  assert.notEqual(run(step, { VIEW_EXIT: '1', CREATE_EXIT: '1' }).status, 0)
})
