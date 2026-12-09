import { test } from 'node:test'
import assert from 'node:assert/strict'
import { readdirSync, readFileSync } from 'node:fs'
import { dirname, relative, resolve, sep } from 'node:path'
import { fileURLToPath } from 'node:url'
import type { PluginServerContext } from '@getpaseo/plugin/server'
import type { ProviderRegistration } from '@getpaseo/plugin/server/provider'
import type { UsageSourceRegistration } from '@getpaseo/plugin/server/usage'
import contribute from '../index.server.ts'
import { PACKAGE_VERSION } from '../server/common.ts'

function createRecordingServerContext() {
  const rec: {
    usage?: UsageSourceRegistration
    provider?: ProviderRegistration
  } = {}
  const fail = (name: string) => () => {
    throw new Error(`Unexpected PluginServerContext.${name} call`)
  }
  const base = {
    registerUsageSource: (s: UsageSourceRegistration) => void (rec.usage = s),
    registerProvider: (r: ProviderRegistration) => void (rec.provider = r),
    notifications: { send: fail('notifications.send') },
  }
  const server = new Proxy(base, {
    get: (t, p) => (p in t ? t[p as keyof typeof t] : fail(String(p))),
  }) as unknown as PluginServerContext
  return { server, rec }
}

function findEscapingRuntimeImports(root: string): string[] {
  const ok = ['server', 'client', 'shared'].map((d) => resolve(root, d))
  const srv = readdirSync(resolve(root, 'server'))
    .filter((f) => f.endsWith('.ts'))
    .map((f) => resolve(root, 'server', f))
  const re = /\b(?:import|export)\s+(?:[^'"]*?\s+from\s+)?['"](\.[^'"]+)['"]/g
  return [resolve(root, 'index.server.ts'), ...srv].flatMap((f) =>
    [...readFileSync(f, 'utf8').matchAll(re)]
      .filter((m) => {
        const tgt = resolve(dirname(f), m[1])
        return !ok.some((a) => tgt === a || tgt.startsWith(a + sep))
      })
      .map((m) => `${relative(root, f)} -> ${m[1]}`),
  )
}

test('contribute registers provider and usage source', () => {
  const { server, rec } = createRecordingServerContext()
  const cleanup = contribute(server)
  assert.equal(typeof cleanup, 'function')
  cleanup()

  assert.deepEqual(
    [rec.usage?.id, rec.usage?.label, rec.usage?.icon],
    ['agy', 'Antigravity', 'icon.svg'],
  )
  assert.equal(typeof rec.usage?.discover, 'function')
  assert.equal(typeof rec.usage?.fetch, 'function')

  assert.deepEqual(
    [rec.provider?.id, rec.provider?.label, rec.provider?.catalogRefresh],
    ['agy', 'Antigravity (ACP)', 'on_demand'],
  )
  assert.ok(rec.provider?.docsUrl)
  assert.equal(typeof rec.provider?.installation?.inspect, 'function')
})

test('PACKAGE_VERSION matches package.json and server imports respect Paseo runtime boundaries', () => {
  const root = resolve(dirname(fileURLToPath(import.meta.url)), '..')
  const pkg = JSON.parse(readFileSync(resolve(root, 'package.json'), 'utf8'))
  assert.equal(PACKAGE_VERSION, pkg.version)
  assert.deepEqual(findEscapingRuntimeImports(root), [])
})
