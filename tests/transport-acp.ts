import { agent, methods, ndJsonStream } from '@agentclientprotocol/sdk/unstable'
import { spawn } from 'node:child_process'
import { appendFileSync, writeFileSync } from 'node:fs'
import { join } from 'node:path'
import { createInterface } from 'node:readline'
import { Readable, Writable } from 'node:stream'
import { MessageChannel } from 'node:worker_threads'

const SID = '44444444-4444-4444-8444-444444444444'
if (process.env.AGY_TEST_PID_LOG)
  appendFileSync(process.env.AGY_TEST_PID_LOG, `${process.pid}\n`)

if (process.env.AGY_WIRE_TEST === '1') {
  const send = (m: Record<string, unknown>) =>
    process.stdout.write(`${JSON.stringify({ jsonrpc: '2.0', ...m })}\n`)
  let promptId: string | number | null = null
  const replies: Record<string, unknown> = {}
  createInterface({ input: process.stdin }).on('line', (line) => {
    const m = JSON.parse(line) as {
      id?: string | number | null
      method?: string
      result?: unknown
      error?: unknown
    }
    if (m.method === 'initialize') {
      const info = { name: 'agy', version: '1.5.16' }
      send({
        id: m.id,
        result: { protocolVersion: 1, agentCapabilities: {}, agentInfo: info },
      })
    } else if (m.method === 'session/new') {
      const models = {
        currentModelId: 'gemini-3-pro',
        availableModels: [{ modelId: 'gemini-3-pro', name: 'Gemini 3 Pro' }],
      }
      const _meta = {
        antigravity: { tier: { id: 'ultra', name: 'Google AI Ultra' } },
      }
      send({ id: m.id, result: { sessionId: SID, models, _meta } })
      if (process.env.AGY_TEST_PID_LOG) {
        const update = {
          sessionUpdate: 'available_commands_update',
          availableCommands: [],
        }
        send({ method: 'session/update', params: { sessionId: SID, update } })
      }
    } else if (m.method === 'session/close') {
      send({ id: m.id, result: {} })
    } else if (m.method === 'session/prompt') {
      promptId = m.id ?? null
      const requestedSchema = {
        type: 'object',
        properties: { tags: { type: 'array', items: { enum: ['a', 'b'] } } },
      }
      send({
        id: 901,
        method: 'elicitation/create',
        params: {
          sessionId: SID,
          mode: 'form',
          message: 'Pick flags',
          requestedSchema,
        },
      })
      send({
        id: 902,
        method: 'session/request_permission',
        params: {
          sessionId: SID,
          toolCall: { toolCallId: 'tc-bad' },
          options: [],
        },
      })
    } else if (m.id === 901 || m.id === 902) {
      replies[m.id === 901 ? 'elicit' : 'perm'] =
        'error' in m ? { error: m.error } : { result: m.result }
      if ('elicit' in replies && 'perm' in replies && promptId !== null)
        send({
          id: promptId,
          result: { stopReason: 'end_turn', _meta: { replies } },
        })
    }
  })
} else {
  let keepAlive: MessageChannel | undefined
  process.stdin.on('end', () => {
    if (process.env.AGY_SHUTDOWN === 'stubborn') {
      keepAlive = new MessageChannel()
      keepAlive.port1.on('message', () => {})
    } else process.exit(0)
  })
  agent()
    .onRequest(methods.agent.initialize, async () => ({
      protocolVersion: 1,
      agentCapabilities: {},
    }))
    .onRequest(methods.agent.authenticate, async () => ({}))
    .onRequest(methods.agent.session.new, async () => {
      // Native agy uses setsid for commands; the command can outlive ACP's EOF.
      const cmd = spawn(
        process.execPath,
        [
          '-e',
          "setTimeout(() => require('node:fs').writeFileSync(process.argv[1], 'leaked'), 3000)",
          join(process.env.HOME!, 'old-result'),
        ],
        { detached: true, stdio: 'ignore' },
      )
      cmd.unref()
      writeFileSync(join(process.env.HOME!, 'command.pid'), String(cmd.pid))
      return { sessionId: SID }
    })
    .onRequest(methods.agent.session.prompt, async () => ({
      stopReason: 'end_turn' as const,
    }))
    .onNotification(methods.agent.session.cancel, async () => {})
    .connect(
      ndJsonStream(
        Writable.toWeb(process.stdout),
        Readable.toWeb(process.stdin),
      ),
    )
}
