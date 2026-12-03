import { test } from 'node:test'
import assert from 'node:assert/strict'
import {
  hasPositivePromptUsage,
  Timeline,
  toolDetail,
  configState,
  currentModelId,
  currentNativeMode,
  contextUsage,
  promptUsage,
  promptContent,
} from '../server/mapping.ts'

test('stream snapshots retain identity and split across tools/turns', () => {
  const t = new Timeline('s')
  const first = t.update({
    sessionUpdate: 'agent_message_chunk',
    content: { type: 'text', text: 'a' },
  })
  const second = t.update({
    sessionUpdate: 'agent_message_chunk',
    content: { type: 'text', text: 'b' },
  })
  assert.equal(first?.id, second?.id)
  assert.ok(second?.type === 'assistant_message' && second.text === 'ab')
  t.boundary()
  assert.notEqual(
    t.update({
      sessionUpdate: 'agent_message_chunk',
      content: { type: 'text', text: 'c' },
    })?.id,
    first?.id,
  )
})

test('subagent and diff details, grouped model choices', () => {
  const id = 'b3bbd901-0d20-4a21-aa53-99f4072fb378'
  assert.deepEqual(
    toolDetail({
      title: 'invoke_subagent',
      rawInput: { Role: 'review' },
      rawOutput: `Created: {"conversationId": "${id}"}`,
    }),
    {
      type: 'sub_agent',
      subAgentType: 'review',
      description: undefined,
      childSessionId: id,
      log: `Created: {"conversationId": "${id}"}`,
    },
  )
  assert.equal(
    toolDetail({
      content: [{ type: 'diff', path: '/test', oldText: 'a', newText: 'b' }],
    }).type,
    'edit',
  )
  assert.equal(
    configState({
      configOptions: [
        {
          id: 'model',
          name: 'Model',
          type: 'select',
          currentValue: 'm',
          options: [
            { group: 'g', name: 'G', options: [{ name: 'M', value: 'm' }] },
          ],
        },
      ],
    }).models[0]?.id,
    'm',
  )
})

function expectTerminalized(
  status: 'completed' | 'canceled' | 'failed',
  expectedError: string | null,
) {
  const timeline = new Timeline('s')
  timeline.update({
    sessionUpdate: 'tool_call',
    toolCallId: 'pending',
    title: 'run_command',
    status: 'in_progress',
    rawInput: { CommandLine: 'echo test' },
  })
  const items = timeline.terminalize(status, 'crashed')
  assert.equal(items.length, 1)
  assert.ok(items[0].type === 'tool_call')
  assert.equal(items[0].status, status)
  assert.equal(items[0].error, expectedError)
  assert.deepEqual(timeline.terminalize(status), [])
}

function expectNoThinkingOptions(
  model: ReturnType<typeof configState>['models'][number] | undefined,
) {
  assert.deepEqual(model?.thinkingOptions, [])
  assert.equal(model?.defaultThinkingOptionId, undefined)
}

test('unfinished tools terminalize once on every terminal state', () => {
  expectTerminalized('completed', null)
  expectTerminalized('canceled', null)
  expectTerminalized('failed', 'crashed')
})

test('usage rejects invalid context, ignores foreign currency, and computes lastStep occupancy', () => {
  assert.equal(contextUsage({ size: 0, used: 10 }), undefined)
  assert.deepEqual(contextUsage({ size: 100, used: 0 }), {
    contextWindowUsedTokens: 0,
    contextWindowMaxTokens: 100,
  })
  assert.equal(
    promptUsage(null, {
      lastStep: { inputTokens: 0, outputTokens: 0, cachedReadTokens: 0 },
    }).contextWindowUsedTokens,
    undefined,
  )
  assert.equal(contextUsage({ size: 100, used: -1 }), undefined)
  assert.equal(contextUsage({ size: Infinity, used: 1 }), undefined)
  assert.deepEqual(
    contextUsage({ size: 100, used: 10, cost: { amount: 3, currency: 'EUR' } }),
    { contextWindowUsedTokens: 10, contextWindowMaxTokens: 100 },
  )
  assert.deepEqual(
    promptUsage({
      totalTokens: 6,
      inputTokens: 4,
      outputTokens: 2,
      cachedReadTokens: 3,
    }),
    {
      inputTokens: 4,
      outputTokens: 2,
      cachedInputTokens: 3,
    },
  )
  const usage = {
    inputTokens: 120,
    cachedReadTokens: 40,
    cachedWriteTokens: 20,
    outputTokens: 9,
    totalTokens: 189,
  }
  assert.deepEqual(
    promptUsage(usage, {
      lastStep: { inputTokens: 40, cachedReadTokens: 20, outputTokens: 9 },
    }),
    {
      inputTokens: 120,
      outputTokens: 9,
      cachedInputTokens: 40,
      contextWindowUsedTokens: 69,
    },
  )
  assert.deepEqual(promptUsage(usage, { preserveContext: true }), {
    inputTokens: 120,
    outputTokens: 9,
    cachedInputTokens: 40,
  })
  assert.equal(
    promptUsage({ inputTokens: -1, outputTokens: NaN, totalTokens: 30 })
      .contextWindowUsedTokens,
    undefined,
  )
  assert.equal(promptUsage(usage).contextWindowUsedTokens, undefined)
  assert.equal(
    promptUsage(usage, {
      lastStep: {
        inputTokens: 40,
        cachedReadTokens: 20,
        cachedWriteTokens: 5,
        outputTokens: 9,
      },
    }).contextWindowUsedTokens,
    74,
    'a step-level cache write counts, the cumulative ACP one never does',
  )
  assert.deepEqual(
    promptUsage(null, {
      lastStep: {
        inputTokens: 7,
        cachedReadTokens: 3,
        cachedWriteTokens: 2,
        outputTokens: 1,
      },
    }),
    {
      inputTokens: 7,
      outputTokens: 1,
      cachedInputTokens: 3,
      contextWindowUsedTokens: 13,
    },
  )
  assert.deepEqual(promptUsage(null), {})
  assert.deepEqual(
    promptUsage(
      { totalTokens: 60, inputTokens: 50, outputTokens: 10 },
      {
        wakeup: { inputTokens: 10, outputTokens: 2, cachedReadTokens: 0 },
        lastStep: { inputTokens: 60, cachedReadTokens: 15, outputTokens: 12 },
      },
    ),
    {
      inputTokens: 60,
      outputTokens: 12,
      cachedInputTokens: 15,
      contextWindowUsedTokens: 87,
    },
    'missing ACP cachedReadTokens falls back to lastStep even when wakeup step defaulted cachedReadTokens to 0',
  )
})

test('model metadata restricts effort variants and hides fixed-effort selectors', () => {
  const state = configState({
    configOptions: [
      {
        type: 'select',
        id: 'model',
        name: 'Model',
        currentValue: 'gpt-oss-120b-medium',
        options: [
          { value: 'gemini', name: 'Gemini', description: 'Model description' },
          { value: 'gpt-oss-120b-medium', name: 'GPT-OSS' },
        ],
      },
      {
        type: 'select',
        id: 'thought_level',
        name: 'Thinking',
        currentValue: 'medium',
        options: ['low', 'medium', 'high'].map((value) => ({
          value,
          name: value,
        })),
      },
    ],
    models: {
      availableModels: [
        { modelId: 'gemini-low' },
        { modelId: 'gemini-high' },
        { modelId: 'gpt-oss-120b-medium' },
      ],
    },
  })
  assert.deepEqual(
    state.models[0].thinkingOptions?.map((o) => o.id),
    ['low', 'high'],
  )
  assert.equal(state.models[0].contextWindowMaxTokens, undefined)
  assert.equal(state.models[0].description, 'Model description')
  assert.equal(state.models[1].contextWindowMaxTokens, undefined)
  assert.deepEqual(state.thinkingOptions, [])
  assert.equal(state.thinkingOption, undefined)
  assert.equal(state.modes.length, 1)
  assert.equal(state.modes[0]?.id, 'full-access')
  assert.equal(state.modes[0]?.colorTier, 'dangerous')
  assert.equal(state.modes[0]?.isUnattended, true)
})

test('attachments preserve file paths, issue context and review comments', () => {
  const file = promptContent({
    type: 'uploaded_file',
    id: 'f',
    fileName: 'file.txt',
    mimeType: 'text/plain',
    size: 3,
    path: '/tmp/file.txt',
  })
  assert.ok(file.type === 'text' && file.text.includes('/tmp/file.txt'))
  const issue = promptContent({
    type: 'github_issue',
    mimeType: 'application/github-issue',
    number: 12,
    title: 'Bug',
    body: 'Details',
    url: 'https://example.com/12',
  })
  assert.ok(
    issue.type === 'text' &&
      issue.text.includes('Details') &&
      issue.text.includes('#12'),
  )
  const review = promptContent({
    type: 'review',
    mimeType: 'application/paseo-review',
    cwd: '/repo',
    mode: 'uncommitted',
    comments: [
      {
        filePath: 'test.ts',
        side: 'new',
        lineNumber: 3,
        body: 'Fix here',
        context: {
          hunkHeader: '@@ -1 +1 @@',
          targetLine: {
            oldLineNumber: null,
            newLineNumber: 3,
            type: 'add',
            content: 'code',
          },
          lines: [],
        },
      },
    ],
  })
  assert.ok(
    review.type === 'text' &&
      review.text.includes('test.ts:3') &&
      review.text.includes('Fix here'),
  )
  const textAttachment = promptContent({
    type: 'text',
    mimeType: 'text/plain',
    title: 'Sprint Notes',
    text: 'Fix login timeout',
    externalResource: {
      provider: 'linear',
      providerLabel: 'Linear',
      resourceType: 'issue',
      id: 'id-1',
      identifier: 'ENG-42',
      title: 'Auth timeout on slow network',
      url: 'https://linear.app/team/issue/ENG-42',
    },
  })
  assert.deepEqual(textAttachment, {
    type: 'text',
    text: [
      'Linear ENG-42: Auth timeout on slow network',
      'Sprint Notes',
      'https://linear.app/team/issue/ENG-42',
      'Fix login timeout',
    ].join('\n'),
  })
  assert.deepEqual(promptContent({ type: 'text', text: 'plain message' }), {
    type: 'text',
    text: 'plain message',
  })
})

test('native PascalCase tools retain paths, content, ranges and recipients', () => {
  assert.deepEqual(
    toolDetail({
      title: 'read_file',
      rawInput: { Path: '/a', StartLine: 3, EndLine: 7 },
    }),
    {
      type: 'read',
      filePath: '/a',
      content: undefined,
      offset: 3,
      limit: 5,
    },
  )
  assert.deepEqual(
    toolDetail({
      title: 'write_file',
      rawInput: { Path: '/a', Content: 'new' },
    }),
    {
      type: 'write',
      filePath: '/a',
      content: 'new',
    },
  )
  assert.deepEqual(
    toolDetail({
      title: 'edit_file',
      rawInput: { Path: '/a', Target: 'old', Replacement: 'new' },
    }),
    {
      type: 'edit',
      filePath: '/a',
      oldString: 'old',
      newString: 'new',
    },
  )
  assert.deepEqual(
    toolDetail({
      title: 'read_url_content',
      rawInput: { Url: 'https://example.com' },
      rawOutput: 'page',
    }),
    {
      type: 'fetch',
      url: 'https://example.com',
      result: 'page',
    },
  )
  const recipient = '22222222-2222-4222-8222-222222222222'
  assert.deepEqual(
    toolDetail({
      title: 'send_message',
      rawInput: { Recipient: recipient, Message: 'Continue' },
    }),
    {
      type: 'sub_agent',
      subAgentType: recipient,
      description: 'Continue',
      childSessionId: recipient,
      log: '',
    },
  )
  const invalid = toolDetail({
    title: 'send_message',
    rawInput: { Recipient: '../outside' },
  })
  assert.ok(
    invalid.type === 'sub_agent' && invalid.childSessionId === undefined,
  )
  const read = toolDetail({
    title: 'view_file',
    rawInput: { AbsolutePath: '/a', ContentOffset: 8 },
  })
  assert.ok(
    read.type === 'read' && read.offset === 8 && read.limit === undefined,
  )
})

test('tool details enrich shell exit codes, clean read gutters, map plan artifacts, multi-chunk edits, search metadata, and plain failed errors', () => {
  assert.deepEqual(
    toolDetail({
      title: 'run_command',
      rawInput: { CommandLine: 'false' },
      rawOutput: 'Command exited with code 2.\n\nCommand output:\nfail',
    }),
    {
      type: 'shell',
      command: 'false',
      cwd: undefined,
      output: 'Command exited with code 2.\n\nCommand output:\nfail',
      exitCode: 2,
    },
  )
  assert.deepEqual(
    toolDetail({
      title: 'read_file',
      rawInput: { Path: '/src/index.ts' },
      rawOutput:
        'Created At: 2026-11-09T10:00:00Z\nCompleted At: 2026-11-09T10:00:01Z\nShowing lines 10-12 of 50\n10: const a = 1\n11: const b = 2\n12: export { a, b }',
    }),
    {
      type: 'read',
      filePath: '/src/index.ts',
      content: 'const a = 1\nconst b = 2\nexport { a, b }',
      offset: 10,
      limit: 3,
    },
  )
  assert.deepEqual(
    toolDetail({
      title: 'write_file',
      rawInput: {
        Path: '/brain/plan.md',
        Content: '# Implementation Plan',
        ArtifactMetadata: {
          Summary: 'Plan',
          UserFacing: true,
          RequestFeedback: true,
        },
      },
    }),
    {
      type: 'plan',
      text: '# Implementation Plan',
    },
  )
  assert.deepEqual(
    toolDetail({
      title: 'multi_replace_file_content',
      rawInput: {
        TargetFile: '/src/app.ts',
        ReplacementChunks: [
          { TargetContent: 'old1', ReplacementContent: 'new1' },
          { TargetContent: 'old2', ReplacementContent: 'new2' },
        ],
      },
    }),
    {
      type: 'edit',
      filePath: '/src/app.ts',
      oldString: 'old1\n...\nold2',
      newString: 'new1\n...\nnew2',
    },
  )
  assert.deepEqual(
    toolDetail({
      title: 'grep_search',
      rawInput: { Query: 'Timeline' },
      rawOutput: 'server/mapping.ts:25',
      locations: [{ path: '/repo/server/mapping.ts' }],
    }),
    {
      type: 'search',
      query: 'Timeline',
      toolName: 'grep',
      filePaths: ['/repo/server/mapping.ts'],
      content: 'server/mapping.ts:25',
    },
  )
  assert.deepEqual(
    toolDetail({
      title: 'find_by_name',
      rawInput: { SearchDirectory: '/repo/server', Pattern: '*.ts' },
      rawOutput: 'server/mapping.ts',
    }),
    {
      type: 'search',
      query: '*.ts',
      toolName: 'glob',
      content: 'server/mapping.ts',
    },
  )
  const timeline = new Timeline('s')
  const failed = timeline.update({
    sessionUpdate: 'tool_call',
    toolCallId: 'err-1',
    title: 'run_command',
    status: 'failed',
    rawInput: { CommandLine: 'bad' },
    rawOutput: 'permission denied',
  })
  assert.ok(failed?.type === 'tool_call')
  assert.equal(failed.error, 'permission denied')

  const failedContent = timeline.update({
    sessionUpdate: 'tool_call',
    toolCallId: 'err-2',
    title: 'run_command',
    status: 'failed',
    rawInput: { CommandLine: 'bad2' },
    content: [
      { type: 'content', content: { type: 'text', text: 'stderr detail' } },
    ],
  })
  assert.ok(failedContent?.type === 'tool_call')
  assert.equal(failedContent.error, 'stderr detail')

  const canceledTool = timeline.update({
    sessionUpdate: 'tool_call_update',
    toolCallId: 'cancel-1',
    title: 'run_command',
    status: 'cancelled' as 'failed',
  })
  assert.ok(canceledTool?.type === 'tool_call')
  assert.equal(canceledTool.status, 'canceled')
  assert.equal(canceledTool.error, null)

  timeline.update({
    sessionUpdate: 'tool_call',
    toolCallId: 'denied-1',
    title: 'run_command',
    status: 'in_progress',
    rawInput: { CommandLine: 'rm -rf /' },
  })
  const [deniedSettled] = timeline.terminalize(
    'completed',
    undefined,
    new Set(['denied-1']),
  )
  assert.ok(deniedSettled?.type === 'tool_call')
  assert.equal(deniedSettled.status, 'canceled')

  const askRunning = timeline.update({
    sessionUpdate: 'tool_call',
    toolCallId: 'ask-1',
    title: 'default_api:ask_question',
    status: 'in_progress',
    rawInput: {
      questions: [
        {
          question: 'Which approach?',
          options: ['Option A', 'Option B'],
          is_multi_select: false,
        },
      ],
    },
  })
  assert.ok(askRunning?.type === 'tool_call')
  assert.equal(askRunning.name, 'ask_question')
  assert.deepEqual(askRunning.detail, {
    type: 'plain_text',
    label: 'ask_question',
    text: 'Which approach?\n  1. Option A\n  2. Option B',
  })
  assert.deepEqual(
    toolDetail({
      title: 'default_api:ask_question',
      rawInput: {
        questions: [
          {
            question: 'Which approach?',
            options: ['Option A', 'Option B'],
          },
        ],
      },
      rawOutput: 'Option A',
    }),
    {
      type: 'plain_text',
      label: 'ask_question',
      text: 'Which approach?\n  1. Option A\n  2. Option B\n\nAnswer:\nOption A',
    },
  )
})

test('timeline maps plan session updates into todo items', () => {
  const t = new Timeline('sess-1')
  const item = t.update({
    sessionUpdate: 'plan',
    entries: [
      { content: 'Step 1: Explore', status: 'completed', priority: 'medium' },
      {
        content: 'Step 2: Implement',
        status: 'in_progress',
        priority: 'medium',
      },
      { content: 'Step 3: Verify', status: 'pending', priority: 'medium' },
    ],
  })
  assert.deepEqual(item, {
    type: 'todo',
    id: 'sess-1:plan',
    items: [
      { text: 'Step 1: Explore', completed: true, status: 'completed' },
      { text: 'Step 2: Implement', completed: false, status: 'in_progress' },
      { text: 'Step 3: Verify', completed: false, status: 'pending' },
    ],
  })
})

test('write_file with kind:edit and diff maps to Write card and denied failed update becomes canceled', () => {
  const t = new Timeline('sess-live')
  const writeItem = t.update({
    sessionUpdate: 'tool_call',
    toolCallId: 'call_write',
    name: 'write_file',
    title: 'File ../../../../tmp/hello.txt',
    kind: 'edit',
    status: 'completed',
    content: [{ type: 'diff', path: '/tmp/hello.txt', newText: 'HELLO\n' }],
    locations: [{ path: '/tmp/hello.txt' }],
    rawInput: { Path: '/tmp/hello.txt', Content: 'HELLO' },
    rawOutput: {},
  } as unknown as Parameters<Timeline['update']>[0])
  assert.ok(writeItem?.type === 'tool_call')
  assert.equal(writeItem.name, 'write_file')
  assert.deepEqual(writeItem.detail, {
    type: 'write',
    filePath: '/tmp/hello.txt',
    content: 'HELLO',
  })

  const denied = new Set(['call_deny'])
  t.update(
    {
      sessionUpdate: 'tool_call',
      toolCallId: 'call_deny',
      title: 'echo LIVE_DENY_99',
      kind: 'execute',
      status: 'in_progress',
      rawInput: { CommandLine: 'echo LIVE_DENY_99' },
    },
    denied,
  )
  const deniedDone = t.update(
    {
      sessionUpdate: 'tool_call_update',
      toolCallId: 'call_deny',
      status: 'failed',
      rawOutput: { output: '' },
    },
    denied,
  )
  assert.ok(deniedDone?.type === 'tool_call')
  assert.equal(deniedDone.status, 'canceled')
  assert.equal(deniedDone.error, null)

  // Late status-less update on a denied tool keeps its canceled status and metadata.
  const deniedLate = t.update(
    {
      sessionUpdate: 'tool_call_update',
      toolCallId: 'call_deny',
      content: [{ type: 'content', content: { type: 'text', text: 'denied' } }],
    },
    denied,
  )
  assert.ok(deniedLate?.type === 'tool_call')
  assert.equal(deniedLate.status, 'canceled')
  assert.equal(deniedLate.detail.type, 'shell')
  assert.equal(t.isRunning(deniedLate.id), false)
})

test('native tool content and raw output take precedence over a recovered Brain result', () => {
  const timeline = new Timeline('s')
  const running = timeline.update({
    sessionUpdate: 'tool_call',
    toolCallId: 'read',
    title: 'read_file',
    status: 'in_progress',
    rawInput: { Path: '/fixture/text' },
    content: [],
  })
  assert.ok(running?.type === 'tool_call')
  const brain = { ...running, status: 'completed' as const, error: null }
  timeline.recoverToolResult(brain, 'Brain result')
  const statusOnly = timeline.update({
    sessionUpdate: 'tool_call_update',
    toolCallId: 'read',
    status: 'completed',
  })
  assert.match(JSON.stringify(statusOnly), /Brain result/)
  const contentOnly = timeline.update({
    sessionUpdate: 'tool_call_update',
    toolCallId: 'read',
    content: [
      { type: 'content', content: { type: 'text', text: 'Native content' } },
    ],
  })
  assert.match(JSON.stringify(contentOnly), /Native content/)
  assert.doesNotMatch(JSON.stringify(contentOnly), /Brain result/)
  const raw = timeline.update({
    sessionUpdate: 'tool_call_update',
    toolCallId: 'read',
    rawOutput: 'Native raw output',
  })
  assert.match(JSON.stringify(raw), /Native raw output/)
  assert.match(
    JSON.stringify(
      timeline.recoverToolResult(brain, 'another Brain result').detail,
    ),
    /Native raw output/,
  )
})

test('late status-less tool_call_update preserves terminal status and metadata while orphan updates are ignored', () => {
  const t = new Timeline('s')
  assert.equal(
    t.update({
      sessionUpdate: 'tool_call_update',
      toolCallId: 'orphan',
      content: [{ type: 'content', content: { type: 'text', text: 'stray' } }],
    }),
    undefined,
  )
  t.update({
    sessionUpdate: 'tool_call',
    toolCallId: 'a',
    title: 'run_command',
    status: 'in_progress',
    rawInput: { CommandLine: 'ls' },
  })
  t.update({
    sessionUpdate: 'tool_call_update',
    toolCallId: 'a',
    status: 'completed',
  })
  const late = t.update({
    sessionUpdate: 'tool_call_update',
    toolCallId: 'a',
    content: [{ type: 'content', content: { type: 'text', text: 'out' } }],
  })
  assert.ok(late?.type === 'tool_call')
  assert.equal(late.name, 'run_command')
  assert.equal(late.status, 'completed')
  assert.deepEqual(late.detail, {
    type: 'shell',
    command: 'ls',
    cwd: undefined,
    output: 'out',
  })
  assert.equal(t.isRunning(late.id), false)
  assert.deepEqual(t.terminalize('failed', 'boom'), [])
})

test('write card classification ignores paths or non-write tools containing "write"', () => {
  assert.equal(
    toolDetail({
      title: 'Read src/write_buffer.ts',
      kind: 'read',
      locations: [{ path: '/repo/src/write_buffer.ts' }],
    }).type,
    'read',
  )
  assert.deepEqual(
    toolDetail({
      title: 'Edit src/write_buffer.ts',
      kind: 'edit',
      rawInput: {
        Path: '/repo/src/write_buffer.ts',
        Target: 'old',
        Replacement: 'new',
      },
    }),
    {
      type: 'edit',
      filePath: '/repo/src/write_buffer.ts',
      oldString: 'old',
      newString: 'new',
    },
  )
  assert.equal(
    toolDetail({
      title: 'mcp__git__rewrite_history',
      rawInput: { path: '/repo/file.ts', content: 'note' },
    }).type,
    'unknown',
  )
  assert.equal(
    toolDetail({
      title: 'save_memory',
      rawInput: { content: 'remember me' },
    }).type,
    'unknown',
  )
  assert.equal(
    toolDetail({
      title: 'custom_replace',
      kind: 'edit',
      rawInput: {
        file_path: '/repo/a.ts',
        oldString: 'before',
        newString: 'after',
        content: 'unused',
      },
    }).type,
    'edit',
  )
})

test('configState resolves canonical per-model efforts independently of Orchestrator omitting thought_level', () => {
  const availableModels = [
    { modelId: 'gemini-pro-orchestrator', name: 'Orchestrator (Carbon)' },
    { modelId: 'gemini-pro-orchestrator-argon', name: 'Orchestrator (Argon)' },
    { modelId: 'gemini-4-hydrogen-high', name: 'Gemini 4 Hydrogen (High)' },
    { modelId: 'gemini-4-hydrogen-xhigh', name: 'Gemini 4 Hydrogen (XHigh)' },
    { modelId: 'gemini-4-hydrogen-medium', name: 'Gemini 4 Hydrogen (Medium)' },
    { modelId: 'gemini-4-hydrogen-low', name: 'Gemini 4 Hydrogen (Low)' },
    { modelId: 'gemini-4-carbon-low', name: 'Gemini 4 Carbon (Low)' },
    { modelId: 'gemini-4-carbon-medium', name: 'Gemini 4 Carbon (Medium)' },
    { modelId: 'gemini-4-carbon-high', name: 'Gemini 4 Carbon (High)' },
    { modelId: 'model-pro-high', name: 'Model Pro (High)' },
    { modelId: 'model-pro-max', name: 'Model Pro (Max)' },
    { modelId: 'model-lite-low-effort', name: 'Model Lite (Low)' },
    { modelId: 'gpt-oss-120b-medium', name: 'GPT-OSS 120B (Medium)' },
    { modelId: 'gemini-3.5-flash-extra-low', name: 'Gemini 3.5 Flash' },
  ]
  const modelSelect = {
    type: 'select' as const,
    id: 'model',
    name: 'Model',
    currentValue: 'gemini-pro-orchestrator',
    options: [
      // Both Orchestrator (Carbon) and Orchestrator (Argon) come from the live agy 1.5.7 CCPA catalog.
      { value: 'gemini-pro-orchestrator', name: 'Orchestrator (Carbon)' },
      { value: 'gemini-pro-orchestrator-argon', name: 'Orchestrator (Argon)' },
      { value: 'gemini-4-hydrogen', name: 'Gemini 4 Hydrogen' },
      { value: 'gemini-4-carbon', name: 'Gemini 4 Carbon' },
      { value: 'model-pro', name: 'Model Pro' },
      { value: 'model-lite', name: 'Model Lite' },
      { value: 'gpt-oss-120b-medium', name: 'GPT-OSS 120B (Medium)' },
      { value: 'gemini-3.5-flash-extra-low', name: 'Gemini 3.5 Flash' },
    ],
  }
  const onOrchestrator = configState({
    configOptions: [modelSelect],
    models: { availableModels },
  })
  assert.equal(onOrchestrator.model, 'gemini-pro-orchestrator')
  assert.deepEqual(onOrchestrator.thinkingOptions, [])
  assert.equal(onOrchestrator.thinkingOption, undefined)

  const byId = new Map(onOrchestrator.models.map((m) => [m.id, m]))
  expectNoThinkingOptions(byId.get('gemini-pro-orchestrator'))
  expectNoThinkingOptions(byId.get('gemini-pro-orchestrator-argon'))
  expectNoThinkingOptions(byId.get('gpt-oss-120b-medium'))
  expectNoThinkingOptions(byId.get('gemini-3.5-flash-extra-low'))
  assert.equal(
    byId.get('gemini-pro-orchestrator')?.contextWindowMaxTokens,
    undefined,
  )
  assert.deepEqual(byId.get('gemini-4-hydrogen')?.thinkingOptions, [
    { id: 'low', label: 'Low' },
    { id: 'medium', label: 'Medium' },
    { id: 'high', label: 'High' },
    { id: 'xhigh', label: 'Extra' },
  ])
  assert.equal(byId.get('gemini-4-hydrogen')?.defaultThinkingOptionId, 'medium')
  assert.deepEqual(
    byId.get('gemini-4-carbon')?.thinkingOptions?.map((o) => o.id),
    ['low', 'medium', 'high'],
  )
  assert.deepEqual(byId.get('model-pro')?.thinkingOptions, [
    { id: 'high', label: 'High' },
    { id: 'max', label: 'Max' },
  ])
  assert.equal(byId.get('model-pro')?.defaultThinkingOptionId, 'high')
  assert.deepEqual(byId.get('model-lite')?.thinkingOptions, [
    { id: 'low', label: 'Low' },
  ])
  assert.equal(byId.get('model-lite')?.defaultThinkingOptionId, 'low')

  // Active user preference in thought_level.currentValue is preserved on the active model,
  // and hyphenated future effort IDs match longest-first rather than splitting at '-high'.
  const onHydrogen = configState({
    configOptions: [
      { ...modelSelect, currentValue: 'gemini-4-hydrogen' },
      {
        type: 'select',
        id: 'thought_level',
        name: 'Thinking Level',
        currentValue: 'xhigh',
        options: [
          { value: 'low', name: 'Low' },
          { value: 'medium', name: 'Medium' },
          { value: 'high', name: 'High' },
          { value: 'xhigh', name: 'Extra' },
          { value: 'extra-high', name: 'Ultra' },
        ],
      },
    ],
    models: {
      availableModels: [
        ...availableModels,
        { modelId: 'gemini-4-hydrogen-extra-high' },
      ],
    },
  })
  const hydrogen = onHydrogen.models.find((m) => m.id === 'gemini-4-hydrogen')
  assert.equal(hydrogen?.defaultThinkingOptionId, 'xhigh')
  assert.deepEqual(
    hydrogen?.thinkingOptions?.map((o) => o.id),
    ['low', 'medium', 'high', 'xhigh', 'extra-high'],
  )
  assert.equal(
    onHydrogen.models.find((m) => m.id === 'gemini-4-carbon')
      ?.defaultThinkingOptionId,
    'medium',
  )

  // If thought_level is omitted even when availableModels lists variants for the active model,
  // active composer thinkingOptions stays empty so Paseo never renders an inoperable selector.
  const suppressedActive = configState({
    configOptions: [{ ...modelSelect, currentValue: 'gemini-4-hydrogen' }],
    models: { availableModels },
  })
  assert.deepEqual(suppressedActive.thinkingOptions, [])
  assert.equal(suppressedActive.thinkingOption, undefined)

  // Non-Ultra (e.g. AI Pro) catalogs omit Orchestrator while still exposing Hydrogen and Carbon.
  const proCatalog = configState({
    configOptions: [
      {
        ...modelSelect,
        currentValue: 'gemini-4-carbon',
        options: modelSelect.options.filter(
          (o) => !o.value.includes('orchestrator'),
        ),
      },
      {
        type: 'select',
        id: 'thought_level',
        name: 'Thinking Level',
        currentValue: 'medium',
        options: [
          { value: 'low', name: 'Low' },
          { value: 'medium', name: 'Medium' },
          { value: 'high', name: 'High' },
        ],
      },
    ],
    models: {
      availableModels: availableModels.filter(
        (m) => !m.modelId.includes('orchestrator'),
      ),
    },
  })
  assert.equal(
    proCatalog.models.some((m) => m.id.includes('orchestrator')),
    false,
  )
  assert.deepEqual(
    proCatalog.models
      .find((m) => m.id === 'gemini-4-hydrogen')
      ?.thinkingOptions?.map((o) => o.id),
    ['low', 'medium', 'high', 'xhigh'],
  )
})

test('exit_plan_mode renders as a Markdown plan card across ACP variants and partial updates', () => {
  const md = '# Implementation Plan\n\n- Step 1\n'
  const expectedPlan = { type: 'plan', text: md }
  assert.deepEqual(
    toolDetail({ name: 'exit_plan_mode', rawInput: { plan: md } }),
    expectedPlan,
  )
  assert.deepEqual(
    toolDetail({ name: 'contrib:exit_plan_mode', rawInput: { plan: md } }),
    expectedPlan,
  )
  assert.deepEqual(
    toolDetail({
      title: 'Run contrib:exit_plan_mode',
      kind: 'other',
      rawInput: { plan: md },
    }),
    expectedPlan,
  )
  assert.deepEqual(
    toolDetail({
      title: 'Run exit_plan_mode',
      kind: 'other',
      rawInput: { plan: md },
    }),
    expectedPlan,
  )
  assert.deepEqual(
    toolDetail({
      title: 'Run default_api:exit_plan_mode',
      kind: 'other',
      rawInput: { plan: md },
    }),
    expectedPlan,
  )
  assert.equal(
    toolDetail({
      title: 'Run contrib:exit_plan_mode',
      rawInput: { plan: '   ' },
    }).type,
    'unknown',
  )
  assert.equal(
    toolDetail({
      title: 'Run contrib:enter_plan_mode',
      rawInput: { reason: 'Need replanning' },
    }).type,
    'unknown',
  )
  assert.equal(
    toolDetail({
      name: 'mcp__srv__other',
      title: 'exit_plan_mode',
      rawInput: { plan: md },
    }).type,
    'unknown',
  )
  assert.equal(
    toolDetail({
      title: 'Run mcp__srv__switch_mode',
      kind: 'switch_mode',
      rawInput: { plan: md },
    }).type,
    'unknown',
  )
  assert.equal(
    toolDetail({
      title: 'Run default_api:mcp__srv__switch_mode',
      kind: 'switch_mode',
      rawInput: { plan: md },
    }).type,
    'unknown',
  )
  assert.equal(
    toolDetail({
      title: 'Run mcp_srv_switch_mode',
      kind: 'switch_mode',
      rawInput: { plan: md },
    }).type,
    'unknown',
  )
  assert.equal(
    toolDetail({
      title: 'Run default_api:mcp_srv_switch_mode',
      kind: 'switch_mode',
      rawInput: { plan: md },
    }).type,
    'unknown',
  )
  assert.equal(
    toolDetail({
      title: 'srv:switch_mode',
      kind: 'switch_mode',
      rawInput: { plan: md },
    }).type,
    'unknown',
  )
  assert.equal(
    toolDetail({
      title: 'Run default_api:srv:switch_mode',
      kind: 'switch_mode',
      rawInput: { plan: md },
    }).type,
    'unknown',
  )
  assert.equal(
    toolDetail({
      title: 'Run call_mcp_tool',
      kind: 'switch_mode',
      rawInput: { plan: md },
    }).type,
    'unknown',
  )
  assert.equal(
    toolDetail({
      title: 'Run default_api:call_mcp_tool',
      kind: 'switch_mode',
      rawInput: { plan: md },
    }).type,
    'unknown',
  )

  const timeline = new Timeline('s')
  const started = timeline.update({
    sessionUpdate: 'tool_call',
    toolCallId: 'exit-1',
    title: 'Run contrib:exit_plan_mode',
    kind: 'other',
    status: 'in_progress',
    rawInput: { plan: md },
  })
  assert.ok(started?.type === 'tool_call')
  assert.deepEqual(started.detail, { type: 'plan', text: md })
  const mid = timeline.update({
    sessionUpdate: 'tool_call_update',
    toolCallId: 'exit-1',
    title: 'Exiting plan mode...',
  })
  assert.ok(mid?.type === 'tool_call')
  assert.deepEqual(mid.detail, { type: 'plan', text: md })
  const finished = timeline.update({
    sessionUpdate: 'tool_call_update',
    toolCallId: 'exit-1',
    kind: 'other',
    status: 'completed',
    rawOutput: 'Plan mode is off.',
  })
  assert.ok(finished?.type === 'tool_call')
  assert.equal(finished.status, 'completed')
  assert.deepEqual(finished.detail, { type: 'plan', text: md })

  // enter_plan_mode must never flip to a plan card when a partial update replaces its title
  timeline.update({
    sessionUpdate: 'tool_call',
    toolCallId: 'enter-1',
    title: 'Run contrib:enter_plan_mode',
    kind: 'other',
    status: 'in_progress',
    rawInput: { plan: md, reason: 'Review' },
  })
  const entered = timeline.update({
    sessionUpdate: 'tool_call_update',
    toolCallId: 'enter-1',
    title: 'Entered plan mode',
    status: 'completed',
  })
  assert.ok(entered?.type === 'tool_call')
  assert.equal(entered.detail.type, 'unknown')
})

test('hasPositivePromptUsage rejects zero placeholders but accepts cache-only and thought-token usage', () => {
  const zeroUsage = {
    inputTokens: 0,
    outputTokens: 0,
    cachedReadTokens: 0,
    thoughtTokens: 0,
    totalTokens: 0,
  }
  assert.equal(hasPositivePromptUsage(undefined), false)
  assert.equal(hasPositivePromptUsage(null), false)
  assert.equal(hasPositivePromptUsage(zeroUsage), false)
  assert.equal(
    hasPositivePromptUsage({ ...zeroUsage, cachedReadTokens: 12 }),
    true,
  )
  assert.equal(
    hasPositivePromptUsage({ ...zeroUsage, cachedWriteTokens: 7 }),
    true,
  )
  assert.equal(hasPositivePromptUsage({ ...zeroUsage, thoughtTokens: 5 }), true)
  assert.deepEqual(promptUsage(zeroUsage), {})
  assert.deepEqual(
    promptUsage(zeroUsage, {
      lastStep: { inputTokens: 20, outputTokens: 3, cachedReadTokens: 40 },
    }),
    {
      inputTokens: 20,
      outputTokens: 3,
      cachedInputTokens: 40,
      contextWindowUsedTokens: 63,
    },
  )
})

test('Timeline projects image blocks in user_message_chunk as [image] placeholders', () => {
  const imageOnly = new Timeline('s1')
  const imgItem = imageOnly.update({
    sessionUpdate: 'user_message_chunk',
    content: { type: 'image', data: 'AQID', mimeType: 'image/png' },
  })
  assert.deepEqual(imgItem, {
    id: 's1:message:1',
    type: 'user_message',
    text: '[image]',
  })

  const textThenImg = new Timeline('s2')
  textThenImg.update({
    sessionUpdate: 'user_message_chunk',
    content: { type: 'text', text: 'check this' },
  })
  const combined1 = textThenImg.update({
    sessionUpdate: 'user_message_chunk',
    content: { type: 'image', data: 'AQID', mimeType: 'image/png' },
  })
  assert.ok(combined1?.type === 'user_message')
  assert.equal(combined1.text, 'check this\n[image]')

  const imgThenText = new Timeline('s3')
  imgThenText.update({
    sessionUpdate: 'user_message_chunk',
    content: { type: 'image', data: 'AQID', mimeType: 'image/png' },
  })
  const combined2 = imgThenText.update({
    sessionUpdate: 'user_message_chunk',
    content: { type: 'text', text: 'describe' },
  })
  assert.ok(combined2?.type === 'user_message')
  assert.equal(combined2.text, '[image]\ndescribe')

  assert.equal(
    imgThenText.update({
      sessionUpdate: 'agent_message_chunk',
      content: { type: 'image', data: 'AQID', mimeType: 'image/png' },
    }),
    undefined,
  )
})

test('currentModelId and currentNativeMode match configState without building full state', () => {
  assert.equal(currentModelId({}), undefined)
  assert.equal(currentNativeMode({}), undefined)
  assert.equal(currentModelId({}), configState({}).model)
  assert.equal(currentNativeMode({}), configState({}).mode)

  const byId = {
    configOptions: [
      {
        type: 'select' as const,
        id: 'model',
        name: 'Model',
        currentValue: 'gemini-4-carbon',
        options: [{ value: 'gemini-4-carbon', name: 'Gemini 4 Carbon' }],
      },
      {
        type: 'select' as const,
        id: 'mode',
        name: 'Mode',
        currentValue: 'plan',
        options: [{ value: 'plan', name: 'Plan' }],
      },
    ],
  }
  assert.equal(currentModelId(byId), 'gemini-4-carbon')
  assert.equal(currentNativeMode(byId), 'plan')
  assert.equal(currentModelId(byId), configState(byId).model)
  assert.equal(currentNativeMode(byId), configState(byId).mode)

  const byCategory = {
    configOptions: [
      {
        type: 'select' as const,
        id: 'primary-model',
        category: 'model',
        name: 'Model',
        currentValue: 'gemini-4-hydrogen',
        options: [{ value: 'gemini-4-hydrogen', name: 'Gemini 4 Hydrogen' }],
      },
      {
        type: 'select' as const,
        id: 'approval-mode',
        category: 'mode',
        name: 'Approval',
        currentValue: 'accept-edits',
        options: [{ value: 'accept-edits', name: 'Accept Edits' }],
      },
    ],
  }
  assert.equal(currentModelId(byCategory), 'gemini-4-hydrogen')
  assert.equal(currentNativeMode(byCategory), 'accept-edits')
  assert.equal(currentModelId(byCategory), configState(byCategory).model)
  assert.equal(currentNativeMode(byCategory), configState(byCategory).mode)

  const fallbackMeta = {
    models: {
      currentModelId: 'legacy-model',
      availableModels: [{ modelId: 'legacy-model' }],
    },
  }
  assert.equal(currentModelId(fallbackMeta), 'legacy-model')
  assert.equal(currentModelId(fallbackMeta), configState(fallbackMeta).model)

  const selectOverridesFallback = {
    ...byId,
    models: fallbackMeta.models,
  }
  assert.equal(currentModelId(selectOverridesFallback), 'gemini-4-carbon')
  assert.equal(
    currentModelId(selectOverridesFallback),
    configState(selectOverridesFallback).model,
  )

  const nonSelectIgnored = {
    configOptions: [
      {
        type: 'boolean' as const,
        id: 'model',
        category: 'model',
        name: 'Model Toggle',
        currentValue: true,
      },
      {
        type: 'boolean' as const,
        id: 'mode',
        category: 'mode',
        name: 'Mode Toggle',
        currentValue: false,
      },
      ...byCategory.configOptions,
    ],
    models: fallbackMeta.models,
  }
  assert.equal(currentModelId(nonSelectIgnored), 'gemini-4-hydrogen')
  assert.equal(currentNativeMode(nonSelectIgnored), 'accept-edits')
  assert.equal(
    currentModelId(nonSelectIgnored),
    configState(nonSelectIgnored).model,
  )
  assert.equal(
    currentNativeMode(nonSelectIgnored),
    configState(nonSelectIgnored).mode,
  )

  const nonSelectOnly = {
    configOptions: nonSelectIgnored.configOptions.slice(0, 2),
    models: fallbackMeta.models,
  }
  assert.equal(currentModelId(nonSelectOnly), 'legacy-model')
  assert.equal(currentNativeMode(nonSelectOnly), undefined)
  assert.equal(currentModelId(nonSelectOnly), configState(nonSelectOnly).model)
  assert.equal(
    currentNativeMode(nonSelectOnly),
    configState(nonSelectOnly).mode,
  )

  const fullAccessMeta = { ...byId, fullAccess: true }
  assert.equal(currentNativeMode(fullAccessMeta), 'plan')
  assert.equal(configState(fullAccessMeta).mode, 'full-access')
})

test('Timeline.update maps failed tool updates to canceled only when cancelFailed is true', () => {
  const timeline = new Timeline('sess-cancel')
  timeline.update({
    sessionUpdate: 'tool_call',
    toolCallId: 'call-sweep',
    title: 'run_command',
    kind: 'execute',
    status: 'in_progress',
    rawInput: { CommandLine: 'sleep 30' },
  })
  const swept = timeline.update(
    {
      sessionUpdate: 'tool_call_update',
      toolCallId: 'call-sweep',
      status: 'failed',
    },
    undefined,
    true,
  )
  assert.ok(swept?.type === 'tool_call')
  assert.equal(swept.status, 'canceled')
  assert.equal(swept.error, null)
  assert.equal(timeline.isRunning(swept.id), false)

  timeline.update({
    sessionUpdate: 'tool_call',
    toolCallId: 'call-fail',
    title: 'run_command',
    kind: 'execute',
    status: 'in_progress',
    rawInput: { CommandLine: 'false' },
  })
  const failed = timeline.update({
    sessionUpdate: 'tool_call_update',
    toolCallId: 'call-fail',
    status: 'failed',
    rawOutput: 'exit status 1',
  })
  assert.ok(failed?.type === 'tool_call')
  assert.equal(failed.status, 'failed')
  assert.equal(failed.error, 'exit status 1')
  assert.equal(timeline.isRunning(failed.id), false)
})

test('configState maps auto mode visuals only when advertised by agy', () => {
  const withAuto = configState({
    configOptions: [
      {
        type: 'select',
        id: 'mode',
        category: 'mode',
        name: 'Mode',
        currentValue: 'auto',
        options: [
          {
            value: 'default',
            name: 'Default',
            description: 'Ask before edits',
          },
          {
            value: 'auto',
            name: 'Auto',
            description: 'Approve safe actions automatically',
          },
          { value: 'accept-edits', name: 'Accept Edits' },
          { value: 'plan', name: 'Plan' },
        ],
      },
    ],
  })
  assert.equal(withAuto.mode, 'auto')
  assert.deepEqual(withAuto.modes, [
    {
      id: 'default',
      label: 'Default',
      description: 'Ask before edits',
      icon: 'Shield',
      colorTier: 'safe',
    },
    {
      id: 'auto',
      label: 'Auto',
      description: 'Approve safe actions automatically',
      icon: 'ShieldCheck',
      colorTier: 'moderate',
    },
    {
      id: 'accept-edits',
      label: 'Accept Edits',
      description: undefined,
      icon: 'ShieldPlus',
      colorTier: 'moderate',
    },
    {
      id: 'plan',
      label: 'Plan',
      description: undefined,
      icon: 'ShieldEllipsis',
      colorTier: 'planning',
    },
    {
      id: 'full-access',
      label: 'Full Access',
      description:
        'Approve file edits, commands and tool requests without asking.',
      icon: 'ShieldOff',
      colorTier: 'dangerous',
      isUnattended: true,
    },
  ])

  const withoutAuto = configState({
    configOptions: [
      {
        type: 'select',
        id: 'mode',
        category: 'mode',
        name: 'Mode',
        currentValue: 'default',
        options: [
          { value: 'default', name: 'Default' },
          { value: 'accept-edits', name: 'Accept Edits' },
          { value: 'plan', name: 'Plan' },
        ],
      },
    ],
  })
  assert.deepEqual(
    withoutAuto.modes.map((m) => m.id),
    ['default', 'accept-edits', 'plan', 'full-access'],
  )
})

test('toolDetail preserves all edit_file diff hunks and falls back to rawInput.Edits', () => {
  assert.deepEqual(
    toolDetail({
      title: 'edit_file',
      kind: 'edit',
      rawInput: {
        Path: '/repo/a.ts',
        Edits: [
          { Target: 'oldA', Replacement: 'newA' },
          { Target: 'oldB', Replacement: 'newB' },
        ],
      },
      content: [
        { type: 'diff', path: '/repo/a.ts', oldText: 'oldA', newText: 'newA' },
        { type: 'diff', path: '/repo/a.ts', oldText: 'oldB', newText: 'newB' },
      ],
    }),
    {
      type: 'edit',
      filePath: '/repo/a.ts',
      oldString: 'oldA\n...\noldB',
      newString: 'newA\n...\nnewB',
    },
  )

  assert.deepEqual(
    toolDetail({
      title: 'edit_file',
      kind: 'edit',
      rawInput: {
        Path: '/repo/a.ts',
        Edits: [
          { Target: 'oldA', Replacement: 'newA' },
          { Target: 'oldB', Replacement: 'newB' },
        ],
      },
    }),
    {
      type: 'edit',
      filePath: '/repo/a.ts',
      oldString: 'oldA\n...\noldB',
      newString: 'newA\n...\nnewB',
    },
  )

  // Multi-hunk edit with null oldText on the first hunk must still stay an edit, not a write.
  assert.deepEqual(
    toolDetail({
      title: 'File edit',
      kind: 'edit',
      content: [
        { type: 'diff', path: '/repo/a.ts', oldText: null, newText: 'top' },
        { type: 'diff', path: '/repo/a.ts', oldText: 'oldB', newText: 'newB' },
      ],
    }),
    {
      type: 'edit',
      filePath: '/repo/a.ts',
      oldString: '\n...\noldB',
      newString: 'top\n...\nnewB',
    },
  )
})
