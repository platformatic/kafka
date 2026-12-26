import { deepStrictEqual, doesNotMatch, match, ok, strictEqual } from 'node:assert'
import { spawnSync } from 'node:child_process'
import { mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { test, type TestContext } from 'node:test'

async function workflow (name: string) {
  return readFile(new URL(`../.github/workflows/${name}.yml`, import.meta.url), 'utf8')
}

function stepScript (contents: string, name: string) {
  const start = contents.indexOf(`      - name: ${name}\n`)
  ok(start >= 0, `Missing workflow step: ${name}`)
  const end = contents.indexOf('\n      - name:', start + 1)
  const step = contents.slice(start, end < 0 ? undefined : end) + '\n'
  const script = step.match(/^ {8}run: \|\n((?: {10}.*\n|\n)+)/m)
  ok(script, `Missing shell script: ${name}`)
  return script[1].replace(/^ {10}/gm, '')
}

async function fixture (t: TestContext) {
  const root = await mkdtemp(join(tmpdir(), 'kafka-regression-workflows-'))
  t.after(() => rm(root, { recursive: true, force: true }))
  const bin = join(root, 'bin')
  const trace = join(root, 'commands.jsonl')
  const summary = join(root, 'summary.md')
  await mkdir(bin)
  await writeFile(trace, '')
  await writeFile(
    join(bin, 'gh'),
    `#!${process.execPath}
const { appendFileSync, mkdirSync, writeFileSync } = require('node:fs')
const args = process.argv.slice(2)
appendFileSync(process.env.TRACE, JSON.stringify(args) + '\\n')
if (args[0] === 'api' && args.some(arg => arg.endsWith('/jobs?per_page=100'))) {
  console.log(JSON.stringify([{ jobs: JSON.parse(process.env.JOBS || '[]') }]))
} else if (args[0] === 'api' && args.includes('.status')) {
  console.log(process.env.RUN_STATUS || 'in_progress')
} else if (args[0] === 'api') {
  const suite = args.some(arg => arg.includes('/performance.yml/')) ? 'performance' : 'regression'
  const failure = process.env.FAIL_SUITE === suite ? process.env.FAILURE : ''
  if (failure === 'api') {
    process.exit(8)
  }
  const run = {
    id: suite === 'regression' ? 100 : 200,
    status: failure === 'pending' ? 'in_progress' : 'completed',
    conclusion: failure === 'failed' ? 'failure' : failure === 'cancelled' ? 'cancelled' : 'success',
    created_at: '2026-12-22T12:00:00Z',
    html_url: 'https://example.com/run'
  }
  const previous = { ...run, id: run.id - 1, conclusion: 'success', created_at: '2026-12-21T12:00:00Z' }
  console.log(JSON.stringify({ workflow_runs: failure === 'missing' ? [] : [run, previous] }))
} else if (args[0] === 'run' && args[1] === 'download') {
  const suite = args[2] === '100' ? 'regression' : 'performance'
  const failure = process.env.FAIL_SUITE === suite ? process.env.FAILURE : ''
  if (failure === 'download') {
    process.exit(9)
  }
  if (failure !== 'artifact') {
    mkdirSync('release-artifacts', { recursive: true })
    writeFileSync('release-artifacts/' + suite + '-summary.md', failure === 'empty' ? '' : suite + ' results')
  }
} else {
  process.exit(90)
}
`,
    { mode: 0o755 }
  )

  return {
    root,
    summary,
    commands: async () =>
      (await readFile(trace, 'utf8'))
        .trim()
        .split('\n')
        .filter(Boolean)
        .map(line => JSON.parse(line)),
    run: (script: string, env: Record<string, string> = {}) =>
      spawnSync('bash', ['-e', '-o', 'pipefail', '-c', script], {
        cwd: root,
        encoding: 'utf8',
        env: {
          ...process.env,
          PATH: `${bin}:${process.env.PATH}`,
          TRACE: trace,
          GITHUB_REPOSITORY: 'platformatic/kafka',
          GITHUB_REF_NAME: 'main',
          GITHUB_SHA: 'tested-commit',
          GITHUB_SERVER_URL: 'https://github.com',
          GITHUB_RUN_NUMBER: '42',
          GITHUB_RUN_ID: '123',
          GITHUB_STEP_SUMMARY: summary,
          FAIL_SUITE: '',
          FAILURE: '',
          JOBS: '[]',
          RUN_STATUS: 'in_progress',
          ...env
        }
      })
  }
}

test('functional and performance workflows have independent runners, reports and notifications', async () => {
  const regression = await workflow('regression')
  const performance = await workflow('performance')
  const watchdog = await workflow('performance-runner-health-check')
  doesNotMatch(regression, /performance|self-hosted|kafka-regression\]/i)
  match(regression, /name: Notify regression failure on Slack/)
  match(performance, /runs-on: \[self-hosted, kafka-regression\]/)
  match(performance, /max-parallel: 1/)
  match(performance, /REGRESSION_LANE: linux-kafka-\$\{\{ matrix.kafka-version \}\}-node-24/)
  match(performance, /needs: performance/)
  match(performance, /name: performance-artifacts-\$\{\{ github.run_id \}\}/)
  match(watchdog, /workflows:\n {6}- Performance Tests/)
  doesNotMatch(performance + watchdog, /SLACK_WEBHOOK_URL|curl|Notify.*Slack/)
  match(await workflow('regression-runner-connectivity'), /SLACK_WEBHOOK_URL/)
})

test('release gate checks both latest runs for the same branch and commit and downloads separate artifacts', async t => {
  const context = await fixture(t)
  const release = await workflow('release')
  const result = context.run(stepScript(release, 'Require successful regression and performance'))
  strictEqual(result.status, 0, result.stderr)
  const commands = await context.commands()
  deepStrictEqual(
    commands.filter(args => args[0] === 'api'),
    [
      [
        'api',
        '--method',
        'GET',
        'repos/platformatic/kafka/actions/workflows/regression.yml/runs',
        '-f',
        'branch=main',
        '-f',
        'head_sha=tested-commit',
        '-f',
        'per_page=100'
      ],
      [
        'api',
        '--method',
        'GET',
        'repos/platformatic/kafka/actions/workflows/performance.yml/runs',
        '-f',
        'branch=main',
        '-f',
        'head_sha=tested-commit',
        '-f',
        'per_page=100'
      ]
    ]
  )
  deepStrictEqual(
    commands.filter(args => args[0] === 'run'),
    [
      [
        'run',
        'download',
        '100',
        '--repo',
        'platformatic/kafka',
        '--name',
        'regression-artifacts-100',
        '--dir',
        'release-artifacts'
      ],
      [
        'run',
        'download',
        '200',
        '--repo',
        'platformatic/kafka',
        '--name',
        'performance-artifacts-200',
        '--dir',
        'release-artifacts'
      ]
    ]
  )
  for (const suite of ['regression', 'performance']) {
    strictEqual(await readFile(join(context.root, `release-artifacts/${suite}-summary.md`), 'utf8'), `${suite} results`)
  }
  match(stepScript(release, 'Attach regression and performance summaries'), /release-artifacts\/performance-summary.md/)
})

test('release gate rejects missing, unsuccessful or artifact-less runs of either workflow', async t => {
  const script = stepScript(await workflow('release'), 'Require successful regression and performance')
  for (const suite of ['regression', 'performance']) {
    for (const failure of ['missing', 'pending', 'failed', 'cancelled', 'api', 'download', 'artifact', 'empty']) {
      await t.test(`${suite}: ${failure}`, async t => {
        const context = await fixture(t)
        const result = context.run(script, { FAIL_SUITE: suite, FAILURE: failure })
        const expected = failure === 'api' ? 8 : failure === 'download' ? 9 : 1
        strictEqual(result.status, expected, result.stderr)
        if (suite === 'regression') {
          doesNotMatch(JSON.stringify(await context.commands()), /performance/)
        }
      })
    }
  }
})

test('each workflow summary contains only its own results', async t => {
  for (const suite of ['regression', 'performance']) {
    const context = await fixture(t)
    const artifacts = join(context.root, 'regression/artifacts')
    await mkdir(artifacts, { recursive: true })
    const lane = suite === 'regression' ? 'linux-kafka-8.2.0-node-24' : 'performance-kafka-8.2.0-produce-node-24'
    await writeFile(join(artifacts, `${lane}-report.md`), 'Lane report content\n')
    const script = stepScript(await workflow(suite), `Create aggregate ${suite} summary`)
    const result = context.run(script, {
      MODERN_RESULT: 'success',
      REDPANDA_RESULT: 'success',
      EVENTHUBS_RESULT: 'success',
      ORACLE_RESULT: 'success',
      LEGACY_RESULT: 'success',
      PERFORMANCE_RESULT: 'failure'
    })
    strictEqual(result.status, 0, result.stderr)
    const summary = await readFile(context.summary, 'utf8')
    match(summary, /Lane report content/)
    if (suite === 'regression') {
      doesNotMatch(summary, /performance|failure/i)
    } else {
      match(summary, /Matrix result: `failure`/)
      doesNotMatch(summary, /Functional regression|Smoke Check|Legacy Sanity/)
      strictEqual((summary.match(/No performance report was produced/g) || []).length, 25)
    }
    strictEqual(await readFile(join(artifacts, `${suite}-summary.md`), 'utf8'), summary)
  }
})

test('performance queue watchdog reports stalled jobs in Actions without notifying Slack', async t => {
  const script = stepScript(await workflow('performance-runner-health-check'), 'Check performance job status')
  for (const [statuses, expected] of [
    [[], 0],
    [['queued'], 1],
    [['queued', 'in_progress'], 0]
  ] as const) {
    const context = await fixture(t)
    const result = context.run(script, {
      JOBS: JSON.stringify(statuses.map(status => ({ status, labels: ['self-hosted', 'kafka-regression'] })))
    })
    strictEqual(result.status, expected, result.stderr)
    if (expected === 1) {
      match(result.stdout, /::error::Kafka performance job/)
      match(await readFile(context.summary, 'utf8'), /Performance jobs are queued/)
    }
  }
  const context = await fixture(t)
  strictEqual(context.run(script, { RUN_STATUS: 'completed' }).status, 0)
  strictEqual((await context.commands()).length, 1)
})
