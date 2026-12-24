// What the compiled Worker writes to its log for a time limit that is not
// reached: nothing, for a budget's count and for a hand-off's sends. Real
// mainnet headers (src/testdata); every outbound request is answered here.
// Fully local; no deploy.
import assert from 'node:assert/strict'
import { createHash } from 'node:crypto'
import { readFileSync, readdirSync } from 'node:fs'
import { resolve } from 'node:path'
import { spawnSync } from 'node:child_process'
const { Miniflare, Response } = await import(process.env.MINIFLARE_MODULE ?? 'miniflare')

// The real run 886001..=888000; the store holds it to TIP, a courier the next.
const FIRST = 886001
const ANCHOR = 886147
const TIP = 886200
const run = readFileSync('src/testdata/main_886001_888000.bin')
const raw = height => run.subarray((height - FIRST) * 80, (height - FIRST + 1) * 80)
const sha = bytes => createHash('sha256').update(bytes).digest()
const flip = bytes => Buffer.from(bytes).reverse().toString('hex')
const hashOf = height => flip(sha(sha(raw(height))))
const fields = height => {
  const b = raw(height)
  return {
    version: b.readUInt32LE(0), previousHash: flip(b.subarray(4, 36)), merkleRoot: flip(b.subarray(36, 68)),
    time: b.readUInt32LE(68), bits: b.readUInt32LE(72), nonce: b.readUInt32LE(76), height, hash: hashOf(height),
  }
}

let courierHoldsNext = false
const heard = [] // the tips the subscriber was sent, each answered at once
const chunks = []
const mf = new Miniflare({
  modules: true,
  scriptPath: resolve('build/worker/shim.mjs'),
  modulesRules: [{type: 'ESModule', include: ['**/*.js', '**/*.mjs']}, {type: 'CompiledWasm', include: ['**/*.wasm']}],
  compatibilityDate: '2024-01-01',
  // CHAIN_EVENT_FEED: the gate runs this script under "1" and "2" (ci.yml)
  bindings: {
    CHAIN_EVENT_FEED: process.env.CHAIN_EVENT_FEED ?? '1', CHAIN: 'main', ADMIN_TOKEN: 'local',
    CHECKPOINTS: `${ANCHOR}:${hashOf(ANCHOR)}`,
    ARCADE_URL: 'https://arcade.test', BITAILS_URL: 'https://bitails.test',
    TIP_WEBHOOK_URLS: 'https://subscriber.example/tip', TIP_WEBHOOK_TOKEN: 'local',
  },
  ratelimits: Object.fromEntries(['CALLER_BUDGET', 'BULK_BUDGET', 'READ_THROUGH_BUDGET', 'SHARED_BUDGET']
    .map(name => [name, {simple: {limit: 1000, period: 60}}])),
  d1Databases: ['DB'],
  handleRuntimeStdio: (stdout, stderr) => {
    for (const stream of [stdout, stderr]) stream.on('data', chunk => chunks.push(String(chunk)))
  },
  outboundService: async request => {
    const url = new URL(request.url)
    if (url.hostname === 'subscriber.example') {
      heard.push(JSON.parse(await request.text()).height)
      return new Response('ok')
    }
    if (courierHoldsNext && url.hostname === 'arcade.test' && url.pathname.endsWith(`/header/height/${TIP + 1}`)) {
      return new Response(JSON.stringify(fields(TIP + 1)), {headers: {'content-type': 'application/json'}})
    }
    return new Response('unavailable', {status: 503})
  },
})

const log = () => chunks.join('')
// The log lines from `from` on, once one of them holds `last`: a line the
// Worker writes after the work the check is about.
async function linesTo(last, from) {
  for (let i = 0; i < 100; i++) {
    const lines = log().slice(from).split('\n')
    if (lines.slice(0, -1).some(line => line.includes(last))) return lines
    await new Promise(r => setTimeout(r, 100))
  }
  assert.fail(`no line holds "${last}": ${log().slice(from)}`)
}
const quiet = (lines, what) => {
  const said = lines.filter(line => line.includes('has been dropped'))
  assert.equal(said.length, 0, `${what}: ${said.length} line(s) of a limit not reached:\n${said.join('\n')}`)
}
const get = (path, init) => mf.dispatchFetch('https://headers.test' + path, {headers: {'CF-Connecting-IP': '192.0.2.1'}, ...init})
const served = async (path, status) => {
  const response = await get(path)
  assert.equal(response.status, status, path)
  await response.text()
}

const checks = {
  async 'a request served inside its budgets writes no line for its counts'() {
    const from = log().length
    for (let i = 0; i < 3; i++) await served('/currentHeight', 200)
    await served(`/getHeaders?height=${FIRST}&count=101`, 200) // two budgets
    await served(`/findHeaderHexForHeight?height=${TIP + 1}`, 404) // no courier holds it yet
    quiet(await linesTo('read-through: couriers:', from), 'seven counts answered')
  },

  async 'a hand-off to a subscriber that answers writes no line for the time limits on its sends'() {
    const from = log().length
    heard.length = 0
    courierHoldsNext = true
    await served(`/findHeaderHexForHeight?height=${TIP + 1}`, 200)
    const lines = await linesTo('landed through the door', from)
    assert(lines.some(line => line.includes('read-through: 1 landed through the door')), 'the header landed')
    assert.deepEqual(heard, [TIP + 1], 'the subscriber was sent the tip and answered')
    quiet(lines, 'the counts and the sends answered')
  },
}

let failed = 0
try {
  const db = await mf.getD1Database('DB')
  for (const name of readdirSync('migrations').filter(n => n.endsWith('.sql')).sort()) {
    // D1.exec splits on newlines; let SQLite find the complete statements (tests/worker_events.mjs).
    const parsed = spawnSync('python3', ['-c', `
import json, sqlite3, sys
statements, pending = [], ''
for char in sys.stdin.read():
    pending += char
    if char == ';' and sqlite3.complete_statement(pending):
        statements.append(pending)
        pending = ''
print(json.dumps(statements))
`], {input: readFileSync('migrations/' + name, 'utf8'), encoding: 'utf8'})
    assert.equal(parsed.status, 0, parsed.stderr)
    await db.batch(JSON.parse(parsed.stdout).map(sql => db.prepare(sql)))
  }
  const seeded = await get(`/admin/ingest?start=${FIRST}`, {
    method: 'POST', headers: {Authorization: 'Bearer local'}, body: run.subarray(0, (TIP - FIRST + 1) * 80).toString('hex'),
  })
  assert.equal(seeded.status, 200, await seeded.text())
  for (const [name, check] of Object.entries(checks)) {
    try {
      await check()
      console.log('ok: ' + name)
    } catch (error) {
      failed++
      console.log(`FAILED: ${name}\n  ${String(error.message).split('\n').slice(0, 20).join('\n  ')}`)
    }
  }
} finally {
  await mf.dispose()
}
if (failed) {
  console.log(`worker_log: ${failed} of ${Object.keys(checks).length} checks failed`)
  process.exitCode = 1
} else {
  console.log('worker_log: a limit that is not reached writes nothing to the log')
}
