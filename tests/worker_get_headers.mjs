// /getHeaders answers its parameters as the reference service does
// (ts-stack ChaintracksService.ts: height 0 through 0x7fffffff, count 1
// through 10,000, both a decimal integer, else 400 ERR_INVALID_PARAMETER);
// the v2 range path keeps the contract of docs/RANGES.md.
import assert from 'node:assert/strict'
import { readFileSync, readdirSync } from 'node:fs'
import { resolve } from 'node:path'
import { spawnSync } from 'node:child_process'
const { Miniflare } = await import(process.env.MINIFLARE_MODULE ?? 'miniflare')

const mf = new Miniflare({
  modules: true,
  scriptPath: resolve('build/worker/shim.mjs'),
  modulesRules: [{type: 'ESModule', include: ['**/*.js', '**/*.mjs']}, {type: 'CompiledWasm', include: ['**/*.wasm']}],
  compatibilityDate: '2024-01-01',
  bindings: {CHAIN_EVENT_FEED: process.env.CHAIN_EVENT_FEED ?? '1', CHAIN: 'main'},
  d1Databases: ['DB'],
  outboundService: () => {
    throw new Error('a range route asks no one')
  },
})
try {
  const db = await mf.getD1Database('DB')
  for (const name of readdirSync('migrations').filter(n => n.endsWith('.sql')).sort()) {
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
  const get = path => mf.dispatchFetch('https://worker.test' + path)
  const refused = {status: 'error', code: 'ERR_INVALID_PARAMETER', description: 'The request parameters are invalid.'}

  // Refused, as the reference refuses them.
  for (const query of [
    '?height=0&count=10001', // a count over the cap
    '?height=0&count=0', // a count of 0
    '?height=0', // no count
    '?count=1', // no height
    '?height=&count=1',
    '?height=x&count=1',
    '?height=-1&count=1',
    '?height=01&count=1', // not the decimal form
    '?height=+1&count=1',
    '?height=0&count=1.5',
    '?height=2147483648&count=1', // above the highest height
    '?height=2147483647&count=2', // a range past the highest height
    '?height=0&height=1&count=1', // a parameter given twice
    '?height=0&count=1&count=2',
  ]) {
    const response = await get('/getHeaders' + query)
    assert.equal(response.status, 400, query)
    assert.deepEqual(await response.json(), refused, query)
  }

  // Answered: the edges of what the reference accepts.
  for (const query of ['?height=0&count=1', '?height=0&count=10000', '?height=2147483647&count=1']) {
    const response = await get('/getHeaders' + query)
    assert.equal(response.status, 200, query)
    assert.deepEqual(await response.json(), {status: 'success', value: ''}, query)
  }

  // The v2 range path keeps docs/RANGES.md: a count above the cap is
  // answered as the cap, a missing count is 400 ERR_INVALID_PARAMS.
  const v2 = await get('/v2/headers?height=0&count=20000')
  assert.equal(v2.status, 200)
  assert.equal(v2.headers.get('X-Header-Count'), '0')
  const v2Missing = await get('/v2/headers?height=0')
  assert.equal(v2Missing.status, 400)
  assert.equal((await v2Missing.json()).code, 'ERR_INVALID_PARAMS')
  console.log('worker_get_headers: the reference parameters on /getHeaders, the v2 contract kept')
} finally {
  await mf.dispose()
}
