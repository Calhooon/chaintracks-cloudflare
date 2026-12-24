// The request budgets on the compiled Worker, over the platform's rate
// limiting bindings as the local runtime carries them: a caller inside each
// budget and past it, a call that carries no caller address, a binding that is
// absent, one whose call fails and one that never answers. Small limits stand
// in for the figures of wrangler.toml, but where a check names the example's.
// Fully local; no deploy.
import assert from 'node:assert/strict'
import { readFileSync, readdirSync } from 'node:fs'
import { resolve } from 'node:path'
import { spawnSync } from 'node:child_process'
const { Miniflare, Response } = await import(process.env.MINIFLARE_MODULE ?? 'miniflare')

const PAST = '{"status":"error","code":"ERR_RATE_LIMIT","description":"The request rate limit has been exceeded."}'
const TIP = 100
const limits = figures => Object.fromEntries(Object.entries(figures).map(([name, limit]) => [name, {simple: {limit, period: 60}}]))
const pause = ms => new Promise(r => setTimeout(r, ms))

// The local counts start again with each minute: a check begins early in one.
async function earlyInTheMinute() {
  const second = Math.floor(Date.now() / 1000) % 60
  if (second > 35) await pause((61 - second) * 1000)
}

// The service (named headers) with these budgets, beside any other Workers.
async function start({budgets, store = true, wrapped, others = []}) {
  const lines = []
  const out = []
  const mf = new Miniflare({
    handleRuntimeStdio: (stdout, stderr) => {
      for (const stream of [stdout, stderr]) stream.on('data', chunk => lines.push(String(chunk)))
    },
    workers: [{
      name: 'headers',
      modules: true,
      scriptPath: resolve('build/worker/shim.mjs'),
      modulesRules: [{type: 'ESModule', include: ['**/*.js', '**/*.mjs']}, {type: 'CompiledWasm', include: ['**/*.wasm']}],
      compatibilityDate: '2024-01-01',
      bindings: {CHAIN_EVENT_FEED: process.env.CHAIN_EVENT_FEED ?? '1', CHAIN: 'main', ADMIN_TOKEN: 'local'},
      ...(store ? {d1Databases: ['DB'], r2Buckets: ['BULK_HEADERS']} : {}),
      ...(budgets ? {ratelimits: limits(budgets)} : {}),
      ...(wrapped ? {wrappedBindings: wrapped} : {}),
      outboundService: request => {
        out.push(request.url)
        return new Response('unavailable', {status: 503})
      },
    }, ...others],
  })
  await mf.ready
  if (store) {
    const db = await mf.getD1Database('DB', 'headers')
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
    // One held block: the active tip, the store's checks complete.
    await db.batch([
      db.prepare('INSERT INTO headers (previous_hash,height,is_active,is_chain_tip,hash,chain_work,version,merkle_root,time,bits,nonce) VALUES (?,?,1,1,?,?,?,?,?,?,?)')
        .bind('11'.repeat(32), TIP, '33'.repeat(32), '0'.repeat(64), 1, '22'.repeat(32), 1231006505, 486604799, 0),
      db.prepare('UPDATE sync_state SET validation_complete = 1 WHERE id = 1'),
    ])
  }
  // One request from `address`: its status and body, a stream let go at once.
  // A route that throws answers 500 (the local runtime rethrows it here).
  const get = async (path, address, init = {}) => {
    const headers = {...init.headers, ...(address ? {'CF-Connecting-IP': address} : {})}
    let response
    try {
      response = await mf.dispatchFetch('https://headers.test' + path, {...init, headers})
    } catch {
      return {status: 500, body: '', headers: new Headers()}
    }
    const streaming = response.headers.get('content-type')?.startsWith('text/event-stream')
    if (streaming) await response.body.cancel()
    return {status: response.status, body: streaming ? '' : await response.text(), headers: response.headers}
  }
  // The log lines on a budget, once `count` of them came (or 5 s passed).
  const logged = async count => {
    let found = []
    for (let i = 0; i < 50; i++) {
      found = lines.join('').split('\n').filter(l => l.includes('budget '))
      if (found.length >= count) break
      await pause(100)
    }
    return found
  }
  return {mf, get, out, logged, lines}
}

const past = (answer, what) => {
  assert.equal(answer.status, 429, what)
  assert.equal(answer.body, PAST, what)
  assert.equal(answer.headers.get('retry-after'), '60', what)
  assert.equal(answer.headers.get('content-type'), 'application/json', what)
  assert.equal(answer.headers.get('access-control-allow-origin'), '*', what)
}

// A Worker that reaches the service by service binding: its call carries no
// caller address.
const BOUND = {
  name: 'bound', routes: ['bound.test/*'], serviceBindings: {HEADERS: 'headers'},
  modules: true, compatibilityDate: '2024-01-01',
  script: `export default { fetch(request, env) {
    const url = new URL(request.url)
    return env.HEADERS.fetch('https://headers.test' + url.pathname + url.search)
  } }`,
}
const unaddressed = async (mf, path) => {
  const response = await mf.dispatchFetch('https://bound.test' + path)
  return {status: response.status, body: await response.text(), headers: response.headers}
}

const PLENTY = {CALLER_BUDGET: 1000, BULK_BUDGET: 1000, READ_THROUGH_BUDGET: 1000, SHARED_BUDGET: 1000}

const checks = {
  async 'a caller inside its budget is answered as ever, past it 429, by address and by IPv6 /64'() {
    const {mf, get, logged, lines} = await start({budgets: {...PLENTY, CALLER_BUDGET: 3}})
    try {
      await earlyInTheMinute()
      for (let i = 0; i < 3; i++) {
        const answer = await get('/currentHeight', '192.0.2.1')
        assert.equal(answer.status, 200)
        assert.equal(answer.body, `{"status":"success","value":${TIP}}`)
      }
      for (const path of ['/currentHeight', '/', '/health', '/v2/tip', '/events', '/no-such-route']) past(await get(path, '192.0.2.1'), path)
      assert.equal((await get('/currentHeight', '192.0.2.2')).status, 200, 'another caller')

      for (const last of ['1', '2', '3']) assert.equal((await get('/currentHeight', '2001:db8:1:2::' + last)).status, 200)
      past(await get('/currentHeight', '2001:db8:1:2:ffff::4'), 'the same /64')
      assert.equal((await get('/currentHeight', '2001:db8:1:3::1')).status, 200, 'another /64')

      // A preflight and the operator's routes draw on no caller's budget.
      for (let i = 0; i < 5; i++) {
        assert.equal((await get('/currentHeight', '192.0.2.3', {method: 'OPTIONS'})).status, 204)
        assert.equal((await get('/admin/linkcheck', '192.0.2.3')).status, 401)
      }
      assert.equal((await get('/currentHeight', '192.0.2.3')).status, 200)

      const said = await logged(7)
      assert.equal(said.length, 7, 'one line a refusal')
      for (const line of said) assert.match(line, /budget CALLER_BUDGET: past its limit, class read/)
      assert(!/192\.0\.2\.|2001:db8/.test(lines.join('')), 'no line carries a caller address')
    } finally {
      await mf.dispose()
    }
  },

  async 'ranges, streams and bulk files draw on a second budget of the caller'() {
    const {mf, get, logged} = await start({budgets: {...PLENTY, BULK_BUDGET: 2}})
    try {
      await earlyInTheMinute()
      const routes = [
        ['/getHeaders?height=0&count=101', 200],
        ['/v2/headers?height=0&count=101', 200],
        ['/chaintracks/v2/headers.bin?height=0&count=20000', 200],
        ['/events/stream', 200],
        ['/v2/tip/stream', 200],
        ['/v2/reorg/stream', 200],
        ['/headers/mainNet_0.headers', 404], // no such file in this bucket
      ]
      for (const [i, [path, status]] of routes.entries()) {
        const caller = '198.51.100.' + (i + 1)
        for (let n = 0; n < 2; n++) assert.equal((await get(path, caller)).status, status, path)
        past(await get(path, caller), path) // readable by a page's script, as `past` holds
        // The caller's other reads go on, a range of at most 100 headers among them.
        assert.equal((await get('/currentHeight', caller)).status, 200, path)
        assert.equal((await get('/getHeaders?height=0&count=100', caller)).status, 200, path)
        assert.equal((await get('/v2/headers?height=0&count=100', caller)).status, 200, path)
      }
      const said = await logged(routes.length)
      assert.equal(said.length, routes.length)
      for (const line of said) assert.match(line, /budget BULK_BUDGET: past its limit, class (range|stream|file)/)
    } finally {
      await mf.dispose()
    }
  },

  async 'a budget is asked before the store: past it, 429 where the store is not there to answer'() {
    const {mf, get} = await start({budgets: {...PLENTY, BULK_BUDGET: 1}, store: false})
    try {
      await earlyInTheMinute()
      for (const [i, path] of ['/getHeaders?height=0&count=101', '/v2/headers?height=0&count=101', '/events/stream', '/v2/tip/stream', '/headers/mainNet_0.headers'].entries()) {
        const caller = '203.0.113.' + (i + 1)
        assert.equal((await get(path, caller)).status, 500, 'no store: ' + path)
        past(await get(path, caller), path)
      }
    } finally {
      await mf.dispose()
    }
  },

  async 'the read-through above the tip draws on the allowance of its caller, before any request goes out'() {
    const {mf, get, out, logged} = await start({budgets: {...PLENTY, READ_THROUGH_BUDGET: 3}, others: [BOUND]})
    const root = '44'.repeat(32)
    const routes = [
      `/findHeaderHexForHeight?height=${TIP + 1}`,
      `/isValidRootForHeight?height=${TIP + 1}&root=${root}`,
      `/v2/header/height/${TIP + 1}`,
    ]
    // Each route once from a caller: no courier holds the header, each was asked.
    const inside = async (ask, who) => {
      for (const path of routes) {
        const before = out.length
        assert.equal((await ask(path)).status, 404, `${who}, inside its allowance: ${path}`)
        assert(out.length > before, `the couriers were asked for ${who}: ${path}`)
      }
    }
    const beyond = async (ask, who) => {
      const before = out.length
      for (const path of routes) past(await ask(path), `${who}, past its allowance: ${path}`)
      assert.equal(out.length, before, 'past the budget no request goes out')
    }
    const from = address => path => get(path, address)
    try {
      await earlyInTheMinute()
      // At the tip, and further above it than the read-through reaches: no draw.
      for (let i = 0; i < 5; i++) {
        assert.equal((await get(`/findHeaderHexForHeight?height=${TIP}`, '192.0.2.10')).status, 200)
        assert.equal((await get(`/findHeaderHexForHeight?height=${TIP + 7}`, '192.0.2.10')).status, 404)
      }
      assert.deepEqual(out, [])
      await inside(from('192.0.2.10'), 'one caller')
      await beyond(from('192.0.2.10'), 'one caller')
      await inside(from('192.0.2.11'), 'another caller')
      await inside(from('2001:db8:1:2::1'), 'a caller by its /64')
      await beyond(from('2001:db8:1:2:ffff::2'), 'the same /64')
      await inside(path => unaddressed(mf, path), 'the calls with no address')
      await beyond(path => unaddressed(mf, path), 'the calls with no address')
      await inside(from('192.0.2.12'), 'a third caller')
      assert.equal((await get(`/isValidRootForHeight?height=${TIP}&root=${'22'.repeat(32)}`, '192.0.2.10')).status, 200, 'a held height is answered')
      const said = await logged(9)
      assert.equal(said.length, 9)
      for (const line of said) assert.match(line, /budget READ_THROUGH_BUDGET: past its limit, class read-through/)
    } finally {
      await mf.dispose()
    }
  },

  async "the read-through at the example's figure: twenty-five calls with no address in a minute are answered"() {
    const entry = readFileSync('wrangler.toml', 'utf8').match(/^\[\[ratelimits\]\]\nname = "READ_THROUGH_BUDGET"\n[^[]*\[ratelimits\.simple\]\nlimit = (\d+)\nperiod = 60$/m)
    assert(entry, 'wrangler.toml sets the figure')
    const {mf} = await start({budgets: {...PLENTY, READ_THROUGH_BUDGET: Number(entry[1])}, others: [BOUND]})
    try {
      await earlyInTheMinute()
      for (let i = 1; i <= 25; i++) {
        assert.equal((await unaddressed(mf, `/findHeaderHexForHeight?height=${TIP + 1}`)).status, 404, `call ${i} of 25, no courier holds it`)
      }
    } finally {
      await mf.dispose()
    }
  },

  async 'another Worker: what its call carries, and the one budget of calls with no caller address'() {
    // echo answers the caller address it was handed. caller reaches the
    // service and echo by service binding, fetcher by a plain fetch.
    const module = script => ({modules: true, script, compatibilityDate: '2024-01-01'})
    const {mf, get, logged} = await start({
      budgets: {...PLENTY, CALLER_BUDGET: 1, BULK_BUDGET: 1, SHARED_BUDGET: 4},
      others: [
        {name: 'echo', ...module(`export default { fetch: request => new Response(String(request.headers.get('CF-Connecting-IP'))) }`)},
        {
          name: 'caller', routes: ['caller.test/*'], serviceBindings: {HEADERS: 'headers', ECHO: 'echo'},
          ...module(`export default { fetch(request, env) {
            const url = new URL(request.url)
            const to = url.pathname.startsWith('/echo') ? env.ECHO : env.HEADERS
            const target = 'https://headers.test' + url.pathname + url.search
            return request.headers.get('forward') ? to.fetch(new Request(target, request)) : to.fetch(target)
          } }`),
        },
        {
          name: 'fetcher', routes: ['fetcher.test/*'], outboundService: 'echo',
          ...module(`export default { fetch: () => fetch('https://headers.test/') }`),
        },
      ],
    })
    const via = async (host, path, headers = {}) => {
      const response = await mf.dispatchFetch(`https://${host}.test${path}`, {headers: {'CF-Connecting-IP': '192.0.2.50', ...headers}})
      return {status: response.status, body: await response.text(), headers: response.headers}
    }
    try {
      const carried = {
        binding: (await via('caller', '/echo')).body,
        forwarded: (await via('caller', '/echo', {forward: 'yes'})).body,
        fetch: (await via('fetcher', '/')).body,
      }
      console.log('worker_budgets: the caller address the local runtime hands on: ' + JSON.stringify(carried))
      assert.equal(carried.binding, 'null', 'a new request over a service binding carries none')
      assert.equal(carried.forwarded, '192.0.2.50', "a request forwarded over a binding carries its own caller's")
      assert.equal(carried.fetch, 'null', 'a plain fetch carries none here')

      await earlyInTheMinute()
      // Four calls with no address, two of them ranges: the shared budget alone.
      for (const path of ['/currentHeight', '/getHeaders?height=0&count=101', '/getHeaders?height=0&count=101', '/currentHeight']) {
        assert.equal((await via('caller', path)).status, 200, path)
      }
      past(await via('caller', '/currentHeight'), 'the shared budget has an end')
      assert.equal((await get('/currentHeight', '192.0.2.51')).status, 200, 'a caller with an address has its own')
      const said = await logged(1)
      assert.equal(said.length, 1)
      assert.match(said[0], /budget SHARED_BUDGET: past its limit, class read/)
    } finally {
      await mf.dispose()
    }
  },

  async 'no binding configured: every request is answered, one line an isolate names each binding'() {
    const {mf, get, logged} = await start({})
    try {
      for (let i = 0; i < 3; i++) {
        const answer = await get('/currentHeight', '192.0.2.60')
        assert.equal(answer.status, 200)
        assert.equal(answer.body, `{"status":"success","value":${TIP}}`)
        assert.equal((await get('/getHeaders?height=0&count=101', '192.0.2.60')).status, 200)
        assert.equal((await get(`/findHeaderHexForHeight?height=${TIP + 1}`, '192.0.2.60')).status, 404)
      }
      const said = await logged(4) // waits for a fourth, which never comes
      assert.equal(said.length, 3, 'one line for each absent binding')
      for (const name of ['CALLER_BUDGET', 'BULK_BUDGET', 'READ_THROUGH_BUDGET']) {
        assert.equal(said.filter(l => l.includes(`budget ${name}: no such binding; request served`)).length, 1, name)
      }
    } finally {
      await mf.dispose()
    }
  },

  async 'a binding whose call fails: the route answers, one line names the binding'() {
    const {mf, get, logged, lines} = await start({
      wrapped: {CALLER_BUDGET: {scriptName: 'broken'}},
      others: [{
        name: 'broken', modules: true,
        script: `class Ratelimit { async limit({key}) { throw new Error('no count for ' + key) } }
          export default () => new Ratelimit()`,
      }],
    })
    try {
      assert.equal((await get('/currentHeight', '192.0.2.61')).status, 200)
      const said = await logged(1)
      assert.equal(said.length, 1)
      assert.match(said[0], /budget CALLER_BUDGET: the binding did not answer; request served/)
      assert(!lines.join('').includes('192.0.2.61'), 'no line carries a caller address')
    } finally {
      await mf.dispose()
    }
  },

  async 'a binding that never answers: the route answers inside 2 s, a line names the binding'() {
    const {mf, get, logged} = await start({
      wrapped: {CALLER_BUDGET: {scriptName: 'silent'}, BULK_BUDGET: {scriptName: 'silent'}},
      others: [{
        name: 'silent', modules: true,
        script: `class Ratelimit { limit() { return new Promise(() => {}) } }
          export default () => new Ratelimit()`,
      }],
    })
    try {
      // The Worker is up before the clock starts: a preflight draws on no budget.
      assert.equal((await get('/currentHeight', '192.0.2.62', {method: 'OPTIONS'})).status, 204)
      for (const path of ['/currentHeight', '/getHeaders?height=0&count=101']) {
        const answer = await Promise.race([
          get(path, '192.0.2.62'),
          pause(2000).then(() => ({status: 'no answer within 2 s'})),
        ])
        assert.equal(answer.status, 200, `${path}: ${answer.status}`)
      }
      const said = await logged(3)
      assert.equal(said.length, 3, 'a line for each count that had no answer')
      for (const line of said) assert.match(line, /budget (CALLER|BULK)_BUDGET: the binding did not answer; request served/)
    } finally {
      await mf.dispose()
    }
  },
}

let failed = 0
for (const [name, check] of Object.entries(checks)) {
  try {
    await check()
    console.log('ok: ' + name)
  } catch (error) {
    failed++
    console.log(`FAILED: ${name}\n  ${String(error.message).split('\n').slice(0, 8).join('\n  ')}`)
  }
}
if (failed) {
  console.log(`worker_budgets: ${failed} of ${Object.keys(checks).length} checks failed`)
  process.exitCode = 1
} else {
  console.log('worker_budgets: every budget holds on the compiled Worker')
}
