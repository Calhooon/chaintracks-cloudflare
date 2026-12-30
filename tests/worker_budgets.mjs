// The request budgets on the compiled Worker, over the platform's rate
// limiting bindings as the local runtime carries them: a caller inside each
// budget and past it, a call that carries no caller address, a binding that is
// absent, one whose call fails and one that never answers; and the one call for
// the headers of many heights, its answers and its count; and the answers the
// edge keeps, each the answer to its own question. Small limits stand in for the figures of wrangler.toml, but where a check names the example's.
// Fully local; no deploy.
import assert from 'node:assert/strict'
import { createHash } from 'node:crypto'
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
// `courier` answers a request that leaves the service, or nothing: a 503.
async function start({budgets, store = true, tip = true, wrapped, others = [], vars = {}, courier = () => undefined}) {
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
      bindings: {CHAIN_EVENT_FEED: process.env.CHAIN_EVENT_FEED ?? '1', CHAIN: 'main', ADMIN_TOKEN: 'local', ...vars},
      ...(store ? {d1Databases: ['DB'], r2Buckets: ['BULK_HEADERS']} : {}),
      ...(budgets ? {ratelimits: limits(budgets)} : {}),
      ...(wrapped ? {wrappedBindings: wrapped} : {}),
      outboundService: request => {
        out.push(request.url)
        return courier(new URL(request.url)) ?? new Response('unavailable', {status: 503})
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
    if (tip) await db.batch([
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
  script: `export default { async fetch(request, env) {
    const url = new URL(request.url)
    const init = request.method === 'POST' ? {method: 'POST', body: await request.text()} : {}
    const zone = request.headers.get('CF-Worker')
    if (zone) init.headers = {'CF-Worker': zone}
    return env.HEADERS.fetch('https://headers.test' + url.pathname + url.search, init)
  } }`,
}
const unaddressed = async (mf, path, init) => {
  const response = await mf.dispatchFetch('https://bound.test' + path, init)
  return {status: response.status, body: await response.text(), headers: response.headers}
}

// The one call for the headers of many heights.
const MANY = '/findHeaderHexForHeights'
const asking = heights => ({method: 'POST', body: JSON.stringify({heights})})

// Active headers at the heights 0 through `last`, but the tip's (held already)
// and those of `without`, where an inactive row stands.
async function hold(mf, last, without = []) {
  const db = await mf.getD1Database('DB', 'headers')
  await db.prepare(`WITH RECURSIVE seq(h) AS (SELECT 0 UNION ALL SELECT h + 1 FROM seq WHERE h < ?1)
    INSERT INTO headers (previous_hash,height,is_active,is_chain_tip,hash,chain_work,version,merkle_root,time,bits,nonce)
    SELECT printf('%064x', h + 1000000), h, h NOT IN (SELECT value FROM json_each(?2)), 0, printf('%064x', h + 1000001), printf('%064x', h),
      536870912, printf('%064x', h * 7919 + 5000000), 1231006505 + h, 486604799, h * 3000000 FROM seq WHERE h <> ?3`)
    .bind(last, JSON.stringify(without), TIP).run()
  return db
}

// The root and the hash `hold` gives the header at `h`, and a root question.
const heldRoot = h => (h * 7919 + 5000000).toString(16).padStart(64, '0')
const heldHash = h => (h + 1000001).toString(16).padStart(64, '0')
const rootAsked = (height, root) => `/isValidRootForHeight?height=${height}&root=${encodeURIComponent(root)}`
const VALID = '{"status":"success","value":true}'
const NOT_VALID = '{"status":"success","value":false}'

// Texts that are not 64 hexadecimal characters, plain and percent-encoded:
// the parts of an address at `h`, and a root with a character more, less or
// other.
function notHex64(h) {
  const [root, hash, up] = [heldRoot(h), heldHash(h), '..']
  const relative = [
    [up, h, root],
    [up, up, 'v1', 'height', h], [up, up, 'v2', 'height', h], [up, up, 'v2', 'height', h + '.bin'],
    [up, up, 'v1', 'hash', hash], [up, up, 'v2', 'hash', hash], [up, up, 'v2', 'hash', hash + '.bin'],
    [up, up, 'v1', 'range', h - 1, 3], [up, up, 'v2', 'range', h - 1, 3], [up, up, 'v2', 'range', h - 1, 3 + '.bin'],
  ]
  const encoded = part => part === up ? '%2e%2e' : part
  return [
    ...relative.flatMap(parts => [
      parts.join('/'), parts.map(encoded).join('/'), parts.join('%2F'), parts.map(encoded).join('%2F'), parts.join('\\'),
    ]),
    '', 'ab', root.slice(1), root + '0', root.slice(1) + 'g', 'é'.repeat(32), ' '.repeat(64),
    ...['/', '/.', '?', '?a=b', '#', '#a', '%', '%20', ' '].map(end => root + end),
  ]
}

// The questions at `h` whose answers the edge keeps, each with its address.
const NAMED = 'x-edge-address'
const keptQuestions = h => [
  [rootAsked(h, heldRoot(h)), `root/${h}/${heldRoot(h)}`],
  [`/findHeaderHexForHeight?height=${h}`, `v1/height/${h}`],
  [`/v2/header/height/${h}`, `v2/height/${h}`],
  [`/v2/header/height/${h}.bin`, `v2/height/${h}.bin`],
  [`/findHeaderHexForBlockHash?hash=${heldHash(h)}`, `v1/hash/${heldHash(h)}`],
  [`/v2/header/hash/${heldHash(h)}`, `v2/hash/${heldHash(h)}`],
  [`/v2/header/hash/${heldHash(h)}.bin`, `v2/hash/${heldHash(h)}.bin`],
  [`/getHeaders?height=${h - 1}&count=3`, `v1/range/${h - 1}/3`],
  [`/v2/headers?height=${h - 1}&count=3`, `v2/range/${h - 1}/3`],
  [`/v2/headers.bin?height=${h - 1}&count=3`, `v2/range/${h - 1}/3.bin`],
].map(([path, address]) => ({path, address: 'https://headers.test/__edge/2/' + address}))

// The service with the edge on and settled heights held, and the cache it
// keeps answers in: `ask` a question, `entry` reads an address, `keep` writes
// `bytes` there as a settled answer with these `named` headers.
async function startKept() {
  const {mf} = await start({budgets: PLENTY, vars: {HEADER_EDGE_DEPTH: '400'}})
  const db = await hold(mf, 1100)
  await db.batch([
    db.prepare('UPDATE headers SET is_chain_tip = 0 WHERE height = ?').bind(TIP),
    db.prepare('UPDATE headers SET is_chain_tip = 1 WHERE height = 1100'),
  ])
  const cache = (await mf.getCaches()).default
  const read = async response => ({
    status: response.status, bytes: Buffer.from(await response.arrayBuffer()), headers: Object.fromEntries(response.headers),
  })
  return {
    mf,
    ask: async (path, init = {}) => read(await mf.dispatchFetch('https://headers.test' + path, {...init, headers: {'CF-Connecting-IP': '192.0.2.93'}})),
    entry: async address => {
      const found = await cache.match(address)
      assert(found, 'kept at ' + address)
      return read(found)
    },
    keep: async (address, bytes, type, named) => {
      const headers = [['content-type', type], ['cache-control', 'public, max-age=86400'], ['cache-tag', 'h-7,hb-0']]
      await cache.put(address, new Response(bytes, {headers: [...headers, ...named.map(value => [NAMED, value])]}))
    },
  }
}

// An answer of the same shape as `bytes`, and not the same answer.
function another(bytes, type) {
  if (type !== 'application/json') return Buffer.concat([Buffer.from([bytes[0] ^ 1]), bytes.subarray(1)])
  const {status, value} = JSON.parse(bytes)
  const changed = typeof value === 'boolean' ? !value
    : typeof value === 'string' ? 'ff' + value.slice(2) : {...value, nonce: value.nonce + 1}
  return Buffer.from(JSON.stringify({status, value: changed}))
}

// The 80 bytes of the header the single route answers, as hex.
function frame(header) {
  const number = n => { const b = Buffer.alloc(4); b.writeUInt32LE(n); return b }
  const reversed = hash => Buffer.from(hash, 'hex').reverse()
  return Buffer.concat([number(header.version), reversed(header.previousHash), reversed(header.merkleRoot),
    number(header.time), number(header.bits), number(header.nonce)]).toString('hex')
}

// The real run 886001..=888000 (src/testdata/README.md), stored through the
// service's own ingest up to REAL_TIP; a courier holds the heights of `holds`.
const FIRST = 886001
const ANCHOR = 886147
const REAL_TIP = 886200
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
async function startReal(budgets, holds) {
  const asked = [] // the heights the courier was asked for, in order
  const service = await start({
    budgets, tip: false,
    vars: {CHECKPOINTS: `${ANCHOR}:${hashOf(ANCHOR)}`, ARCADE_URL: 'https://arcade.test', BITAILS_URL: 'https://bitails.test'},
    courier: url => {
      const at = url.hostname === 'arcade.test' && url.pathname.match(/\/header\/height\/(\d+)$/)
      if (!at) return undefined
      asked.push(+at[1])
      return holds.has(+at[1]) ? new Response(JSON.stringify(fields(+at[1])), {headers: {'content-type': 'application/json'}}) : undefined
    },
  })
  const stored = await service.get(`/admin/ingest?start=${FIRST}`, undefined, {
    method: 'POST', headers: {Authorization: 'Bearer local'}, body: run.subarray(0, (REAL_TIP - FIRST + 1) * 80).toString('hex'),
  })
  assert.equal(stored.status, 200, stored.body)
  // One call for `heights`: 200, and exactly the headers of `held`.
  const many = async (address, heights, held, what) => {
    const answer = await service.get(MANY, address, asking(heights))
    assert.equal(answer.status, 200, `${what}: ${answer.body}`)
    const value = held.map(height => ({height, hex: raw(height).toString('hex')}))
    assert.deepEqual(JSON.parse(answer.body), {status: 'success', value}, what)
  }
  // The tip's height, once it is `height` (or 10 s passed).
  const landed = async height => {
    let tip
    for (let i = 0; i < 100; i++) {
      tip = JSON.parse((await service.get('/currentHeight', '192.0.2.99')).body).value
      if (tip === height) break
      await pause(100)
    }
    assert.equal(tip, height, 'the headers read through landed')
  }
  return {...service, asked, many, landed}
}

// The address the platform gives a Worker's request to another zone.
const WORKERS = '2a06:98c0:3600::103'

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

  async 'the headers of many heights: each held height once, ascending, byte for byte as the single route gives it'() {
    const {mf, get, out} = await start({budgets: {...PLENTY, CALLER_BUDGET: 5000}})
    try {
      await hold(mf, 1100, [50])
      const single = async height => {
        const answer = await get(`/findHeaderHexForHeight?height=${height}`, '192.0.2.80')
        assert.equal(answer.status, 200, `the single route, ${height}`)
        return {height, hex: frame(JSON.parse(answer.body).value)}
      }
      const many = async heights => {
        const answer = await get(MANY, '192.0.2.80', asking(heights))
        assert.equal(answer.status, 200, answer.body)
        assert.equal(answer.headers.get('content-type'), 'application/json')
        assert.equal(answer.headers.get('access-control-allow-origin'), '*')
        return answer.body
      }
      const success = value => JSON.stringify({status: 'success', value})

      // Any order, repeats, a height with no active header, heights above the
      // tip's and above any chain's.
      const some = []
      for (const height of [0, 7, TIP, 1100]) some.push(await single(height))
      assert.equal(await many([1100, 7, 50, 0, 7, TIP, 1101, 4294967296, 9007199254740991, 1100]), success(some))
      assert.equal(await many([7]), success([some[1]]))
      assert.equal(await many([50]), success([]), 'none held: an empty list, never an error')
      assert.equal(await many([TIP + 1001]), success([]), 'and no courier is asked')
      assert.deepEqual(out, [])
      const range = JSON.parse((await get('/getHeaders?height=7&count=1', '192.0.2.80')).body).value
      assert.equal(some[1].hex, range, "the range route's 80 bytes")

      // 1,000 heights, each compared.
      const thousand = Array.from({length: 1000}, (_, i) => 1099 - i)
      const all = JSON.parse(await many(thousand)).value
      assert.equal(all.length, 1000)
      assert.deepEqual(all.map(v => v.height), [...thousand].reverse())
      for (const i of [0, 1, 250, 999]) assert.deepEqual(all[i], await single(all[i].height))
      for (const {hex} of all) assert.match(hex, /^[0-9a-f]{160}$/)
      assert.equal((await get(MANY, '192.0.2.80')).status, 404, 'another method')
    } finally {
      await mf.dispose()
    }
  },

  async 'the headers of many heights: a body of another shape, an empty list and 1,001 heights are a 400'() {
    const {mf, get} = await start({budgets: PLENTY})
    try {
      const refused = '{"code":"ERR_INVALID_HEIGHTS","description":"The body must be {\\"heights\\":[...]} with 1 to 1000 non-negative integers.","status":"error"}'
      const bodies = [
        undefined, '', 'x', '[]', '[[7]]', '7', 'null', '{}', '{"heights":[7]', '{"height":[7]}',
        '{"heights":7}', '{"heights":null}', '{"heights":[]}', '{"heights":["7"]}', '{"heights":[7,-1]}',
        '{"heights":[7.5]}', '{"heights":[null]}', '{"heights":[[7]]}',
        asking(Array.from({length: 1001}, (_, i) => i)).body,
        asking(Array(1001).fill(7)).body,
        `{"heights":[7${' '.repeat(65536)}]}`,
      ]
      for (const body of bodies) {
        const answer = await get(MANY, '192.0.2.81', {method: 'POST', body})
        const what = String(body).slice(0, 40)
        assert.equal(answer.status, 400, what)
        assert.deepEqual(JSON.parse(answer.body), JSON.parse(refused), what)
        assert.equal(answer.headers.get('access-control-allow-origin'), '*', what)
      }
      assert.equal((await get(MANY, '192.0.2.81', asking(Array(1000).fill(TIP)))).status, 200, '1,000, repeats among them')
    } finally {
      await mf.dispose()
    }
  },

  async 'the headers of many heights: a heights of any nesting is answered as the route\'s 400'() {
    const {mf, get} = await start({budgets: PLENTY})
    try {
      await hold(mf, 1100)
      for (const depth of [1, 10, 100, 1000, 8000]) {
        let nested = '7'
        for (let i = 0; i < depth; i++) nested = `[{"a":${nested}}]`
        const named = JSON.stringify({list: '['.repeat(depth)})
        for (const body of [`{"heights":${nested}}`, `{"heights":${named}}`]) {
          assert(body.length < 65536, "inside the route's bound")
          const answer = await get(MANY, '192.0.2.84', {method: 'POST', body})
          const what = `${depth}: ${body.slice(0, 40)}`
          assert.equal(answer.status, 400, what)
          assert.equal(JSON.parse(answer.body).code, 'ERR_INVALID_HEIGHTS', what)
        }
      }
      const kept = await get(MANY, '192.0.2.84', {method: 'POST', body: `{"other":[{"a":[1.5]}],"heights":[8],"heights":[${TIP}]}`})
      assert.equal(kept.status, 200, 'another member, and the last of a repeated one')
      assert.deepEqual(JSON.parse(kept.body).value.map(v => v.height), [TIP])
    } finally {
      await mf.dispose()
    }
  },

  async 'the headers of many heights: the one statement reads rows in proportion to the heights asked'() {
    const statement = readFileSync('src/storage.rs', 'utf8').match(/const SQL_ACTIVE_HEADERS_AT: &str =\s*"([^"]+)";/)
    assert(statement, 'src/storage.rs names the statement')
    const {mf} = await start({budgets: PLENTY})
    try {
      const db = await hold(mf, 5000)
      const read = {}
      for (const n of [1, 10, 1000]) {
        const {results, meta} = await db.prepare(statement[1]).bind(JSON.stringify(Array.from({length: n}, (_, i) => i * 5))).all()
        assert.equal(results.length, n)
        read[n] = meta.rows_read
      }
      console.log('worker_budgets: rows read for 1, 10 and 1,000 heights of 5,001 held: ' + JSON.stringify(read))
      for (const n of [1, 10, 1000]) assert(read[n] >= n && read[n] <= 3 * n + 3, `${read[n]} rows for ${n} heights`)
    } finally {
      await mf.dispose()
    }
  },

  async 'the headers of many heights: a call counts once, against the budget a single read counts against'() {
    const {mf, get, logged} = await start({budgets: {...PLENTY, CALLER_BUDGET: 3, SHARED_BUDGET: 3, BULK_BUDGET: 1, READ_THROUGH_BUDGET: 1}, others: [BOUND]})
    const heights = Array.from({length: 1000}, (_, i) => i)
    const single = `/findHeaderHexForHeight?height=${TIP}`
    try {
      await hold(mf, 1100)
      await earlyInTheMinute()
      const from = address => (path, init) => get(path, address, init)
      const bound = (path, init) => unaddressed(mf, path, init)
      for (const [ask, who] of [[from('192.0.2.82'), 'a caller'], [bound, 'the calls with no address']]) {
        for (let i = 0; i < 3; i++) {
          const answer = await ask(MANY, asking(heights))
          assert.equal(answer.status, 200, `${who}, call ${i + 1} of 3`)
          assert.equal(JSON.parse(answer.body).value.length, 1000)
        }
        past(await ask(MANY, asking(heights)), who)
        past(await ask(single), `${who}: the single read draws on the same budget`)
      }
      for (let i = 0; i < 3; i++) assert.equal((await get(single, '192.0.2.83')).status, 200)
      past(await get(MANY, '192.0.2.83', asking([TIP])), 'three single reads spend it the same')
      const said = await logged(5)
      assert.equal(said.length, 5)
      for (const line of said) assert.match(line, /budget (CALLER|SHARED)_BUDGET: past its limit, class read/)
    } finally {
      await mf.dispose()
    }
  },

  async 'the headers of many heights: a height the edge holds is answered from it, a longer call from the store'() {
    const {mf, get} = await start({budgets: PLENTY, vars: {HEADER_EDGE_DEPTH: '400'}})
    try {
      const db = await hold(mf, 1100)
      await db.batch([
        db.prepare('UPDATE headers SET is_chain_tip = 0 WHERE height = ?').bind(TIP),
        db.prepare('UPDATE headers SET is_chain_tip = 1 WHERE height = 1100'),
      ])
      const kept = await get('/findHeaderHexForHeight?height=7', '192.0.2.84')
      assert.equal(kept.headers.get('cache-control'), 'public, max-age=86400', 'a settled height is kept')
      const hex = frame(JSON.parse(kept.body).value)
      // The store no longer serves it: what answers now is the edge's copy.
      await db.prepare('UPDATE headers SET is_active = 0 WHERE height = 7').run()
      const many = async heights => JSON.parse((await get(MANY, '192.0.2.84', asking(heights))).body).value
      assert.deepEqual(await many([7]), [{height: 7, hex}])
      const mixed = await many([8, 7, 6])
      assert.deepEqual(mixed.map(v => v.height), [6, 7, 8])
      assert.equal(mixed[1].hex, hex)
      const upTo = n => Array.from({length: n}, (_, i) => i)
      assert.equal((await many(upTo(36))).length, 36, 'at most 36 heights: the edge is asked')
      assert.equal((await many([...upTo(36), 7, 7])).length, 36, 'repeats count once')
      assert.equal((await many(upTo(37))).length, 36, 'more: the store answers for them all')
    } finally {
      await mf.dispose()
    }
  },

  async 'the headers of many heights: heights just above the tip are read through once for the call'() {
    const T = REAL_TIP
    const {mf, get, out, asked, many, landed} = await startReal(
      {...PLENTY, CALLER_BUDGET: 3, READ_THROUGH_BUDGET: 1}, new Set([1, 2, 3, 4, 5].map(n => T + n)))
    try {
      await earlyInTheMinute()
      const caller = '192.0.2.86'
      await many(caller, [T + 5, T, T + 1], [T, T + 1, T + 5], 'the tip, one and five above it')
      assert.deepEqual(asked, [1, 2, 3, 4, 5].map(n => T + n), 'one read-through: each height above the tip asked for once')
      await landed(T + 5)
      out.length = 0
      await many(caller, [T + 5, T, T + 1], [T, T + 1, T + 5], 'the same heights again')
      await many(caller, [T, T + 5 + 7], [T], 'a height past the bound')
      assert.deepEqual(out, [], 'neither asks a courier')
      past(await get(MANY, caller, asking([T])), 'three calls were three counts')
    } finally {
      await mf.dispose()
    }
  },

  async 'the headers of many heights: past the read-through budget a height above the tip is absent, the call answered'() {
    const T = REAL_TIP
    const holds = new Set()
    const {mf, get, out, many, logged} = await startReal({...PLENTY, CALLER_BUDGET: 3, READ_THROUGH_BUDGET: 1}, holds)
    try {
      await earlyInTheMinute()
      const caller = '192.0.2.87'
      assert.equal((await get(`/findHeaderHexForHeight?height=${T + 1}`, caller)).status, 404, 'the allowance of one, spent by the single route')
      holds.add(T + 1)
      out.length = 0
      await many(caller, [T, T + 1], [T], 'past the budget')
      assert.deepEqual(out, [], 'no courier is asked')
      const said = await logged(1)
      assert.equal(said.length, 1, 'the call drew on the read-through budget')
      assert.match(said[0], /budget READ_THROUGH_BUDGET: past its limit, class read-through/)
      await many(caller, [T], [T], 'the third call')
      past(await get(MANY, caller, asking([T])), 'one count a call')
      await many('192.0.2.88', [T, T + 1], [T, T + 1], 'another caller has its own allowance')
    } finally {
      await mf.dispose()
    }
  },

  async 'the headers of many heights: a height past the bound causes no read-through, one no courier holds is absent'() {
    const T = REAL_TIP
    const holds = new Set()
    const {mf, get, out, asked, many, logged} = await startReal({...PLENTY, CALLER_BUDGET: 3, READ_THROUGH_BUDGET: 1}, holds)
    try {
      await earlyInTheMinute()
      const caller = '192.0.2.89'
      await many(caller, [T, T + 7], [T], 'seven above the tip')
      await many(caller, [T, T - 1, T + 1000], [T - 1, T], 'far above it')
      assert.deepEqual(out, [], 'no courier is asked')
      await many(caller, [T, T + 2, T + 7], [T], 'no courier holds it')
      assert.deepEqual([...new Set(asked)], [T + 1], 'asked from the tip on, to the first height no courier holds')
      past(await get(MANY, caller, asking([T])), 'one count a call')
      // The highest height inside the bound sets how far it reads; what the
      // couriers hold below it is answered.
      asked.length = 0
      holds.add(T + 1)
      await many('192.0.2.90', [T + 7, T + 6, T + 1], [T + 1], 'the first is held, the sixth is not')
      assert.deepEqual([...new Set(asked)], [T + 1, T + 2])
      assert.equal((await logged(1)).length, 1, 'the caller budget alone refused a call')
    } finally {
      await mf.dispose()
    }
  },

  async "a caller from another zone's Worker is counted by its zone, on every budget of a caller"() {
    const {mf, get} = await start({budgets: {...PLENTY, CALLER_BUDGET: 3, BULK_BUDGET: 1, READ_THROUGH_BUDGET: 1}})
    const from = (zone, path = '/currentHeight', init = {}) => get(path, WORKERS, {...init, headers: {'CF-Worker': zone}})
    try {
      await earlyInTheMinute()
      for (let i = 0; i < 3; i++) assert.equal((await from('one.example')).status, 200)
      past(await from('one.example'), 'one zone')
      past(await from('One.Example'), 'the same zone, whatever the case')
      assert.equal((await from('two.example')).status, 200, 'another zone has its own')
      // What is no host name is counted by the address, all together.
      for (const zone of ['no host', 'under_score.example', 'a'.repeat(254)]) assert.equal((await from(zone)).status, 200)
      past(await get('/currentHeight', WORKERS), 'by the address')

      const range = '/getHeaders?height=0&count=101'
      assert.equal((await from('three.example', range)).status, 200)
      past(await from('three.example', range), 'ranges')
      assert.equal((await from('four.example', range)).status, 200)
      const above = `/findHeaderHexForHeight?height=${TIP + 1}`
      assert.equal((await from('five.example', above)).status, 404)
      past(await from('five.example', above), 'the read-through')
      assert.equal((await from('six.example', above)).status, 404)
    } finally {
      await mf.dispose()
    }
  },

  async 'the zone is read beside that one address alone'() {
    const {mf, get} = await start({budgets: {...PLENTY, CALLER_BUDGET: 2, SHARED_BUDGET: 2}, others: [BOUND]})
    try {
      await earlyInTheMinute()
      const headers = zone => ({headers: {'CF-Worker': zone}})
      for (const address of ['192.0.2.85', '2001:db8:1:4::1', '2a06:98c0:3600::104']) {
        for (const zone of ['one.example', 'two.example']) assert.equal((await get('/currentHeight', address, headers(zone))).status, 200)
        past(await get('/currentHeight', address, headers('three.example')), address)
      }
      for (const zone of ['one.example', 'two.example']) assert.equal((await unaddressed(mf, '/currentHeight', headers(zone))).status, 200)
      past(await unaddressed(mf, '/currentHeight', headers('three.example')), 'no address: the shared key')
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

  async 'a kept answer is the answer to its own question'() {
    const LAST = 1100
    const services = []
    // The same headers, the edge off and on: an answer's status, bytes and lifetime.
    const serving = async vars => {
      const service = await start({budgets: PLENTY, vars})
      services.push(service)
      const db = await hold(service.mf, LAST)
      await db.batch([
        db.prepare('UPDATE headers SET is_chain_tip = 0 WHERE height = ?').bind(TIP),
        db.prepare('UPDATE headers SET is_chain_tip = 1 WHERE height = ?').bind(LAST),
      ])
      return async ([path, init = {}]) => {
        const response = await service.mf.dispatchFetch('https://headers.test' + path, {...init, headers: {'CF-Connecting-IP': '192.0.2.90'}})
        const bytes = Buffer.from(await response.arrayBuffer()).toString('hex')
        return {status: response.status, bytes, control: response.headers.get('cache-control')}
      }
    }
    try {
      const store = await serving({})
      const edge = await serving({HEADER_EDGE_DEPTH: '400'})
      const honest = h => [
        [rootAsked(h, heldRoot(h))],
        [`/findHeaderHexForHeight?height=${h}`],
        [`/v2/header/height/${h}`],
        [`/v2/header/height/${h}.bin`],
        [`/findHeaderHexForBlockHash?hash=${heldHash(h)}`],
        [`/v2/header/hash/${heldHash(h)}`],
        [`/v2/header/hash/${heldHash(h)}.bin`],
        [`/getHeaders?height=${h - 1}&count=3`],
        [`/v2/headers?height=${h - 1}&count=3`],
        [`/v2/headers.bin?height=${h - 1}&count=3`],
        [MANY, asking([h])],
      ]
      const same = async (question, before) => {
        const answer = await edge(question)
        const truth = await store(question)
        assert.equal(answer.status, 200, question[0])
        assert.deepEqual([answer.status, answer.bytes], [truth.status, truth.bytes], question[0])
        if (before) assert.deepEqual(answer, before, question[0])
        return answer
      }
      // The questions at the first height are asked before and after, those at
      // the two others after alone.
      const [FIRST_ASKED, AT, LATER] = [7, 8, 9]
      const before = []
      for (const question of honest(FIRST_ASKED)) before.push(await same(question))
      assert.equal(Buffer.from(before[0].bytes, 'hex').toString(), VALID, 'an honest root')
      for (const text of [FIRST_ASKED, AT, LATER].flatMap(notHex64)) {
        const answer = await edge([rootAsked(AT, text)])
        assert.equal(answer.status, 200, text)
        assert.equal(Buffer.from(answer.bytes, 'hex').toString(), NOT_VALID, text)
        assert.equal(answer.control, 'public, max-age=86400', text)
      }
      for (const [i, question] of honest(FIRST_ASKED).entries()) await same(question, before[i])
      for (const question of [...honest(AT), ...honest(LATER)]) await same(question)
    } finally {
      for (const {mf} of services) await mf.dispose()
    }
  },

  async 'a root that is not 64 hexadecimal characters is answered and not kept'() {
    const texts = notHex64(7)
    const {mf, get} = await start({budgets: PLENTY, vars: {HEADER_EDGE_DEPTH: '400'}})
    try {
      const db = await hold(mf, 1100, [5])
      await db.batch([
        db.prepare('UPDATE headers SET is_chain_tip = 0 WHERE height = ?').bind(TIP),
        db.prepare('UPDATE headers SET is_chain_tip = 1 WHERE height = 1100'),
      ])
      // No active header at the height: the route's 404, whatever the root.
      const absent = await get(rootAsked(5, heldRoot(5)), '192.0.2.91')
      assert.equal(absent.status, 404)
      for (const text of texts) {
        assert.equal((await get(rootAsked(8, text), '192.0.2.91')).body, NOT_VALID, text)
        const answer = await get(rootAsked(5, text), '192.0.2.91')
        assert.deepEqual([answer.status, answer.body], [404, absent.body], text)
      }
      // The store no longer serves the height: an answer kept would still be given.
      await db.prepare('UPDATE headers SET is_active = 0 WHERE height = 8').run()
      for (const text of texts) assert.equal((await get(rootAsked(8, text), '192.0.2.91')).status, 404, text)
    } finally {
      await mf.dispose()
    }
    // A height just above the tip, read through.
    const fresh = await startReal({...PLENTY}, new Set([REAL_TIP + 1]))
    try {
      const answer = await fresh.get(rootAsked(REAL_TIP + 1, texts[0]), '192.0.2.92')
      assert.deepEqual([answer.status, answer.body, answer.headers.get('cache-control')], [200, NOT_VALID, 'no-cache'])
    } finally {
      await fresh.mf.dispose()
    }
  },

  async 'odd text in a root question keeps nothing, and the true roots beside it answer true before and after'() {
    const {mf, ask, entry} = await startKept()
    const question = (height, query) => `/isValidRootForHeight?height=${height}&${query}`
    const fresh = answer => !('cf-cache-status' in answer.headers)
    const kept = answer => answer.headers['cf-cache-status'] === 'HIT'
    const says = (answer, body, what) => assert.deepEqual([answer.status, String(answer.bytes)], [200, body], what)
    const own = h => `https://headers.test/__edge/2/root/${h}/${heldRoot(h)}`
    // Each query as it is sent, at the height `h`; `to` is a neighbour's.
    const shapes = {
      'a path step': (h, to) => `root=../${to}/${heldRoot(to)}`,
      'a path step from the top': (h, to) => `root=../../root/${to}/${heldRoot(to)}`,
      'a path step with backslashes': (h, to) => `root=..\\${to}\\${heldRoot(to)}`,
      'a percent-encoded path step': (h, to) => `root=%2e%2e%2f${to}%2f${heldRoot(to)}`,
      'a path step percent-encoded twice': (h, to) => `root=%252e%252e%252f${to}%252f${heldRoot(to)}`,
      'a character short': h => `root=${heldRoot(h).slice(1)}`,
      'a character long': h => `root=${heldRoot(h)}0`,
      'a character that is not hexadecimal': h => `root=${heldRoot(h).slice(0, 63)}g`,
      'a 0x before 62 characters': h => `root=0x${heldRoot(h).slice(2)}`,
      'an empty value': () => 'root=',
      'a name with no value': () => 'root',
      'a repeated parameter, odd text then the true root': (h, to) => `root=../${to}/${heldRoot(to)}&root=${heldRoot(h)}`,
      'a repeated parameter, an empty value then the true root': h => `root=&root=${heldRoot(h)}`,
    }
    try {
      const odd = []
      for (const [i, [what, query]] of Object.entries(shapes).entries()) {
        // The height below is asked before and after, the one above after alone.
        const [below, at, above] = [10, 11, 12].map(h => h + 4 * i)
        says(await ask(rootAsked(below, heldRoot(below))), VALID, `before ${what}`)
        for (const to of [below, above]) {
          const path = question(at, query(at, to))
          odd.push([what, path])
          for (const time of ['asked', 'asked again']) {
            const answer = await ask(path)
            says(answer, NOT_VALID, `${what}, ${time}`)
            assert(fresh(answer), `${what}, ${time}: answered from the store`)
          }
        }
        const after = await ask(rootAsked(below, heldRoot(below)))
        says(after, VALID, `after ${what}`)
        assert(kept(after), `after ${what}: the kept answer`)
        for (const h of [at, above]) {
          const first = await ask(rootAsked(h, heldRoot(h)))
          says(first, VALID, `after ${what}, first asked`)
          assert(fresh(first), `after ${what}: nothing stood at the address of ${h}`)
        }
      }
      // The store no longer serves these heights: only a kept answer is given.
      const db = await mf.getD1Database('DB', 'headers')
      await db.prepare('UPDATE headers SET is_active = 0 WHERE height BETWEEN 10 AND 99').run()
      for (const [what, path] of odd) assert.equal((await ask(path)).status, 404, `${what}: no answer was kept`)
      says(await ask(rootAsked(11, heldRoot(11))), VALID, 'the true root beside them was kept')

      // A root in upper case is the same question as in lower case; the first
      // of a repeated parameter is the question.
      const upper = heldRoot(200).toUpperCase()
      assert.notEqual(upper, heldRoot(200))
      for (const [h, path] of [[200, rootAsked(200, upper)], [201, question(201, `root=${heldRoot(201)}&root=../202/${heldRoot(202)}`)]]) {
        const first = await ask(path)
        says(first, VALID, path)
        assert(fresh(first), path)
        says(await entry(own(h)), VALID, `kept at its own address: ${path}`)
        const plain = await ask(rootAsked(h, heldRoot(h)))
        says(plain, VALID, path)
        assert(kept(plain), path)
      }
      says(await ask(rootAsked(202, heldRoot(202))), VALID, 'the height the second value names')
    } finally {
      await mf.dispose()
    }
  },

  async 'a kept answer names its own question'() {
    const {mf, ask, entry, keep} = await startKept()
    // What the connection and the clock write is no part of an answer.
    const carried = ({headers}) => Object.fromEntries(Object.entries(headers).filter(([name]) =>
      !['age', 'date', 'connection', 'keep-alive', 'content-length', 'content-encoding', 'mf-content-encoding', 'transfer-encoding'].includes(name)))
    try {
      for (const {path, address} of keptQuestions(7)) {
        const first = await ask(path)
        assert.equal(first.status, 200, path)
        assert.equal(first.headers['cache-control'], 'public, max-age=86400', path)
        const kept = await entry(address)
        assert.equal(kept.headers[NAMED], address, path)
        const second = await ask(path)
        assert.equal(second.headers['cf-cache-status'], 'HIT', path)
        assert.equal(second.status, first.status, path)
        assert(second.bytes.equals(first.bytes), 'byte for byte: ' + path)
        for (const answer of [first, second]) assert(!(NAMED in answer.headers), path)
        for (const name of ['content-type', 'cache-control', 'cache-tag', 'x-block-height', 'x-start-height', 'x-header-count']) {
          assert.equal(second.headers[name], first.headers[name], `${name}: ${path}`)
        }
        // The answer carries the kept copy's headers, all but that one.
        const {[NAMED]: own, ...others} = carried(kept)
        assert.equal(own, address)
        assert.deepEqual(carried(second), others, path)
        // An entry that names its question is the one served.
        const type = first.headers['content-type']
        const other = another(first.bytes, type)
        await keep(address, other, type, [address])
        assert((await ask(path)).bytes.equals(other), 'served from its address: ' + path)
      }
      const {value} = JSON.parse((await ask('/findHeaderHexForHeight?height=7')).bytes)
      const many = await ask(MANY, asking([7]))
      assert.deepEqual(JSON.parse(many.bytes).value, [{height: 7, hex: frame(value)}], 'the many-heights route reads the same entry')
      assert(!(NAMED in many.headers))
    } finally {
      await mf.dispose()
    }
  },

  async 'an entry that does not name its question is not served'() {
    const {mf, ask, entry, keep} = await startKept()
    try {
      const elsewhere = keptQuestions(8)
      for (const [i, {path, address}] of keptQuestions(7).entries()) {
        const truth = await ask(path)
        assert.equal(truth.status, 200, path)
        const type = truth.headers['content-type']
        const other = another(truth.bytes, type)
        assert(!other.equals(truth.bytes), path)
        const many = address.includes('/v1/height/') && (await ask(MANY, asking([7]))).bytes
        for (const [what, named] of [
          ['no header', []], ["another question's address", [elsewhere[i].address]], ['an empty header', ['']], ['two', [address, address]],
        ]) {
          await keep(address, other, type, named)
          assert((await entry(address)).bytes.equals(other), `the entry stands, ${what}: ${path}`)
          for (let n = 0; many && n < 2; n++) {
            assert((await ask(MANY, asking([7]))).bytes.equals(many), `the many-heights route, ${what}`)
          }
          for (const time of ['asked', 'asked again']) {
            const answer = await ask(path)
            assert.equal(answer.status, 200, `${time}, ${what}: ${path}`)
            assert(answer.bytes.equals(truth.bytes), `the true answer, ${time}, ${what}: ${path}`)
            assert(!(NAMED in answer.headers), `${time}, ${what}: ${path}`)
          }
          const kept = await entry(address)
          assert(kept.bytes.equals(truth.bytes), `the true answer is kept over it, ${what}: ${path}`)
          assert.equal(kept.headers[NAMED], address, `${what}: ${path}`)
        }
      }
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
