// The operator's gate on the compiled Worker, on every route under /admin/: a
// wrong token is 401, whatever its length, and a Worker with no ADMIN_TOKEN
// answers 503 to every call. Fully local; no deploy.
import assert from 'node:assert/strict'
import { readdirSync, readFileSync } from 'node:fs'
import { resolve } from 'node:path'
const { Miniflare, Response } = await import(process.env.MINIFLARE_MODULE ?? 'miniflare')

const TOKEN = 'local-operator'
const ROUTES = [
  ['POST', '/admin/ingest'],
  ['POST', '/admin/edge-purge'],
  ['GET', '/admin/backfill'],
  ['GET', '/admin/bulk-sync'],
  ['GET', '/admin/revalidate'],
  ['GET', '/admin/linkcheck'],
  ['GET', '/admin/export-r2'],
]
// The list above is the router's: a route added there is added here.
const routed = [...readFileSync('src/routes.rs', 'utf8').matchAll(/\(Method::(\w+), "(\/admin\/[^"]*)"\)/g)]
assert.deepEqual(routed.map(([, method, path]) => [method.toUpperCase(), path]), ROUTES)
// Every text in the program that names an admin path, however the route is
// written: the list's own, the gate's prefix and the budget's, and no other.
const named = readdirSync('src', {recursive: true}).filter(f => f.endsWith('.rs') && !f.endsWith('_tests.rs')).sort()
  .flatMap(f => readFileSync('src/' + f, 'utf8').split('\n').filter(line => !line.trim().startsWith('//'))
    .flatMap(line => [...line.matchAll(/"([^"]*(?:\/admin|admin\/)[^"]*)"/g)].map(([, text]) => f + ' ' + text)))
assert.deepEqual(named, ['budget.rs /admin/', 'routes.rs /admin/', ...ROUTES.map(([, path]) => 'routes.rs ' + path)])

async function start(bindings) {
  const out = []
  const mf = new Miniflare({
    modules: true,
    scriptPath: resolve('build/worker/shim.mjs'),
    modulesRules: [{type: 'ESModule', include: ['**/*.js', '**/*.mjs']}, {type: 'CompiledWasm', include: ['**/*.wasm']}],
    compatibilityDate: '2024-01-01',
    // CHAIN_EVENT_FEED: the gate runs this script under "1" and "2" (ci.yml)
    bindings: {CHAIN_EVENT_FEED: process.env.CHAIN_EVENT_FEED ?? '1', CHAIN: 'main', ...bindings},
    d1Databases: ['DB'],
    r2Buckets: ['BULK_HEADERS'],
    outboundService: request => {
      out.push(request.url)
      return new Response('unavailable', {status: 503})
    },
  })
  await mf.ready
  // The gate alone is read here: a call with no answer is told as status 500.
  const call = async (method, path, authorization) => {
    try {
      const response = await mf.dispatchFetch('https://worker.test' + path, {method, headers: authorization === undefined ? {} : {Authorization: authorization}})
      return {status: response.status, body: await response.text()}
    } catch {
      return {status: 500, body: ''}
    }
  }
  return {mf, out, call}
}

const UNAUTHORIZED = {status: 'error', code: 'ERR_UNAUTHORIZED', description: 'Unauthorized'}
const DISABLED = {status: 'error', code: 'ERR_UNAVAILABLE', description: 'Admin surface disabled: no ADMIN_TOKEN configured'}
const refused = (answer, status, body, what) => {
  assert.equal(answer.status, status, `${what}: ${answer.body}`)
  assert.deepEqual(JSON.parse(answer.body), body, what)
}
const sameLength = ['x' + TOKEN.slice(1), TOKEN.slice(0, -1) + 'x', TOKEN.toUpperCase(), 'x'.repeat(TOKEN.length)]
const otherLength = [TOKEN.slice(0, -1), TOKEN.slice(1), TOKEN + 'x', TOKEN + TOKEN, 'x']
assert(sameLength.every(t => t.length === TOKEN.length && t !== TOKEN))
assert(otherLength.every(t => t.length !== TOKEN.length))

const checks = {
  async 'a wrong token of the same length is 401 on every admin route'({mf, out, call}) {
    for (const [method, path] of ROUTES) {
      for (const token of sameLength) refused(await call(method, path, 'Bearer ' + token), 401, UNAUTHORIZED, `${method} ${path}`)
    }
    assert.deepEqual(out, [], 'nothing left the Worker')
  },
  async 'a wrong token of another length, or none, is 401 on every admin route'({mf, out, call}) {
    for (const [method, path] of ROUTES) {
      for (const token of otherLength) refused(await call(method, path, 'Bearer ' + token), 401, UNAUTHORIZED, `${method} ${path}`)
      for (const header of [undefined, 'Bearer', TOKEN, 'Basic ' + TOKEN]) refused(await call(method, path, header), 401, UNAUTHORIZED, `${method} ${path}`)
    }
    assert.deepEqual(out, [], 'nothing left the Worker')
  },
  async 'the token itself passes the gate on every admin route'({call}) {
    for (const [method, path] of ROUTES) {
      const answer = await call(method, path, 'Bearer ' + TOKEN)
      assert.notEqual(answer.status, 401, `${method} ${path}`)
      assert(!answer.body.includes(DISABLED.description), `${method} ${path}`)
    }
  },
}
const closed = {
  async 'a Worker with no ADMIN_TOKEN answers 503 on every admin route'() {
    for (const bindings of [{}, {ADMIN_TOKEN: ''}]) {
      const {mf, out, call} = await start(bindings)
      try {
        for (const [method, path] of ROUTES) {
          for (const header of [undefined, 'Bearer ', 'Bearer ' + TOKEN]) refused(await call(method, path, header), 503, DISABLED, `${method} ${path}`)
        }
        assert.deepEqual(out, [], 'nothing left the Worker')
      } finally {
        await mf.dispose()
      }
    }
  },
}

let failed = 0
const run = async (name, check, ...with_) => {
  try {
    await check(...with_)
    console.log('ok: ' + name)
  } catch (error) {
    failed++
    console.log(`FAILED: ${name}\n  ${String(error.message).split('\n').slice(0, 8).join('\n  ')}`)
  }
}
for (const [name, check] of Object.entries(checks)) {
  const service = await start({ADMIN_TOKEN: TOKEN})
  try {
    await run(name, check, service)
  } finally {
    await service.mf.dispose()
  }
}
for (const [name, check] of Object.entries(closed)) await run(name, check)
if (failed) {
  console.log(`worker_admin: ${failed} checks failed`)
  process.exitCode = 1
} else {
  console.log(`worker_admin: the gate's refusals on each of the ${ROUTES.length} admin routes`)
}
