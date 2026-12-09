// /findHeaderHexForHeight and /findHeaderHexForBlockHash answer their
// parameter as the reference service does (ts-stack ChaintracksService.ts,
// parseUnsignedQuery and parseHashQuery): a height 0 through 0x7fffffff in
// plain decimal, a hash of 64 hexadecimal characters in either case read in
// lower case; anything else is 400 ERR_INVALID_PARAMETER.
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
    throw new Error('a header route at or below the tip asks no one')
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

  // One held block: the active tip at HEIGHT, the store's checks complete.
  const HEIGHT = 100
  const HASH = '00000000000000000a0b0c0d0e0f00112233445566778899aabbccddeeff0011'
  await db.batch([
    db.prepare('INSERT INTO headers (previous_hash,height,is_active,is_chain_tip,hash,chain_work,version,merkle_root,time,bits,nonce) VALUES (?,?,1,1,?,?,?,?,?,?,?)')
      .bind('11'.repeat(32), HEIGHT, HASH, '0'.repeat(64), 1, '22'.repeat(32), 1231006505, 486604799, 0),
    db.prepare('UPDATE sync_state SET validation_complete = 1 WHERE id = 1'),
  ])

  const get = path => mf.dispatchFetch('https://worker.test' + path)
  const refused = {status: 'error', code: 'ERR_INVALID_PARAMETER', description: 'The request parameters are invalid.'}

  // Refused, as the reference refuses them.
  for (const query of [
    '', // no height
    '?height=',
    '?height=x', // not a number
    '?height=-1', // negative
    '?height=%2B5', // a sign
    '?height=007', // not the decimal form
    '?height=1.5',
    '?height=2147483648', // above the highest height
    '?height=4294967295',
    '?height=100&height=100', // given twice
  ]) {
    const response = await get('/findHeaderHexForHeight' + query)
    assert.equal(response.status, 400, 'height ' + query)
    assert.deepEqual(await response.json(), refused, 'height ' + query)
  }
  for (const query of [
    '', // no hash
    '?hash=',
    '?hash=' + HASH.slice(1), // short
    '?hash=' + HASH + '0', // long
    '?hash=' + HASH.slice(1) + 'g', // not hex
    '?hash=' + HASH + '&hash=' + HASH, // given twice
  ]) {
    const response = await get('/findHeaderHexForBlockHash' + query)
    assert.equal(response.status, 400, 'hash ' + query)
    assert.deepEqual(await response.json(), refused, 'hash ' + query)
  }

  // Answered: the held block by its height, by its hash in either case.
  const found = async path => {
    const response = await get(path)
    const text = await response.text()
    assert.equal(response.status, 200, path + ' ' + text)
    const body = JSON.parse(text)
    assert.equal(body.status, 'success', path)
    assert.equal(body.value.height, HEIGHT, path)
    assert.equal(body.value.hash, HASH, path)
  }
  await found(`/findHeaderHexForHeight?height=${HEIGHT}`)
  await found(`/findHeaderHexForBlockHash?hash=${HASH}`)
  await found(`/findHeaderHexForBlockHash?hash=${HASH.toUpperCase()}`)

  // Well formed, not held: 404 as before.
  assert.equal((await get('/findHeaderHexForHeight?height=50')).status, 404)
  assert.equal((await get('/findHeaderHexForHeight?height=2147483647')).status, 404)
  assert.equal((await get('/findHeaderHexForBlockHash?hash=' + 'ab'.repeat(32))).status, 404)
  console.log('worker_find_header: the reference parameters on the two header routes, either case of a hash')
} finally {
  await mf.dispose()
}
