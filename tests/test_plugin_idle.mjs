// DSH plugin: a long idle stretch releases its slot; the next activity re-claims it.
//
//   node tests/test_plugin_idle.mjs
//
// The first block drives DaemonLink with a fake socket and a fake clock, so the
// timeout edges are deterministic.  The second block runs the real plugin against
// a dry-run daemon and checks that the daemon's source table really empties and
// fills again.
import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { closeSync, existsSync, mkdtempSync, openSync, readFileSync, rmSync } from 'node:fs'
import net from 'node:net'
import { tmpdir } from 'node:os'
import { dirname, join, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'

import {
  DEFAULT_IDLE_RELEASE_MS,
  DaemonLink,
  apply,
  normalizeConfig,
} from '../plugin/index.js'

const HERE = dirname(fileURLToPath(import.meta.url))
const ROOT = resolve(HERE, '..')
// The daemon lives in its own repository.  Point NOTIFIERD at its notifierd.py,
// or check out agent-notifier-daemon next to this repository.
const DAEMON_CANDIDATES = [
  process.env.NOTIFIERD,
  join(ROOT, 'daemon', 'notifierd.py'),
  resolve(ROOT, '..', 'agent-notifier-daemon', 'daemon', 'notifierd.py'),
  resolve(ROOT, '..', 'daemon', 'notifierd.py'),
].filter(Boolean)
const DAEMON = DAEMON_CANDIDATES.find((candidate) => existsSync(candidate)) || DAEMON_CANDIDATES[0]
const PYTHON = process.env.PYTHON || 'python'
const sleep = (ms) => new Promise((done) => setTimeout(done, ms))

let failures = 0
function report(ok, label, detail = '') {
  if (!ok) failures += 1
  console.log(`${ok ? 'PASS' : 'FAIL'} ${label}${detail ? `: ${detail}` : ''}`)
}
function check(label, fn) {
  try {
    fn()
    report(true, label)
  } catch (error) {
    report(false, label, error.message)
  }
}
async function waitFor(checkFn, label, timeout = 5000) {
  const deadline = Date.now() + timeout
  let lastError = null
  while (Date.now() < deadline) {
    try {
      if (await checkFn()) {
        report(true, label)
        return true
      }
    } catch (error) {
      lastError = error
    }
    await sleep(50)
  }
  report(false, label, lastError ? lastError.message : `timed out after ${timeout} ms`)
  return false
}

const IDLE = { mode: 'idle', count: 0, hold_ms: 0 }
const BUSY = { mode: 'busy', count: 0, hold_ms: 0 }

function makeFakeLink(idleReleaseMs, now) {
  const config = normalizeConfig({
    ipcPort: 1,
    source: 'dsh:idle-unit',
    agent: 'dsh',
    spawnDaemon: false,
    idleReleaseMs,
  })
  const link = new DaemonLink(config)
  const lines = []
  link.socket = {
    write(chunk) {
      for (const line of String(chunk).split('\n')) {
        if (line.trim()) lines.push(JSON.parse(line))
      }
      return true
    },
  }
  link.connected = true
  link.lastPingAt = now
  return { link, lines }
}

// -- deterministic state-machine checks ------------------------------------

check('default idle release is two minutes', () => {
  assert.equal(DEFAULT_IDLE_RELEASE_MS, 120_000)
  assert.equal(normalizeConfig({}).idleReleaseMs, 120_000)
  assert.equal(normalizeConfig({ idleReleaseMs: 0 }).idleReleaseMs, 0)
  assert.equal(normalizeConfig({ idleReleaseMs: -1 }).idleReleaseMs, 120_000)
})

const realNow = Date.now
const clock = { now: 5_000_000 }
Date.now = () => clock.now
try {
  check('idle release fires once at the threshold and busy reclaims', () => {
    const { link, lines } = makeFakeLink(1000, clock.now)
    link.publish(IDLE)
    assert.equal(lines.length, 1)
    assert.deepEqual(lines[0], {
      op: 'state',
      state: 'idle',
      source: 'dsh:idle-unit',
      agent: 'dsh',
      count: 0,
      hold_ms: 0,
    })
    assert.equal(link.latest?.state, 'idle')

    clock.now += 999
    link.publish(IDLE)
    assert.equal(lines.length, 1, 'must not release before the timeout')

    clock.now += 1
    link.publish(IDLE)
    assert.equal(lines.length, 2)
    assert.deepEqual(lines[1], { op: 'release', source: 'dsh:idle-unit' })
    assert.equal(link.released, true)
    assert.equal(link.latest, null)
    assert.equal(link.lastLine, '')

    clock.now += 5000
    link.publish(IDLE)
    assert.equal(lines.length, 2, 'released idle must stay released')

    link.publish(BUSY)
    assert.equal(lines.length, 3)
    assert.equal(lines[2].op, 'state')
    assert.equal(lines[2].state, 'busy')
    assert.equal(link.released, false)
    assert.equal(link.latest?.state, 'busy')
  })

  check('leaving idle before the timeout starts a fresh grace period', () => {
    const { link, lines } = makeFakeLink(1000, clock.now)
    link.publish(IDLE)
    clock.now += 600
    link.publish(BUSY)
    clock.now += 100
    link.publish(IDLE)
    assert.equal(lines.length, 3, 'idle, busy, idle')
    assert.equal(lines.at(-1).state, 'idle')

    clock.now += 900
    link.publish(IDLE)
    assert.equal(lines.length, 3, 'fresh idle timer must not inherit the old one')

    clock.now += 100
    link.publish(IDLE)
    assert.equal(lines.length, 4)
    assert.equal(lines.at(-1).op, 'release')
  })

  check('idleReleaseMs: 0 disables release', () => {
    const { link, lines } = makeFakeLink(0, clock.now)
    link.publish(IDLE)
    clock.now += 10_000_000
    link.publish(IDLE)
    assert.equal(lines.some((line) => line.op === 'release'), false)
    assert.equal(link.released, false)
  })
} finally {
  Date.now = realNow
}

// -- real plugin -> real dry-run daemon ------------------------------------

function query(port, payload) {
  return new Promise((resolvePromise, reject) => {
    const socket = net.connect({ host: '127.0.0.1', port })
    let buffer = ''
    socket.setEncoding('utf8')
    socket.setTimeout(3000)
    socket.on('connect', () => socket.write(`${JSON.stringify(payload)}\n`))
    socket.on('data', (chunk) => {
      buffer += chunk
      if (buffer.includes('\n')) {
        socket.end()
        try {
          resolvePromise(JSON.parse(buffer.split('\n')[0]))
        } catch (error) {
          reject(error)
        }
      }
    })
    socket.on('error', reject)
    socket.on('timeout', () => {
      socket.destroy()
      reject(new Error('daemon query timed out'))
    })
  })
}

if (!existsSync(DAEMON)) {
  console.log(
    'SKIP plugin -> daemon end-to-end checks: notifierd.py not found. ' +
      'Set NOTIFIERD to <daemon-repo>/daemon/notifierd.py to run them.',
  )
} else {
const workDir = mkdtempSync(join(tmpdir(), 'agent-notifier-idle-e2e-'))
const stateFile = join(workDir, 'plugin-state.json')
let daemon = null
let daemonPort = 0
let cleanup = null
try {
  const logFd = openSync(join(workDir, 'daemon.out.log'), 'w')
  daemon = spawn(
    PYTHON,
    [
      DAEMON,
      '--dry-run',
      '--port', '0',
      '--http-port', '0',
      '--no-log-file',
      '--runtime-dir', workDir,
      '--tick', '0.1',
    ],
    { stdio: ['ignore', logFd, logFd] },
  )
  closeSync(logFd)
  await waitFor(
    () => {
      try {
        const info = JSON.parse(readFileSync(join(workDir, 'daemon.json'), 'utf8'))
        daemonPort = Number(info.tcp_port)
        return daemonPort > 0
      } catch {
        if (daemon?.exitCode !== null) throw new Error(`daemon exited with code ${daemon.exitCode}`)
        return false
      }
    },
    'daemon starts',
    10_000,
  )

  const listeners = new Map()
  const ctx = {
    on(event, handler) {
      listeners.set(event, [...(listeners.get(event) ?? []), handler])
      return () => listeners.set(event, (listeners.get(event) ?? []).filter((h) => h !== handler))
    },
    effect(factory) { cleanup = factory() },
    get() { return { list: () => [] } },
  }
  const source = 'dsh:idle-e2e'
  apply(ctx, {
    ipcPort: daemonPort,
    spawnDaemon: false,
    idleReleaseMs: 300,
    holdMs: 4000,
    stateFile,
    source,
    agent: 'dsh-idle-e2e',
    color: '',
  })
  const status = () => query(daemonPort, { op: 'status' })
  const mine = (s) => s.sources.find((row) => row.source === source)

  await waitFor(async () => Boolean(mine(await status())), 'initial idle claims a slot')
  await waitFor(async () => !mine(await status()), 'idle past idleReleaseMs releases the slot', 6000)
  const freed = await status()
  report(freed.sources.every((row) => row.source !== source), 'release removes the source row')
  report(freed.slots.every((row) => row.source !== source), 'release leaves the slot empty')

  const session = { id: 'idle-e2e-session', header: { id: 'idle-e2e-session' } }
  const agent = { session, status: 'idle' }
  for (const handler of listeners.get('agent/created') ?? []) handler({ agent })
  for (const handler of listeners.get('agent/status') ?? []) handler({ agent, status: 'running' })
  await waitFor(async () => {
    const s = await status()
    return s.state.state === 'busy' && Boolean(mine(s)) && s.slots[0].source === source
  }, 'next busy re-claims a slot over the same connection')

  for (const handler of listeners.get('agent/status') ?? []) handler({ agent, status: 'idle' })
  await waitFor(async () => {
    const s = await status()
    return !mine(s) && s.state.state === 'idle'
  }, 'second idle stretch releases the slot again', 6000)
} catch (error) {
  report(false, 'plugin idle end-to-end', error.stack || String(error))
} finally {
  try { cleanup?.() } catch (error) { report(false, 'plugin cleanup', String(error)) }
  if (daemon) {
    if (daemon.exitCode === null) {
      try { await query(daemonPort, { op: 'shutdown' }) } catch { /* already gone */ }
      await Promise.race([
        new Promise((done) => daemon.once('exit', done)),
        sleep(3000),
      ])
    }
    if (daemon.exitCode === null) daemon.kill()
  }
  try { rmSync(workDir, { recursive: true, force: true }) } catch { /* best effort */ }
}
}

console.log(failures === 0 ? 'plugin idle tests passed' : `plugin idle tests failed (${failures})`)
process.exit(failures === 0 ? 0 : 1)
