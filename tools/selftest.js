// End-to-end self-test without the DSH app.
//
//   node tools/selftest.js                     # plugin + dry-run daemon + assertions
//   node tools/selftest.js --device AgentNotifier  # also drive the real board over BLE
//   node tools/selftest.js --no-daemon         # plugin aggregation only (no IPC)
//
// The real plugin module is loaded in a mock Cordis context, synthetic events
// exercise both signal paths (agent lifecycle and session events), and each
// assertion reads the plugin's state mirror.  Unless --no-daemon is given the
// daemon is started too and the same states are checked through its IPC status,
// which covers the plugin → IPC → daemon path.  With --device the daemon also
// owns the real BLE link.
import { spawn } from 'node:child_process'
import { existsSync, mkdtempSync, readFileSync, rmSync } from 'node:fs'
import net from 'node:net'
import { tmpdir } from 'node:os'
import { dirname, join, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'
import { apply } from '../plugin/index.js'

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

const deviceArg = process.argv.indexOf('--device')
const device = deviceArg > 0 ? process.argv[deviceArg + 1] : ''
let noDaemon = process.argv.includes('--no-daemon') || process.argv.includes('--no-bridge')
if (!noDaemon && !existsSync(DAEMON)) {
  console.log(
    'NOTE notifierd.py not found; running plugin-only checks. ' +
      'Set NOTIFIERD to <daemon-repo>/daemon/notifierd.py to include the daemon assertions.',
  )
  noDaemon = true
}
const workDir = mkdtempSync(join(tmpdir(), 'agent-notifier-selftest-'))
const stateFile = join(workDir, 'plugin-state.json')
const daemonDir = join(workDir, 'daemon')
const sleep = (ms) => new Promise((done) => setTimeout(done, ms))

let daemon = null
let daemonPort = 0

function query(port, payload) {
  return new Promise((resolvePromise, reject) => {
    const socket = net.connect({ host: '127.0.0.1', port })
    let buffer = ''
    socket.setEncoding('utf8')
    socket.setTimeout(4000)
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

async function startDaemon() {
  const args = [
    DAEMON,
    '--port', '0',
    '--http-port', '0',
    '--no-log-file',
    '--runtime-dir', daemonDir,
    '--tick', '0.1',
  ]
  if (!device) args.push('--dry-run')
  if (device) args.push('--device', device)
  daemon = spawn(PYTHON, args, { stdio: ['ignore', 'inherit', 'inherit'] })
  daemon.on('error', (error) => {
    console.error(`FAIL cannot start daemon (${PYTHON}): ${error.message}`)
    process.exit(1)
  })
  const discovery = join(daemonDir, 'daemon.json')
  for (let attempt = 0; attempt < 200; attempt += 1) {
    if (daemon.exitCode !== null) throw new Error('daemon exited during startup')
    try {
      const info = JSON.parse(readFileSync(discovery, 'utf8'))
      daemonPort = Number(info.tcp_port)
      if (daemonPort > 0) {
        console.log(`daemon listening on 127.0.0.1:${daemonPort}${device ? ` for ${device}` : ' (dry-run)'}`)
        return
      }
    } catch {
      // Not written yet.
    }
    await sleep(50)
  }
  throw new Error('daemon did not become ready')
}

const listeners = new Map()
let effectCleanup = null
const ctx = {
  on(event, handler) {
    listeners.set(event, [...(listeners.get(event) ?? []), handler])
    return () => listeners.set(event, (listeners.get(event) ?? []).filter((h) => h !== handler))
  },
  effect(factory) {
    effectCleanup = factory()
  },
  get() {
    return { list: () => [] }
  },
}
const emit = (event, ...args) => {
  for (const handler of listeners.get(event) ?? []) handler(...args)
}

let failures = 0
function state() {
  try {
    return JSON.parse(readFileSync(stateFile, 'utf8'))
  } catch {
    return { mode: '(missing)' }
  }
}
function expect(label, wanted) {
  const actual = state()
  const ok = actual.mode === wanted
  if (!ok) failures += 1
  console.log(`${ok ? 'PASS' : 'FAIL'} ${label}: mode=${actual.mode} expected=${wanted}`)
}
async function expectDaemon(label, wanted) {
  if (!daemon) return
  let actual = '(unreachable)'
  for (let attempt = 0; attempt < 20; attempt += 1) {
    try {
      const status = await query(daemonPort, { op: 'status' })
      actual = status?.state?.state ?? '(missing)'
      if (actual === wanted) break
    } catch (error) {
      actual = `(${error.message})`
    }
    await sleep(100)
  }
  const ok = actual === wanted
  if (!ok) failures += 1
  console.log(`${ok ? 'PASS' : 'FAIL'} daemon ${label}: state=${actual} expected=${wanted}`)
}

if (!noDaemon) {
  await startDaemon().catch((error) => {
    console.error(`FAIL ${error.message}`)
    process.exit(1)
  })
}

// The BLE link takes several seconds (scan + connect + subscribe).  Wait for it
// so the synthetic sequence below actually reaches the board.
if (device) {
  console.log(`waiting for ${device} over BLE ...`)
  let linked = null
  for (let attempt = 0; attempt < 120; attempt += 1) {
    try {
      const status = await query(daemonPort, { op: 'status' })
      if (status?.ble?.connected) {
        linked = status.ble
        break
      }
    } catch {
      // Daemon still warming up.
    }
    await sleep(250)
  }
  if (!linked) {
    console.error('FAIL board link: not connected within 30 s')
    if (daemon?.exitCode === null) daemon.kill()
    process.exit(1)
  }
  console.log(`board connected: fw=${linked.fw} mtu=${linked.mtu} address=${linked.address}`)
}

apply(ctx, {
  device,
  spawnDaemon: false,
  ipcPort: daemonPort || 59999,
  holdMs: 8000,
  includeSubagents: false,
  stateFile,
  agent: 'dsh-selftest',
  color: '#00FF88',
})

if (daemon) {
  let themeOk = false
  let slotOk = false
  for (let attempt = 0; attempt < 30; attempt += 1) {
    try {
      const status = await query(daemonPort, { op: 'status' })
      themeOk = status?.themes?.['dsh-selftest'] === '#00FF88'
      slotOk = status?.slots?.[0]?.agent === 'dsh-selftest'
      if (themeOk && slotOk) break
    } catch {
      // Connecting.
    }
    await sleep(100)
  }
  if (!themeOk) failures += 1
  if (!slotOk) failures += 1
  console.log(`${themeOk ? 'PASS' : 'FAIL'} plugin theme: themes['dsh-selftest']=${themeOk ? '#00FF88' : '(missing)'}`)
  console.log(`${slotOk ? 'PASS' : 'FAIL'} plugin slot: slots[0].agent=${slotOk ? 'dsh-selftest' : '(missing)'}`)
}

const mainSession = { id: 'session-main', header: { id: 'session-main', createdAt: Date.now(), isSeeded: false } }
const childSession = {
  id: 'session-child',
  header: { id: 'session-child', origin: 'subagent', parentSession: 'session-main' },
}
const mainAgent = { session: mainSession, status: 'idle' }
const childAgent = { session: childSession, status: 'idle' }

await sleep(400)
expect('after apply', 'idle')
await expectDaemon('after apply', 'idle')

// Signal path 1: agent lifecycle.
emit('agent/created', { agent: mainAgent, source: 'startup' })
emit('agent/status', { agent: mainAgent, status: 'running' })
await sleep(250)
expect('agent running', 'busy')
await expectDaemon('agent running', 'busy')

// Approval outranks a running turn.
let releaseApproval
const approval = listeners.get('approval/request')[0](
  { agent: mainAgent, toolName: 'pwsh', callId: 'call-1' },
  () => new Promise((resolve) => { releaseApproval = () => resolve('allowed-once') }),
)
await sleep(300)
expect('approval pending', 'auth')
await expectDaemon('approval pending', 'auth')

let releaseQuestion
listeners.get('user-questions/request')[0](
  { agent: mainAgent, questions: [{ id: 'q1', question: 'Proceed?' }], wait: { callId: 'call-q', timed: false } },
  () => new Promise((resolve) => { releaseQuestion = () => resolve({ answers: [] }) }),
)
await sleep(300)
expect('approval outranks question', 'auth')
await expectDaemon('approval outranks question', 'auth')

releaseApproval()
await approval
await sleep(300)
expect('approval answered, question pending', 'ask')
await expectDaemon('question pending', 'ask')

releaseQuestion()
await sleep(300)
expect('question answered, still running', 'busy')

emit('agent/status', { agent: mainAgent, status: 'idle' })
await sleep(250)
expect('agent idle', 'idle')
await expectDaemon('agent idle', 'idle')

emit('agent/status', { agent: childAgent, status: 'running' })
await sleep(250)
expect('subagent ignored by default', 'idle')

// Signal path 2: committed session events.
emit('session/event', mainSession, { type: 'turn/start', data: { turn: 1 } })
await sleep(250)
expect('turn starts', 'busy')
await expectDaemon('turn starts', 'busy')

emit('session/event', mainSession, { type: 'turn/end', data: { turn: 1, reason: { kind: 'completed' } } })
await sleep(300)
expect('turn completed', 'done')
await expectDaemon('turn completed', 'done')

emit('session/event', mainSession, { type: 'turn/start', data: { turn: 2 } })
await sleep(200)
emit('session/event', mainSession, { type: 'turn/end', data: { turn: 2, reason: { kind: 'error', error: { message: 'boom' } } } })
await sleep(300)
expect('failed turn', 'error')
await expectDaemon('failed turn', 'error')

if (device) {
  const status = await query(daemonPort, { op: 'status' })
  const ble = status?.ble ?? {}
  const ok = ble.connected === true && ble.last_ack?.ok === true
  if (!ok) failures += 1
  console.log(
    `${ok ? 'PASS' : 'FAIL'} board link: connected=${ble.connected} fw=${ble.fw ?? '(none)'} ` +
      `mtu=${ble.mtu ?? '(none)'} last_ack=${ble.last_ack?.detail ?? '(none)'}`,
  )
}

if (effectCleanup) effectCleanup()
await sleep(900)
expect('after dispose', 'idle')
await expectDaemon('after dispose', 'idle')

if (daemon) {
  try {
    await query(daemonPort, { op: 'shutdown' })
    // Give the daemon time to disconnect BLE cleanly; a killed process leaves
    // the board in connection-supervision for ~30 s and the next test cannot
    // see it advertising.
    for (let attempt = 0; attempt < 60 && daemon.exitCode === null; attempt += 1) {
      await sleep(100)
    }
  } catch {
    // Already gone.
  }
  if (daemon.exitCode === null) daemon.kill()
}

rmSync(workDir, { recursive: true, force: true })
console.log(failures === 0 ? 'selftest passed' : `selftest failed (${failures} assertion(s))`)
process.exit(failures === 0 ? 0 : 1)
