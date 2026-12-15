/**
 * Host half of the Agent Notifier.
 *
 * This plugin no longer talks Bluetooth itself.  It folds DeepSeek Harness agent
 * activity into one state and publishes that state over local IPC to
 * `notifierd`, the standalone daemon that owns the BLE link:
 *
 *   auth  an approval prompt is waiting for the user (highest priority)
 *   ask   ask_user_question is waiting for the user
 *   busy  at least one turn is running
 *   error a turn just failed
 *   done  a turn just finished
 *   idle  nothing running, nothing pending
 *
 * Two independent signals feed the state, so a change in either one still
 * reaches the status light:
 *
 *  - agent lifecycle events (`agent/created`, `agent/status`, `agent/disposed`)
 *    give the running/idle edge directly;
 *  - committed session events (`turn/start`, `turn/end`) give the turn boundary
 *    and the reason a turn ended.
 *
 * Approval and question prompts arrive through the two human-interaction
 * waterfalls (`approval/request`, `user-questions/request`). They are
 * pass-through: this plugin never answers them, it only observes when a request
 * appears and when it settles.
 *
 * IPC is one flat JSON object per line over TCP (default 127.0.0.1:7521); the
 * daemon aggregates every producer by priority.  `notifierd` is meant to run
 * independently (`python daemon/notifierd.py install` puts it in the login
 * autostart and starts it now).  If nothing answers, this plugin still starts a
 * detached daemon as a convenience, so installing the plugin alone is enough to
 * make the notifier work.  That child is not tied to the plugin's lifetime.
 * Writing another producer (for Cursor, Claude Code, a build script, ...) needs
 * no JavaScript at all: see `docs/agent-integration.md`.
 *
 * @module agent-notifier
 */

import { spawn } from 'node:child_process'
import { appendFileSync, mkdirSync, readFileSync, renameSync, statSync, writeFileSync } from 'node:fs'
import net from 'node:net'
import { homedir, hostname } from 'node:os'
import { dirname, join, relative, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'

const PLUGIN_DIR = dirname(fileURLToPath(import.meta.url))
const CLIENT_ID = 'dsh-plugin/4.2.0'

/** How long a finished or failed turn stays visible before it falls back to idle. */
const DEFAULT_HOLD_MS = 15_000

/** How long this plugin stays idle before giving its slot back to notifierd. */
const DEFAULT_IDLE_RELEASE_MS = 120_000

/** Default IPC endpoint when no daemon discovery file exists yet. */
const DEFAULT_IPC_PORT = 7521
const DEFAULT_IPC_HOST = '127.0.0.1'

/**
 * @typedef {object} NotifierConfig
 * @property {string} [device] BLE name or address; only used when spawning a daemon
 * @property {string} [pythonPath] python executable; empty means `python`
 * @property {string} [daemonPath] daemon script; empty means the bundled one
 * @property {boolean} [spawnDaemon] start notifierd when nothing is listening (but never after an explicit stop)
 * @property {number} [ipcPort] daemon TCP port; empty means discovery/default
 * @property {string} [ipcHost] daemon host (always loopback by default)
 * @property {string} [source] producer name shown by the daemon
 * @property {string} [agent] logical agent name used as the theme key
 * @property {string} [color] optional theme colour, e.g. "#00BEDC"
 * @property {number} [holdMs] milliseconds a done/error state stays visible
 * @property {number} [idleReleaseMs] milliseconds idle before releasing the slot (0 = never)
 * @property {string} [stateFile] optional plugin-side mirror file for debugging
 * @property {boolean} [includeSubagents] also follow child agents' activity
 */

/** @param {NotifierConfig} config */
function normalizeConfig(config) {
  const cfg = config ?? {}
  const port = Number(cfg.ipcPort ?? DEFAULT_IPC_PORT)
  return {
    device: typeof cfg.device === 'string' ? cfg.device.trim() : '',
    pythonPath: typeof cfg.pythonPath === 'string' ? cfg.pythonPath.trim() : '',
    daemonPath:
      typeof cfg.daemonPath === 'string'
        ? cfg.daemonPath.trim()
        : typeof cfg.bridgePath === 'string'
          ? cfg.bridgePath.trim()
          : '',
    spawnDaemon: cfg.spawnDaemon === undefined ? cfg.spawnBridge !== false : cfg.spawnDaemon !== false,
    ipcPort: Number.isFinite(port) && port > 0 ? Math.trunc(port) : DEFAULT_IPC_PORT,
    ipcHost: typeof cfg.ipcHost === 'string' && cfg.ipcHost.trim() ? cfg.ipcHost.trim() : DEFAULT_IPC_HOST,
    holdMs: Number.isFinite(cfg.holdMs) && cfg.holdMs > 0 ? cfg.holdMs : DEFAULT_HOLD_MS,
    idleReleaseMs:
      Number.isFinite(cfg.idleReleaseMs) && cfg.idleReleaseMs >= 0
        ? Math.trunc(cfg.idleReleaseMs)
        : DEFAULT_IDLE_RELEASE_MS,
    stateFile: typeof cfg.stateFile === 'string' ? cfg.stateFile.trim() : '',
    includeSubagents: cfg.includeSubagents === true,
    source: typeof cfg.source === 'string' && cfg.source.trim() ? cfg.source.trim() : '',
    agent: typeof cfg.agent === 'string' && cfg.agent.trim() ? cfg.agent.trim() : 'dsh',
    color: typeof cfg.color === 'string' ? cfg.color.trim() : '',
  }
}

const LOG_MAX_BYTES = 256 * 1024

/** Directory shared by the state mirror and the diagnostic log. */
function stateDir() {
  return join(process.env.DSH_HOME || join(homedir(), '.dsh'), 'agent-notifier')
}

/** @param {string} message */
function warn(message) {
  console.warn(`[agent-notifier] ${message}`)
  // The Desktop app's console output is not always captured anywhere a user can
  // read, so the same line goes to a small log next to the daemon's files.
  try {
    const logFile = join(stateDir(), 'notifier.log')
    mkdirSync(stateDir(), { recursive: true })
    if (statSync(logFile, { throwIfNoEntry: false })?.size > LOG_MAX_BYTES) {
      renameSync(logFile, `${logFile}.1`)
    }
    appendFileSync(logFile, `${new Date().toISOString()} ${message}\n`, 'utf8')
  } catch {
    // Logging must never take the plugin down.
  }
}

/** Read the running daemon's discovery file, if any. */
function readDiscovery() {
  try {
    return JSON.parse(readFileSync(join(stateDir(), 'daemon.json'), 'utf8'))
  } catch {
    return null
  }
}

/**
 * The daemon writes `daemon.stopped` when it shuts down on purpose (CLI `stop`,
 * IPC `shutdown`).  The marker is cleared when a new instance binds, so it is
 * the signal that distinguishes "crashed / never started" (spawn is helpful)
 * from "the user just stopped it" (spawn would fight the user).
 */
function daemonWasStopped() {
  try {
    return statSync(join(stateDir(), 'daemon.stopped'), { throwIfNoEntry: false })?.isFile() ?? false
  } catch {
    return false
  }
}

/** Resolve the IPC port: explicit config, env var, discovery file, default. */
function resolvePort(config) {
  if (config.ipcPort !== DEFAULT_IPC_PORT) return config.ipcPort
  const fromEnv = Number(process.env.AGENT_NOTIFIER_PORT)
  if (Number.isFinite(fromEnv) && fromEnv > 0) return Math.trunc(fromEnv)
  const info = readDiscovery()
  if (info && Number.isFinite(Number(info.tcp_port)) && Number(info.tcp_port) > 0) {
    return Math.trunc(Number(info.tcp_port))
  }
  return DEFAULT_IPC_PORT
}

/** A stable per-host producer name; two DSH processes do not overwrite each other. */
function defaultSource() {
  const host = (hostname() || 'host').replace(/[^A-Za-z0-9_.-]/g, '-').slice(0, 32)
  return `dsh:${host}:${process.pid}`
}

/** @param {{ id?: string, header?: { id?: string } } | undefined} session */
function sessionId(session) {
  const headerId = session?.header?.id
  if (typeof headerId === 'string' && headerId) return headerId
  if (typeof session?.id === 'string' && session.id) return session.id
  return 'unknown'
}

/**
 * Folds every session into the one state this process wants the notifier to show.
 *
 * Sessions are kept apart so one session's running turn cannot hide another
 * session's pending approval. `busy` is a plain running-agent count; `error`
 * and `done` are timestamps that expire after `holdMs`.
 */
class NotifierState {
  /** @param {{ holdMs: number, includeSubagents: boolean }} options */
  constructor(options) {
    this.holdMs = options.holdMs
    this.includeSubagents = options.includeSubagents
    /** @type {Map<string, { activeTurns: number, errorAt: number, doneAt: number }>} */
    this.sessions = new Map()
    /** @type {Map<string, { kind: 'approval' | 'question', sessionId: string }>} */
    this.attention = new Map()
    /** Sessions whose agent currently reports `running`. */
    this.running = new Set()
    /** Agents seen through `agent/created`, keyed by object identity. */
    this.agents = new WeakMap()
  }

  /** @param {{ origin?: string, parentSession?: string } | undefined} header */
  tracks(header) {
    if (!header) return true
    if (header.origin === 'subagent' || header.parentSession !== undefined) {
      return this.includeSubagents
    }
    return true
  }

  /** @param {any} session */
  tracksSession(session) {
    return this.tracks(session?.header)
  }

  /** @param {string} id */
  sessionFor(id) {
    let record = this.sessions.get(id)
    if (!record) {
      record = { activeTurns: 0, errorAt: 0, doneAt: 0 }
      this.sessions.set(id, record)
    }
    return record
  }

  /** One committed session event. */
  onSessionEvent(session, event) {
    if (event?.type !== 'turn/start' && event?.type !== 'turn/end') return
    if (!this.tracksSession(session)) return
    const id = sessionId(session)
    const record = this.sessionFor(id)
    if (event.type === 'turn/start') {
      record.activeTurns += 1
      record.errorAt = 0
      record.doneAt = 0
      this.running.add(id)
      return
    }

    record.activeTurns = Math.max(0, record.activeTurns - 1)
    this.running.delete(id)
    const kind = event.data?.reason?.kind
    const now = Date.now()
    if (kind === 'error') {
      record.errorAt = now
      record.doneAt = 0
    } else if (kind === 'completed') {
      record.doneAt = now
      record.errorAt = 0
    }
    // A turn cannot end while its own approval is pending: the tool call is
    // exactly what the turn was waiting on, so any leftover entry is dead.
    for (const [key, item] of this.attention) {
      if (item.sessionId === id) this.attention.delete(key)
    }
  }

  /** An agent's lifecycle status changed. */
  onAgentStatus(agent, status) {
    const session = agent?.session
    if (!session) return
    const id = sessionId(session)
    if (!this.tracksSession(session)) return
    if (status === 'running') {
      this.running.add(id)
    } else {
      this.running.delete(id)
    }
  }

  /** An agent started a turn it did not report through session events yet. */
  onAgentCreated(agent) {
    const session = agent?.session
    if (!session) return
    const id = sessionId(session)
    if (!this.tracksSession(session)) return
    this.agents.set(agent, id)
    // The agent loop's status is the authority from here on.
    if (agent.status === 'running') this.running.add(id)
  }

  /** @param {any} agent */
  onAgentDisposed(agent) {
    const id = this.agents.get(agent)
    if (typeof id === 'string') {
      this.running.delete(id)
      this.sessions.delete(id)
      for (const [key, item] of this.attention) {
        if (item.sessionId === id) this.attention.delete(key)
      }
    }
  }

  /** @param {string} key @param {'approval' | 'question'} kind @param {string} sessionId */
  attentionStarted(key, kind, sessionId) {
    this.attention.set(key, { kind, sessionId })
  }

  /** @param {string} key */
  attentionSettled(key) {
    this.attention.delete(key)
  }

  /** @param {string} id */
  forgetSession(id) {
    this.sessions.delete(id)
    this.running.delete(id)
    for (const [key, item] of this.attention) {
      if (item.sessionId === id) this.attention.delete(key)
    }
  }

  /** Fold every session record into the one state the notifier shows. */
  snapshot(now = Date.now()) {
    let active = false
    let errorAt = 0
    let doneAt = 0
    for (const record of this.sessions.values()) {
      if (record.activeTurns > 0) active = true
      errorAt = Math.max(errorAt, record.errorAt)
      doneAt = Math.max(doneAt, record.doneAt)
    }
    if (this.running.size > 0) active = true

    const attention = [...this.attention.values()]
    const approvals = attention.filter((item) => item.kind === 'approval').length
    const questions = attention.length - approvals

    /** @type {'auth' | 'ask' | 'busy' | 'error' | 'done' | 'idle'} */
    let mode = 'idle'
    let holdMs = 0
    if (approvals > 0) {
      mode = 'auth'
    } else if (questions > 0) {
      mode = 'ask'
    } else if (active) {
      mode = 'busy'
    } else if (errorAt > 0 && now - errorAt < this.holdMs) {
      mode = 'error'
      holdMs = this.holdMs - (now - errorAt)
    } else if (doneAt > 0 && now - doneAt < this.holdMs) {
      mode = 'done'
      holdMs = this.holdMs - (now - doneAt)
    }

    return {
      mode,
      count: approvals + questions,
      hold_ms: Math.max(0, Math.round(holdMs)),
      ...(mode === 'auth' || mode === 'ask'
        ? { detail: `${approvals} approval(s), ${questions} question(s)` }
        : {}),
    }
  }
}

/**
 * Publishes this plugin's aggregate state to `notifierd` over TCP.
 *
 * The connection is the producer's lifetime: the daemon drops this source when
 * it closes, so a crashed DSH cannot leave the device stuck.  Reconnects resend
 * the latest state.  When nothing is listening and `spawnDaemon` is on, a
 * detached daemon is started once (the TCP port is the singleton lock, so
 * several plugins starting one is harmless).
 */
class DaemonLink {
  /** @param {ReturnType<typeof normalizeConfig>} config */
  constructor(config) {
    this.config = config
    this.port = resolvePort(config)
    this.host = config.ipcHost
    this.source = config.source || defaultSource()
    this.agent = config.agent
    this.color = config.color
    this.idleReleaseMs = config.idleReleaseMs
    this.idleSince = 0
    this.released = false
    this.daemonScript = config.daemonPath || resolve(PLUGIN_DIR, '..', 'daemon', 'notifierd.py')
    /** @type {import('node:net').Socket | null} */
    this.socket = null
    /** @type {import('node:net').Socket | null} */
    this.pending = null
    this.connected = false
    this.stopped = false
    /** @type {object | null} */
    this.latest = null
    this.lastLine = ''
    this.buffer = ''
    /** @type {NodeJS.Timeout | null} */
    this.reconnectTimer = null
    this.attempt = 0
    this.spawnedAt = 0
    this.lastPingAt = 0
    this.stateFilePath = config.stateFile
    this.lastError = ''
    this.stopNoted = false
  }

  /** Publish the initial state and connect the IPC socket. */
  start() {
    this.mirror({ mode: 'idle', count: 0, hold_ms: 0 })
    const daemonDisplay = relative(PLUGIN_DIR, this.daemonScript) || this.daemonScript
    warn(
      `plugin ready, daemon ${daemonDisplay}, ipc ${this.host}:${this.port}, agent ${this.agent}, source ${this.source}`,
    )
    this.connect()
  }

  /** @param {{ mode: string, count: number, hold_ms: number, detail?: string }} state */
  publish(state) {
    this.mirror(state)
    const now = Date.now()
    if (state.mode === 'idle') {
      if (!this.idleSince) this.idleSince = now
      if (this.released) {
        this.pingIfDue()
        return
      }
      if (this.idleReleaseMs > 0 && now - this.idleSince >= this.idleReleaseMs) {
        this.releaseIdle()
        return
      }
    } else {
      this.idleSince = 0
      this.released = false
    }

    /** @type {Record<string, unknown>} */
    const payload = {
      op: 'state',
      state: state.mode,
      source: this.source,
      agent: this.agent,
      count: state.count,
      hold_ms: state.hold_ms,
      ...(state.detail ? { detail: state.detail } : {}),
    }
    const line = JSON.stringify(payload)
    if (line === this.lastLine) {
      this.pingIfDue()
      return
    }
    this.lastLine = line
    this.latest = payload
    this.write(payload)
  }

  /**
   * Give the slot back without closing the IPC connection.  Clearing `latest`
   * keeps a reconnect during the idle stretch from reserving it again; the
   * next non-idle publish sends a state and claims a slot as usual.
   */
  releaseIdle() {
    this.released = true
    this.latest = null
    this.lastLine = ''
    if (this.connected) this.write({ op: 'release', source: this.source })
  }

  /** @param {object} payload */
  mirror(state) {
    if (!this.stateFilePath) return
    try {
      mkdirSync(dirname(this.stateFilePath), { recursive: true })
      const tmp = `${this.stateFilePath}.tmp`
      writeFileSync(tmp, JSON.stringify(state), 'utf8')
      renameSync(tmp, this.stateFilePath)
    } catch (error) {
      warn(`cannot write state file ${this.stateFilePath}: ${String(error)}`)
    }
  }

  /** @param {object} payload */
  write(payload) {
    const socket = this.socket
    if (!socket || !this.connected) return false
    try {
      socket.write(`${JSON.stringify(payload)}\n`)
      return true
    } catch (error) {
      warn(`ipc write failed: ${String(error)}`)
      return false
    }
  }

  pingIfDue() {
    if (!this.connected) return
    if (Date.now() - this.lastPingAt < 30_000) return
    this.lastPingAt = Date.now()
    this.write({ op: 'ping', source: this.source })
  }

  connect() {
    if (this.stopped || this.socket || this.pending || this.reconnectTimer) return
    const socket = net.connect({ host: this.host, port: this.port })
    this.pending = socket
    socket.setNoDelay(true)
    socket.setEncoding('utf8')
    socket.on('connect', () => {
      this.pending = null
      if (this.stopped) {
        socket.destroy()
        return
      }
      this.socket = socket
      this.connected = true
      this.attempt = 0
      this.buffer = ''
      warn(`connected to notifierd at ${this.host}:${this.port}`)
      this.write({ op: 'register', source: this.source, client: CLIENT_ID, v: 1 })
      if (this.color) this.write({ op: 'theme', agent: this.agent, color: this.color })
      if (this.latest) this.write(this.latest)
      this.lastPingAt = Date.now()
    })
    socket.on('data', (chunk) => this.onData(String(chunk)))
    socket.on('error', (error) => {
      this.lastError = error?.code || String(error)
    })
    socket.on('close', () => {
      const wasConnected = this.connected
      if (this.pending === socket) this.pending = null
      if (this.socket === socket) {
        this.socket = null
        this.connected = false
      }
      if (this.stopped) return
      if (wasConnected) warn('notifierd connection lost; reconnecting')
      this.maybeSpawn()
      this.scheduleReconnect()
    })
  }

  /** @param {string} chunk */
  onData(chunk) {
    this.buffer += chunk
    let index
    while ((index = this.buffer.indexOf('\n')) >= 0) {
      const line = this.buffer.slice(0, index).trim()
      this.buffer = this.buffer.slice(index + 1)
      if (!line) continue
      try {
        const reply = JSON.parse(line)
        if (reply?.ok === false) warn(`notifierd rejected a message: ${reply.error ?? line}`)
        else if (reply?.event) warn(`notifierd event: ${String(reply.event)}`)
      } catch {
        // The daemon only speaks JSON here; ignore noise.
      }
    }
  }

  scheduleReconnect() {
    if (this.stopped || this.reconnectTimer) return
    const delay = Math.min(1000 * 2 ** Math.min(this.attempt, 4), 15_000)
    this.attempt += 1
    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null
      this.connect()
    }, delay)
    this.reconnectTimer.unref?.()
  }

  maybeSpawn() {
    const config = this.config
    if (!config.spawnDaemon) return
    if (daemonWasStopped()) {
      if (!this.stopNoted) {
        this.stopNoted = true
        warn(
          'notifierd was stopped explicitly; not starting it again ' +
            '(run `python daemon\\notifierd.py start` or `install`)',
        )
      }
      return
    }
    this.stopNoted = false
    if (Date.now() - this.spawnedAt < 60_000) return
    this.spawnedAt = Date.now()
    const args = [this.daemonScript, 'run']
    // Pin the port the plugin is dialing: a stale discovery file must not send
    // the freshly spawned daemon to a different port.
    if (this.port !== DEFAULT_IPC_PORT) args.push('--port', String(this.port))
    if (config.device) args.push('--device', config.device)
    const command = config.pythonPath || 'python'
    try {
      const child = spawn(command, args, {
        detached: true,
        stdio: 'ignore',
        windowsHide: true,
      })
      child.on('error', (error) => {
        warn(`cannot start notifierd (${command}): ${error?.message ?? error}`)
      })
      child.unref()
      const displayArgs = args.map((arg) =>
        arg === this.daemonScript ? relative(PLUGIN_DIR, arg) || arg : arg,
      )
      warn(`notifierd not running (${this.lastError || 'connect failed'}); spawned ${command} ${displayArgs.join(' ')}`)
    } catch (error) {
      warn(`cannot spawn notifierd: ${String(error)}`)
    }
  }

  stop() {
    this.stopped = true
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer)
      this.reconnectTimer = null
    }
    // The daemon drops this source when the socket closes; send an explicit idle
    // first so a lingering half-open socket cannot keep the old colour.
    this.mirror({ mode: 'idle', count: 0, hold_ms: 0 })
    if (!this.released) {
      this.write({ op: 'state', state: 'idle', source: this.source, count: 0, hold_ms: 0 })
    }
    if (this.pending) {
      try {
        this.pending.destroy()
      } catch {
        // Already gone.
      }
      this.pending = null
    }
    const socket = this.socket
    this.socket = null
    this.connected = false
    if (socket) {
      try {
        socket.end()
      } catch {
        // Already closed.
      }
    }
  }
}

/**
 * Register the notifier in the Host context.
 *
 * @param {import('@deepseek-ai/cordis').Context} ctx
 * @param {NotifierConfig} [config]
 */
export function apply(ctx, config) {
  const cfg = normalizeConfig(config)
  const state = new NotifierState({ holdMs: cfg.holdMs, includeSubagents: cfg.includeSubagents })
  const link = new DaemonLink(cfg)
  const publish = () => link.publish(state.snapshot())
  const disposers = []
  const debug = process.env.AGENT_NOTIFIER_DEBUG === '1'
  let eventCount = 0

  const debugEvent = (name, detail) => {
    eventCount += 1
    if (debug) warn(`event #${eventCount} ${name} ${detail ?? ''}`)
  }

  // Turn boundaries: the durable statement that a turn started or ended.
  disposers.push(ctx.on('session/event', (session, event) => {
    if (event?.type !== 'turn/start' && event?.type !== 'turn/end') return
    debugEvent(`session/${event.type}`, sessionId(session))
    state.onSessionEvent(session, event)
    publish()
  }))

  // Agent lifecycle: running/idle edges that do not depend on session events.
  disposers.push(ctx.on('agent/created', (payload) => {
    debugEvent('agent/created', sessionId(payload?.agent?.session))
    state.onAgentCreated(payload?.agent)
    publish()
  }))

  disposers.push(ctx.on('agent/status', (payload) => {
    debugEvent(`agent/status=${payload?.status}`, sessionId(payload?.agent?.session))
    state.onAgentStatus(payload?.agent, payload?.status)
    publish()
  }))

  disposers.push(ctx.on('agent/disposed', (payload) => {
    debugEvent('agent/disposed', '')
    state.onAgentDisposed(payload?.agent)
    publish()
  }))

  // Observe approval prompts without answering them: `next()` stays the answer.
  //
  // `prepend` is load-bearing. A waterfall runs listeners outermost-first and
  // stops descending as soon as an outer listener returns a value instead of
  // calling `next()`. The Remote gateway registers its own `approval/request`
  // listener at boot to ferry the prompt to the browser, and it resolves that
  // listener with the user's decision — so a listener registered after it never
  // runs at all. Sitting outside it keeps this observer in the chain while
  // `next()` still hands the decision to whoever actually answers.
  disposers.push(ctx.on('approval/request', (request, next) => {
    const session = request?.agent?.session
    const id = sessionId(session)
    const key = `approval:${id}:${request?.callId ?? request?.toolName ?? ''}:${Date.now()}`
    debugEvent('approval/request', `${id} ${request?.toolName ?? ''}`)
    if (state.tracksSession(session)) {
      state.attentionStarted(key, 'approval', id)
      publish()
    }
    const settle = () => {
      state.attentionSettled(key)
      publish()
    }
    const pending = next()
    Promise.resolve(pending).then(settle, settle)
    return pending
  }, { prepend: true }))

  // Structured questions the same pass-through way, and for the same reason
  // outside the Remote answerer.
  disposers.push(ctx.on('user-questions/request', (request, next) => {
    const session = request?.agent?.session
    const id = sessionId(session)
    const key = `question:${id}:${request?.wait?.callId ?? request?.callId ?? ''}:${Date.now()}`
    debugEvent('user-questions/request', id)
    if (state.tracksSession(session)) {
      state.attentionStarted(key, 'question', id)
      publish()
    }
    const settle = () => {
      state.attentionSettled(key)
      publish()
    }
    const pending = next()
    Promise.resolve(pending).then(settle, settle)
    return pending
  }, { prepend: true }))

  disposers.push(ctx.on('session/disposed', (session) => {
    state.forgetSession(sessionId(session))
    publish()
  }))

  // The done/error window is time based even when no further event arrives.
  const ticker = setInterval(() => {
    publish()
    if (debug) warn(`tick #${eventCount} mode=${state.snapshot().mode}`)
  }, 2_000)
  ticker.unref?.()

  // A plugin that (re)loads mid-turn has missed every `turn/start` and
  // `agent/status` before it existed, so no later event would ever tell it that
  // work is in flight. The live registry is the only source for "already
  // running"; seeding from it keeps a reload from parking the lamp at idle
  // while an agent is still working.
  for (const agent of ctx.get('agents')?.list() ?? []) state.onAgentCreated(agent)

  link.start()
  publish()
  warn(`active: ${disposers.length} registrations, debug=${debug}`)

  ctx.effect(() => () => {
    clearInterval(ticker)
    for (const dispose of disposers) {
      try {
        dispose()
      } catch {
        // The context may already have removed the listener.
      }
    }
    link.stop()
  })
}

export { DaemonLink, NotifierState, normalizeConfig, DEFAULT_IDLE_RELEASE_MS }
