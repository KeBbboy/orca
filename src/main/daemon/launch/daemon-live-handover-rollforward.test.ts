import { execFileSync } from 'node:child_process'
import { DaemonConnectionLostError, DaemonRequestTimeoutError } from '../protocol/daemon-errors'
import { retireLegacyHandoverSource } from './daemon-live-handover-rebind'
import { access, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { resolveRustPtyHostBinary } from '../../pty/rust-pty-host/rust-pty-binary-path'
import {
  configureDetachedRustPtyHost,
  shutdownSharedRustPtyHostClient
} from '../../pty/rust-pty-host/pty-backend'
import { RustPtyHostClient } from '../../pty/rust-pty-host/rust-pty-host-client'
import { createPtySubprocess } from '../pty-subprocess/pty-subprocess'
import { HostTerminalPolicy } from '../admission/host-terminal-policy'
import { HostTerminalLedger } from '../admission/host-terminal-ledger'
import {
  connectRetainedRelays,
  createLegacyDaemonAdapters
} from '../providers/routing/daemon-legacy-adapters'
import { DaemonPtyAdapter } from '../providers/adapter/daemon-pty-adapter'
import {
  disconnectDaemon,
  getProviderRelayHostClients,
  installDaemonProvider
} from '../providers/lifecycle/daemon-provider-state'
import { providerRelayInstanceClient } from '../../provider-relay/provider-relay-instance-signals'
import { DaemonServer } from '../server/daemon-server'
import { HandoverImportReceiptCache } from '../server/daemon-handover-receipt-cache'
import { DaemonClient } from '../transport/client/daemon-client'
import * as daemonLiveHandoverGate from './daemon-live-handover-gate'
import {
  tryCrossProtocolDaemonHandover,
  trySameProtocolDaemonHandover
} from './daemon-live-handover'

describe.skipIf(process.platform === 'win32')(
  'Live daemon handover pre-claim rejection and post-claim roll-forward (STA-25153)',
  () => {
    const tempDirs: string[] = []

    afterEach(async () => {
      await shutdownSharedRustPtyHostClient({ forceKill: true })
      configureDetachedRustPtyHost(null)
      for (const dir of tempDirs.splice(0)) {
        await rm(dir, { recursive: true, force: true }).catch(() => {})
      }
    })

    it.each([
      'connected',
      'disconnected',
      'lost reply',
      'post-claim disconnect',
      'pre-claim disconnect',
      'lost prepare and failed abort'
    ])(
      'preserves detached chats and a counting shell on upgrade (%s)',
      async (scenario) => {
        if (!(await resolveRustPtyHostBinary())) {
          return
        }
        const dir = await mkdtemp(join(tmpdir(), 'orca-chat-ho-'))
        tempDirs.push(dir)
        const interrupted = scenario === 'post-claim disconnect'
        let claimed = false
        configureDetachedRustPtyHost(dir, { isOwnedByAnotherDaemon: async () => claimed })
        const endpoint = (protocolVersion: number) => ({
          protocolVersion,
          socketPath: join(dir, `daemon-v${protocolVersion}.sock`),
          tokenPath: join(dir, `daemon-v${protocolVersion}.token`)
        })
        const legacy = { ...endpoint(73), pidPath: join(dir, 'daemon-v73.pid') }
        const current = endpoint(74)
        const launchNonce = 'source'
        await writeFile(legacy.pidPath, JSON.stringify({ pid: process.pid, launchNonce }))
        let retired = false
        const ledgerDir = join(dir, 'terminals')
        const policy = () => new HostTerminalPolicy(null, { ORCA_DAEMON_MAX_HOST_TERMINALS: '2' })
        const source = new DaemonServer({
          ...legacy,
          launchNonce,
          hostTerminalLedgerDir: ledgerDir,
          terminalLimitPolicy: policy(),
          spawnSubprocess: createPtySubprocess,
          onIdleShutdown: () => {
            retired = true
          }
        })
        const target = new DaemonServer({
          ...current,
          spawnSubprocess: createPtySubprocess,
          terminalLimitPolicy: policy()
        })
        // Both test servers share one Node process. Give the second ledger a distinct live PID.
        Object.assign(target.automaticWork.gate['host'], {
          ledger: new HostTerminalLedger({
            dir: ledgerDir,
            pid: process.ppid,
            maxTerminals: 2,
            log: () => {}
          })
        })
        const old = new DaemonClient(legacy)
        const next = new DaemonClient(current)
        const ownerExecutable = join(dir, 'orca-provider-exec')
        execFileSync(process.platform === 'darwin' ? 'clang' : 'cc', [
          '-std=c11',
          '-O2',
          resolve(__dirname, '../../../../native/provider-exec/provider-exec.c'),
          '-o',
          ownerExecutable
        ])
        const spawn = (chatKey: string) =>
          old.request<{ relayId: string; pid: number }>('relaySpawn', {
            chatKey,
            spec: {
              command: process.execPath,
              args: [
                '-e',
                `process.stdin.on('data', data=>require('fs').appendFileSync('turn',data))`
              ],
              cwd: dir,
              ownerExecutable,
              env: {}
            }
          })
        const attach = async (relayId: string) =>
          old.request('relayAttach', { relayId, fromSeq: 0 })
        const session = { sessionId: 'count', cols: 80, rows: 24 }
        await source.start()
        await target.start()
        try {
          await old.ensureConnectedWithin(3000)
          const shell = await old.request<{ pid: number; incarnationId: string }>(
            'createOrAttach',
            { ...session, env: { PATH: '/usr/bin:/bin', TERM: 'xterm-256color' } }
          )
          let output = ''
          old.onEvent((event) => {
            output += JSON.stringify(event)
          })
          await old.request('write', {
            sessionId: 'count',
            data: 'i=0; while true; do i=$((i+1)); echo count-$i; sleep 0.1; done\n'
          })
          await vi.waitFor(() => expect(output).toContain('count-2'), { timeout: 5000 })
          const idle = await spawn('idle')
          const active = await spawn('active')
          await attach(active.relayId)
          const write = async (data: string) =>
            old.request('relayWrite', { relayId: active.relayId, data })
          await write('before')
          const turn = async () => (await readFile(join(dir, 'turn'), 'utf8')).trim()
          await vi.waitFor(async () => expect(await turn()).toBe('before'))
          old.disconnect()
          await old.ensureConnectedWithin(3000)
          for (const payload of [
            undefined,
            { targetProtocolVersion: 73 },
            { targetProtocolVersion: 74.5 }
          ]) {
            expect(await old.request('exportHandoverState', payload)).toEqual({
              ok: false,
              reason: 'provider_relays_active'
            })
          }
          if (scenario === 'lost prepare and failed abort') {
            const prepare = RustPtyHostClient.prototype.prepareHandover
            vi.spyOn(RustPtyHostClient.prototype, 'prepareHandover').mockImplementationOnce(
              async function (this: RustPtyHostClient, id) {
                await prepare.call(this, id)
                throw new Error('prepare timed out')
              }
            )
            vi.spyOn(RustPtyHostClient.prototype, 'abortHandover').mockRejectedValueOnce(
              new Error('abort timed out')
            )
            const exportState = () =>
              old.request('exportHandoverState', { targetProtocolVersion: 74 })
            await expect(exportState()).rejects.toThrow('prepare timed out')
            expect(await exportState()).toEqual({
              ok: false,
              reason: 'handover_already_in_progress'
            })
            old.disconnect()
            await old.ensureConnectedWithin(3000)
            await vi.waitFor(async () =>
              expect(await old.request('canImportHandover', undefined)).toEqual({ ok: true })
            )
            await old.request('createOrAttach', { ...session, attachOnly: true })
            output = ''
            await vi.waitFor(() => expect(output).toMatch(/count-\d+/))
            return
          }
          old.disconnect()
          vi.spyOn(daemonLiveHandoverGate, 'liveHandoverDeclineReason').mockResolvedValue(null)
          if (scenario === 'connected') {
            const requests = vi.spyOn(DaemonClient.prototype, 'request')
            let stagedStarted = false
            const result = await trySameProtocolDaemonHandover({
              ...legacy,
              runtimeDir: dir,
              launchStaged: async (socketPath, tokenPath) => {
                const staged = new DaemonServer({
                  socketPath,
                  tokenPath,
                  protocolVersion: 73,
                  spawnSubprocess: createPtySubprocess
                })
                await staged.start()
                stagedStarted = true
                return { socketPath, tokenPath, shutdown: staged.shutdown, isAlive: () => true }
              }
            })
            expect(stagedStarted).toBe(true)
            const index = requests.mock.calls.findIndex(([type]) => type === 'exportHandoverState')
            expect(index).toBeGreaterThanOrEqual(0)
            expect(await requests.mock.results[index].value).toEqual({
              ok: false,
              reason: 'provider_relays_active'
            })
            requests.mockRestore()
            expect(result).toBeNull()
            expect(source.host.listSessions()).toHaveLength(1)
          }
          const original = DaemonClient.prototype.request
          let completions = 0
          const spy = vi
            .spyOn(DaemonClient.prototype, 'request')
            .mockImplementation(async function (
              this: DaemonClient,
              type,
              payload,
              timeout,
              signal
            ) {
              if (type === 'completeHandoverRetirement') {
                completions++
                if (interrupted && completions === 1) {
                  this.disconnect()
                  throw new Error('updater stopped')
                }
                claimed = true
              }
              const reply = await original.call(this, type, payload, timeout, signal)
              if (type === 'exportHandoverState' && scenario === 'pre-claim disconnect') {
                this.disconnect()
                throw new DaemonConnectionLostError('interrupted')
              }
              if (
                type === 'completeHandoverRetirement' &&
                (scenario === 'lost reply' || interrupted)
              ) {
                throw new DaemonRequestTimeoutError('lost')
              }
              return reply
            })
          const aborted = scenario === 'pre-claim disconnect'
          const retained = new Set<DaemonClient>()
          if (aborted) {
            expect(await tryCrossProtocolDaemonHandover({ legacy, current })).toBe('skipped')
          } else {
            expect(await createLegacyDaemonAdapters(dir, dir, current, retained)).toEqual([])
            expect(retained.size).toBe(1)
            expect(completions).toBe(interrupted ? 2 : 1)
          }
          spy.mockRestore()
          if (scenario === 'lost reply') {
            expect(await retireLegacyHandoverSource(old, legacy, 'different-start')).toBe('unknown')
          }
          await vi.waitFor(() => expect(source.host.listSessions()).toHaveLength(aborted ? 1 : 0), {
            timeout: 5000
          })
          await old.ensureConnectedWithin(3000)
          await access(legacy.pidPath)
          await attach(idle.relayId)
          await attach(active.relayId)
          await write('after')
          await vi.waitFor(async () => expect(await turn()).toBe('before\nafter'))
          expect(() => process.kill(idle.pid, 0)).not.toThrow()
          if (!aborted) {
            await expect(
              old.request('createOrAttach', { ...session, sessionId: 'new' })
            ).rejects.toThrow(/temporarily unavailable/)
            expect(await spawn('new')).toEqual({ refused: 'unavailable' })
            expect(await old.request('exportHandoverState', { targetProtocolVersion: 74 })).toEqual(
              { ok: false, reason: 'handover_already_retired' }
            )
            expect(await old.request('shutdownIfIdle', undefined)).toEqual({ retiring: false })
            await next.ensureConnectedWithin(3000)
            if (interrupted) {
              await connectRetainedRelays(dir, retained)
              expect([...retained][0]?.getDaemonIdentity()?.retainedForChats).toBe(true)
            }
            if (scenario === 'connected') {
              vi.mocked(daemonLiveHandoverGate.liveHandoverDeclineReason).mockResolvedValueOnce(
                'host already gone'
              )
              expect(await createLegacyDaemonAdapters(dir, dir, current)).toEqual([])
              const instance = old.getDaemonIdentity()!.launchNonce
              old.disconnect()
              await connectRetainedRelays(dir, retained)
              installDaemonProvider(
                null,
                new DaemonPtyAdapter({ ...current, historyPath: dir, runtimeDir: dir }),
                retained
              )
              try {
                const relay = await providerRelayInstanceClient(
                  async () => getProviderRelayHostClients(),
                  instance,
                  3000
                )
                expect(relay?.getDaemonIdentity()?.retainedForChats).toBe(true)
                await relay!.request('relayAttach', { relayId: active.relayId, fromSeq: 0 })
                await relay!.request('relayWrite', { relayId: active.relayId, data: 'inventory' })
                await vi.waitFor(async () => expect(await turn()).toBe('before\nafter\ninventory'))
              } finally {
                await disconnectDaemon()
              }
              await old.ensureConnectedWithin(3000)
              expect(
                await next.request('createOrAttach', { ...session, sessionId: 'second' })
              ).toMatchObject({
                isNew: true,
                hostTerminalUsage: { terminalsInUse: 2, maxTerminals: 2 }
              })
              await next.request('kill', { sessionId: 'second' })
            }
          }
          const owner = aborted ? old : next
          const attached = await owner.request('createOrAttach', { ...session, attachOnly: true })
          expect(attached).toMatchObject({
            isNew: false,
            pid: shell.pid,
            incarnationId: shell.incarnationId
          })
          output = ''
          owner.onEvent((event) => {
            output += JSON.stringify(event)
          })
          await vi.waitFor(() => expect(output).toMatch(/count-\d+/), { timeout: 5000 })
          await owner.request('kill', { sessionId: 'count' })
          await old.request('relayClose', { relayId: idle.relayId })
          expect(retired).toBe(false)
          if (scenario === 'disconnected') {
            old.disconnect()
            await vi.waitFor(() => expect(source['connections'].size).toBe(0))
            await source['relays'].close(active.relayId, undefined)
          } else {
            expect(await old.request('relayClose', { relayId: active.relayId })).toEqual({
              closed: true
            })
          }
          if (!aborted) {
            await vi.waitFor(() => expect(retired).toBe(true), { timeout: 5000 })
            await expect(access(legacy.tokenPath)).rejects.toThrow()
            if (interrupted) {
              await vi.waitFor(() => expect(retained.size).toBe(0))
            }
          }
        } finally {
          vi.restoreAllMocks()
          old.disconnect()
          next.disconnect()
          await target.shutdown()
          await source.shutdown()
        }
      },
      30000
    )

    it('keeps all live sessions on the old daemon when handover import fails before the claim', async () => {
      const bin = await resolveRustPtyHostBinary()
      if (!bin) {
        return
      }
      const dir = await mkdtemp(join(tmpdir(), 'orca-daemon-ho-preclaim-'))
      tempDirs.push(dir)
      configureDetachedRustPtyHost(dir)

      const sock69 = join(dir, 'daemon-v69.sock')
      const tok69 = join(dir, 'daemon-v69.token')
      const pid69 = join(dir, 'daemon-v69.pid')
      const sock70 = join(dir, 'daemon-v70.sock')
      const tok70 = join(dir, 'daemon-v70.token')

      const daemonA = new DaemonServer({
        socketPath: sock69,
        tokenPath: tok69,
        protocolVersion: 69,
        spawnSubprocess: (opts) => createPtySubprocess(opts)
      })
      const daemonC = new DaemonServer({
        socketPath: sock70,
        tokenPath: tok70,
        protocolVersion: 70,
        spawnSubprocess: (opts) => createPtySubprocess(opts)
      })
      await daemonA.start()
      await daemonC.start()

      const gateSpy = vi
        .spyOn(daemonLiveHandoverGate, 'liveHandoverDeclineReason')
        .mockResolvedValue(null)
      const originalRequest: DaemonClient['request'] = Object.getOwnPropertyDescriptor(
        DaemonClient.prototype,
        'request'
      )?.value
      const requestSpy = vi
        .spyOn(DaemonClient.prototype, 'request')
        .mockImplementation(async function (this: DaemonClient, type, payload, timeoutMs, signal) {
          const result = await originalRequest.call(this, type, payload, timeoutMs, signal)
          if (
            type === 'exportHandoverState' &&
            typeof result === 'object' &&
            result !== null &&
            'ok' in result &&
            result.ok === true &&
            'bundlePath' in result &&
            typeof result.bundlePath === 'string'
          ) {
            const raw = await readFile(result.bundlePath, 'utf8')
            await writeFile(result.bundlePath, raw.slice(0, Math.max(1, raw.length - 20)), 'utf8')
          }
          return result
        })

      try {
        const clientA = new DaemonClient({
          socketPath: sock69,
          tokenPath: tok69,
          protocolVersion: 69
        })
        await clientA.ensureConnectedWithin(3_000)
        const created = await clientA.request<{ pid: number; incarnationId: string }>(
          'createOrAttach',
          {
            sessionId: 'sess-before-claim',
            cols: 80,
            rows: 24,
            env: { PATH: '/usr/bin:/bin', TERM: 'xterm-256color', PS1: 'PRE> ' }
          }
        )
        let outA = ''
        clientA.onEvent((evt: unknown) => {
          if (
            typeof evt === 'object' &&
            evt !== null &&
            'event' in evt &&
            evt.event === 'data' &&
            'payload' in evt &&
            typeof evt.payload === 'object' &&
            evt.payload !== null &&
            'data' in evt.payload &&
            typeof evt.payload.data === 'string'
          ) {
            outA += evt.payload.data
          }
        })
        await clientA.request('write', {
          sessionId: 'sess-before-claim',
          data: 'export PRE_CLAIM_TOKEN=still_old_1; echo "READY_PRE"\n'
        })
        await vi.waitFor(() => expect(outA).toContain('READY_PRE'), { timeout: 5_000 })
        clientA.disconnect()

        const migrated = await tryCrossProtocolDaemonHandover({
          legacy: { protocolVersion: 69, socketPath: sock69, tokenPath: tok69, pidPath: pid69 },
          current: { protocolVersion: 70, socketPath: sock70, tokenPath: tok70 }
        })
        expect(migrated).toBe('skipped')
        expect(daemonA.host.listSessions()).toHaveLength(1)
        expect(daemonC.host.listSessions()).toHaveLength(0)

        const verifyA = new DaemonClient({
          socketPath: sock69,
          tokenPath: tok69,
          protocolVersion: 69
        })
        await verifyA.ensureConnectedWithin(3_000)
        let verifyOut = ''
        verifyA.onEvent((evt: unknown) => {
          if (
            typeof evt === 'object' &&
            evt !== null &&
            'event' in evt &&
            evt.event === 'data' &&
            'payload' in evt &&
            typeof evt.payload === 'object' &&
            evt.payload !== null &&
            'data' in evt.payload &&
            typeof evt.payload.data === 'string'
          ) {
            verifyOut += evt.payload.data
          }
        })
        const reattached = await verifyA.request<{
          isNew: boolean
          pid: number
          incarnationId: string
        }>('createOrAttach', {
          sessionId: 'sess-before-claim',
          cols: 80,
          rows: 24,
          attachOnly: true
        })
        expect(reattached.isNew).toBe(false)
        expect(reattached.pid).toBe(created.pid)
        expect(reattached.incarnationId).toBe(created.incarnationId)
        await verifyA.request('write', {
          sessionId: 'sess-before-claim',
          data: 'echo "AFTER_PRE=$PRE_CLAIM_TOKEN"\n'
        })
        await vi.waitFor(() => expect(verifyOut).toContain('AFTER_PRE=still_old_1'), {
          timeout: 5_000
        })
        await verifyA.request('kill', { sessionId: 'sess-before-claim' })
        verifyA.disconnect()
      } finally {
        requestSpy.mockRestore()
        gateSpy.mockRestore()
        await daemonC.shutdown().catch(() => {})
        await daemonA.shutdown().catch(() => {})
      }
    })

    it('rolls forward on the new daemon when output hydration or stream resume fails after the claim', async () => {
      const bin = await resolveRustPtyHostBinary()
      if (!bin) {
        return
      }
      const dir = await mkdtemp(join(tmpdir(), 'orca-daemon-ho-postclaim-'))
      tempDirs.push(dir)
      configureDetachedRustPtyHost(dir)

      const sock69 = join(dir, 'daemon-v69.sock')
      const tok69 = join(dir, 'daemon-v69.token')
      const pid69 = join(dir, 'daemon-v69.pid')
      const sock70 = join(dir, 'daemon-v70.sock')
      const tok70 = join(dir, 'daemon-v70.token')

      const daemonA = new DaemonServer({
        socketPath: sock69,
        tokenPath: tok69,
        protocolVersion: 69,
        spawnSubprocess: (opts) => createPtySubprocess(opts)
      })
      const daemonC = new DaemonServer({
        socketPath: sock70,
        tokenPath: tok70,
        protocolVersion: 70,
        spawnSubprocess: (opts) => createPtySubprocess(opts)
      })
      await daemonA.start()
      await daemonC.start()

      const gateSpy = vi
        .spyOn(daemonLiveHandoverGate, 'liveHandoverDeclineReason')
        .mockResolvedValue(null)
      let exportedBundlePath: string | null = null
      let exportedEndpoint: unknown = null
      const originalRequest: DaemonClient['request'] = Object.getOwnPropertyDescriptor(
        DaemonClient.prototype,
        'request'
      )?.value
      const requestSpy = vi
        .spyOn(DaemonClient.prototype, 'request')
        .mockImplementation(async function (this: DaemonClient, type, payload, timeoutMs, signal) {
          const result = await originalRequest.call(this, type, payload, timeoutMs, signal)
          if (
            type === 'exportHandoverState' &&
            typeof result === 'object' &&
            result !== null &&
            'ok' in result &&
            result.ok === true &&
            'bundlePath' in result &&
            typeof result.bundlePath === 'string'
          ) {
            exportedBundlePath = result.bundlePath
            exportedEndpoint = 'rustHostEndpoint' in result ? result.rustHostEndpoint : null
            const lines = (await readFile(result.bundlePath, 'utf8')).trim().split('\n')
            const mutated = lines.map((line, index) => {
              if (index === 0) {
                return line
              }
              const parsed: unknown = JSON.parse(line)
              if (
                typeof parsed === 'object' &&
                parsed !== null &&
                'sessionId' in parsed &&
                parsed.sessionId === 'sess-bad-output'
              ) {
                return JSON.stringify({ ...parsed, output: null })
              }
              return line
            })
            await writeFile(result.bundlePath, `${mutated.join('\n')}\n`, 'utf8')
          }
          return result
        })

      const originalResume: RustPtyHostClient['resumeStream'] = Object.getOwnPropertyDescriptor(
        RustPtyHostClient.prototype,
        'resumeStream'
      )?.value
      let resumeCalls = 0
      const resumeSpy = vi
        .spyOn(RustPtyHostClient.prototype, 'resumeStream')
        .mockImplementation(async function (this: RustPtyHostClient, timeoutMs) {
          resumeCalls += 1
          if (resumeCalls === 1) {
            throw new Error('transient resume failure')
          }
          return originalResume.call(this, timeoutMs)
        })

      const originalConnectDetached = RustPtyHostClient.connectDetached.bind(RustPtyHostClient)
      let claimCalls = 0
      const connectSpy = vi
        .spyOn(RustPtyHostClient, 'connectDetached')
        .mockImplementation(async (params) => {
          if (params.claimController) {
            claimCalls += 1
          }
          return originalConnectDetached(params)
        })

      try {
        const clientA = new DaemonClient({
          socketPath: sock69,
          tokenPath: tok69,
          protocolVersion: 69
        })
        await clientA.ensureConnectedWithin(3_000)

        const good = await clientA.request<{ pid: number; incarnationId: string }>(
          'createOrAttach',
          {
            sessionId: 'sess-good',
            cols: 80,
            rows: 24,
            env: { PATH: '/usr/bin:/bin', TERM: 'xterm-256color', PS1: 'GOOD> ' }
          }
        )
        const bad = await clientA.request<{ pid: number; incarnationId: string }>(
          'createOrAttach',
          {
            sessionId: 'sess-bad-output',
            cols: 80,
            rows: 24,
            env: { PATH: '/usr/bin:/bin', TERM: 'xterm-256color', PS1: 'BAD> ' }
          }
        )

        const outputsA: Record<string, string> = { 'sess-good': '', 'sess-bad-output': '' }
        clientA.onEvent((evt: unknown) => {
          if (
            typeof evt === 'object' &&
            evt !== null &&
            'event' in evt &&
            evt.event === 'data' &&
            'sessionId' in evt &&
            typeof evt.sessionId === 'string' &&
            'payload' in evt &&
            typeof evt.payload === 'object' &&
            evt.payload !== null &&
            'data' in evt.payload &&
            typeof evt.payload.data === 'string'
          ) {
            outputsA[evt.sessionId] = (outputsA[evt.sessionId] ?? '') + evt.payload.data
          }
        })
        await clientA.request('write', {
          sessionId: 'sess-good',
          data: 'export GOOD_TOKEN=alive_good; printf "GOOD_%s\\n" "BEFORE"\n'
        })
        await clientA.request('write', {
          sessionId: 'sess-bad-output',
          data: 'export BAD_TOKEN=alive_bad; printf "BAD_%s\\n" "BEFORE"\n'
        })
        await vi.waitFor(
          () => {
            expect(outputsA['sess-good']).toContain('GOOD_BEFORE')
            expect(outputsA['sess-bad-output']).toContain('BAD_BEFORE')
          },
          { timeout: 5_000 }
        )
        clientA.disconnect()

        const migrated = await tryCrossProtocolDaemonHandover({
          legacy: { protocolVersion: 69, socketPath: sock69, tokenPath: tok69, pidPath: pid69 },
          current: { protocolVersion: 70, socketPath: sock70, tokenPath: tok70 }
        })
        expect(migrated).toBe('retired')
        expect(resumeCalls).toBe(2)
        expect(claimCalls).toBe(1)
        expect(daemonA.host.listSessions()).toHaveLength(0)

        const clientC = new DaemonClient({
          socketPath: sock70,
          tokenPath: tok70,
          protocolVersion: 70
        })
        await clientC.ensureConnectedWithin(3_000)

        // A failing unrelated bundle must not evict an earlier bundle's cached receipt.
        await expect(
          clientC.request('importHandoverState', {
            bundlePath: join(dir, '.ho-bundle-bogus.json'),
            rustHostEndpoint: exportedEndpoint
          })
        ).rejects.toThrow()
        const repeatImport = await clientC.request<{
          ok: true
          importedCount: number
          failedCount: number
        }>('importHandoverState', {
          bundlePath: exportedBundlePath,
          rustHostEndpoint: exportedEndpoint
        })
        expect(repeatImport).toEqual({ ok: true, importedCount: 2, failedCount: 0 })
        expect(claimCalls).toBe(1)

        const outputsC: Record<string, string> = { 'sess-good': '', 'sess-bad-output': '' }
        clientC.onEvent((evt: unknown) => {
          if (
            typeof evt === 'object' &&
            evt !== null &&
            'event' in evt &&
            evt.event === 'data' &&
            'sessionId' in evt &&
            typeof evt.sessionId === 'string' &&
            'payload' in evt &&
            typeof evt.payload === 'object' &&
            evt.payload !== null &&
            'data' in evt.payload &&
            typeof evt.payload.data === 'string'
          ) {
            outputsC[evt.sessionId] = (outputsC[evt.sessionId] ?? '') + evt.payload.data
          }
        })

        const goodAttached = await clientC.request<{
          isNew: boolean
          pid: number
          incarnationId: string
          snapshot: { snapshotAnsi?: string } | null
        }>('createOrAttach', {
          sessionId: 'sess-good',
          cols: 80,
          rows: 24,
          attachOnly: true
        })
        expect(goodAttached.isNew).toBe(false)
        expect(goodAttached.pid).toBe(good.pid)
        expect(goodAttached.incarnationId).toBe(good.incarnationId)
        expect(goodAttached.snapshot?.snapshotAnsi).toContain('GOOD_BEFORE')

        const badAttached = await clientC.request<{
          isNew: boolean
          pid: number
          incarnationId: string
          snapshot: { snapshotAnsi?: string } | null
        }>('createOrAttach', {
          sessionId: 'sess-bad-output',
          cols: 80,
          rows: 24,
          attachOnly: true
        })
        expect(badAttached.isNew).toBe(false)
        expect(badAttached.pid).toBe(bad.pid)
        expect(badAttached.incarnationId).toBe(bad.incarnationId)
        expect(badAttached.snapshot?.snapshotAnsi ?? '').not.toContain('BAD_BEFORE')

        await clientC.request('write', {
          sessionId: 'sess-good',
          data: 'echo "AFTER_GOOD=$GOOD_TOKEN"\n'
        })
        await clientC.request('write', {
          sessionId: 'sess-bad-output',
          data: 'echo "AFTER_BAD=$BAD_TOKEN"\n'
        })
        await vi.waitFor(
          () => {
            expect(outputsC['sess-good']).toContain('AFTER_GOOD=alive_good')
            expect(outputsC['sess-bad-output']).toContain('AFTER_BAD=alive_bad')
          },
          { timeout: 5_000 }
        )

        await clientC.request('kill', { sessionId: 'sess-good' })
        await clientC.request('kill', { sessionId: 'sess-bad-output' })
        clientC.disconnect()
      } finally {
        connectSpy.mockRestore()
        resumeSpy.mockRestore()
        requestSpy.mockRestore()
        gateSpy.mockRestore()
        await daemonC.shutdown().catch(() => {})
        await daemonA.shutdown().catch(() => {})
      }
    })

    it('never evicts settled handover receipts when unrelated failing imports run at cache capacity', async () => {
      const cache = new HandoverImportReceiptCache()
      for (let i = 0; i < 8; i += 1) {
        await cache.track(`/tmp/bundle-${i}.json`, async () => ({
          ok: true,
          importedCount: i + 1,
          failedCount: 0
        }))
      }
      await expect(
        cache.track('/tmp/bad-bundle.json', async () => {
          throw new Error('pre-claim validation failed')
        })
      ).rejects.toThrow(/pre-claim validation failed/)
      expect(await cache.get('/tmp/bundle-0.json')).toEqual({
        ok: true,
        importedCount: 1,
        failedCount: 0
      })
      expect(cache.get('/tmp/bad-bundle.json')).toBeUndefined()
    })
  }
)
