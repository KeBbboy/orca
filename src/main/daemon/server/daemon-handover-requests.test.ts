import { afterEach, expect, it, vi } from 'vitest'
import * as backend from '../../pty/rust-pty-host/pty-backend'
import type { RustPtyHostClient } from '../../pty/rust-pty-host/rust-pty-host-client'
import * as jobs from '../../windows/windows-pty-job'
import * as inspection from '../endpoint/identity/daemon-process-inspection'
import { createNoopDaemonFileLog } from '../observability/daemon-file-log'
import * as terminal from '../terminal-host/terminal-host-handover'
import { DaemonHandoverController, type DaemonHandoverContext } from './daemon-handover-requests'
import { DaemonServerLifecycle } from './daemon-server-lifecycle'

afterEach(() => {
  vi.useRealTimers()
  vi.restoreAllMocks()
})

function handoverFixture<T>(value: unknown): T {
  // oxlint-disable-next-line typescript/consistent-type-assertions -- SAFETY: only the handover methods and host identity fields used by this controller are exercised here.
  return value as T
}

async function exporting(importFirst = false) {
  const controller = new DaemonHandoverController(73)
  const client = { hostPid: 123, isClosed: false }
  vi.spyOn(backend, 'getActiveRustPtyHostClient').mockReturnValue(
    handoverFixture<RustPtyHostClient>(client)
  )
  const detach = vi.spyOn(backend, 'detachSharedRustPtyHostClient').mockResolvedValue()
  vi.spyOn(terminal, 'exportTerminalHostHandover').mockResolvedValue({
    ok: true,
    exportedCount: 1,
    bundlePath: 'bundle',
    rustHostEndpoint: { socketPath: 's', tokenPath: 't', pidPath: 'p' }
  })
  const sessions = new Map([['s', { detachForHandover: () => {} }]])
  let idle = false
  let deadline = false
  let exited = false
  const onExit = () => {
    exited = true
  }
  const lifecycle = new DaemonServerLifecycle({
    protocolVersion: 73,
    initialAdoptionTimeoutMs: 1000,
    clock: { now: Date.now, setTimeout, clearTimeout: () => {} },
    endpoint: handoverFixture({ unlinkOwnedArtifacts: () => {} }),
    log: createNoopDaemonFileLog(),
    isIdle: () => idle,
    isDraining: () => controller.isDrainingForRelays,
    disposeResources: async () => {},
    onIdleShutdown: onExit,
    onRpcShutdown: onExit,
    onShutdownRequested: () => {
      deadline = true
    },
    onParkWithoutExit: () => {
      deadline = false
    }
  })
  const ctx = handoverFixture<DaemonHandoverContext>({
    tokenPath: () => 'token',
    log: createNoopDaemonFileLog,
    hostHandover: () => ({ sessions }),
    stopHostTerminals: () => {},
    relays: () => ({ idle: () => idle }),
    lifecycle: () => lifecycle,
    admission: () => ({ inFlight: 0 }),
    connections: () => ({ size: 1, get: () => ({}), hasOnlyTransportsFor: () => true })
  })
  const importBundle = (bundlePath: string) =>
    controller.answer(
      {
        type: 'importHandoverState',
        id: 'import',
        payload: { bundlePath, rustHostEndpoint: { socketPath: 's', tokenPath: 't', pidPath: 'p' } }
      },
      'caller',
      ctx
    )
  if (importFirst) {
    vi.spyOn(terminal, 'importTerminalHostHandover').mockResolvedValueOnce({
      importedCount: 2,
      failedCount: 1
    })
    await importBundle('prior')
  }
  await controller.answer(
    { type: 'exportHandoverState', id: 'export', payload: { targetProtocolVersion: 74 } },
    'caller',
    ctx
  )
  const complete = () =>
    controller.answer({ type: 'completeHandoverRetirement', id: 'finish' }, 'caller', ctx)
  return {
    importBundle,
    controller,
    client,
    lifecycle,
    complete,
    detach,
    sessions,
    drain: () => {
      idle = true
    },
    deadline: () => deadline,
    exited: () => exited,
    onExit
  }
}

it('replays a committed import through export, chat drain and retirement while refusing new bundles', async () => {
  const f = await exporting(true)
  const replay = async () => {
    expect(await f.importBundle('prior')).toEqual({ ok: true, importedCount: 2, failedCount: 1 })
    await expect(f.importBundle('new')).rejects.toThrow('Handover export or retirement in progress')
  }
  await replay()
  await f.complete()
  await replay()
  f.drain()
  await f.complete()
  await replay()
})

it('joins concurrent completions and notices the last chat draining during detach without another event', async () => {
  const f = await exporting()
  const pending = Promise.withResolvers<void>()
  f.detach.mockReturnValue(pending.promise)
  const first = f.complete()
  await Promise.resolve()
  expect(f.sessions.size).toBe(0)
  const second = f.complete()
  f.drain()
  pending.resolve()
  expect(await first).toEqual({ retiring: true })
  expect(await second).toEqual({ retiring: true })
  expect(await f.complete()).toEqual({ retiring: true })
  expect(f.controller.isRetired).toBe(true)
})

it('keeps a concurrent completion when the lease expires during an ownership check', async () => {
  vi.useFakeTimers()
  const f = await exporting()
  f.client.isClosed = true
  vi.spyOn(backend, 'getActiveRustPtyHostClient').mockReturnValue(
    handoverFixture<RustPtyHostClient>({ hostPid: 456 })
  )
  const ownership = Promise.withResolvers<boolean>()
  vi.spyOn(backend, 'isDetachedRustPtyHostOwnedByAnotherDaemon').mockReturnValue(ownership.promise)
  await vi.advanceTimersByTimeAsync(30_000)
  expect(f.controller.isExporting).toBe(true)
  expect(await f.complete()).toEqual({ retiring: false, retainedForChats: true })
  ownership.resolve(true)
  await vi.advanceTimersByTimeAsync(30_000)
  expect(f.controller.isDrainingForRelays).toBe(true)
  expect(f.exited()).toBe(false)
  expect(f.detach).not.toHaveBeenCalled()
})

it('retains chats after the closed controller ownership check exhausts its lease retries', async () => {
  vi.useFakeTimers()
  const f = await exporting()
  f.client.isClosed = true
  vi.spyOn(backend, 'isDetachedRustPtyHostOwnedByAnotherDaemon').mockResolvedValue(false)
  f.controller.onClientDisconnected('caller')
  await vi.advanceTimersByTimeAsync(25_000)
  expect(f.controller.isDrainingForRelays).toBe(true)
  expect(f.sessions.size).toBe(0)
  expect(f.exited()).toBe(false)
  f.drain()
  expect(await f.complete()).toEqual({ retiring: true })
})

it('releases a transiently stuck Windows job before the last chat drains', async () => {
  vi.useFakeTimers()
  const f = await exporting()
  vi.spyOn(jobs, 'releaseHostProcessKillOnCloseJob')
    .mockReturnValueOnce(false)
    .mockReturnValue(true)
  await f.complete()
  await vi.advanceTimersByTimeAsync(5000)
  expect(f.exited()).toBe(false)
  f.drain()
  f.lifecycle.reevaluateIdleShutdown()
  await vi.advanceTimersByTimeAsync(0)
  expect(f.deadline()).toBe(true)
  expect(f.exited()).toBe(true)
})

it.each(['idle', 'rpc', 'signal'])(
  'holds %s shutdown after Windows host job release fails',
  async (path) => {
    vi.useFakeTimers()
    const f = await exporting()
    const release = vi.spyOn(jobs, 'releaseHostProcessKillOnCloseJob').mockReturnValue(false)
    const liveness = vi
      .spyOn(inspection, 'inspectProcessLiveness')
      .mockReturnValue({ status: 'unverifiable', reason: 'unavailable' })
    expect(await f.complete()).toEqual({ retiring: false, retainedForChats: true })
    f.lifecycle.onAuthenticatedPair()
    if (path === 'idle') {
      f.drain()
      f.lifecycle.reevaluateIdleShutdown()
    } else if (path === 'rpc') {
      f.lifecycle.finishRpcShutdownWithoutReply(f.lifecycle.beginOrdinaryShutdownFence())
    } else {
      void f.lifecycle.shutdown().then(f.onExit)
    }
    await vi.advanceTimersByTimeAsync(10_000)
    expect(f.deadline()).toBe(false)
    expect(f.exited()).toBe(false)
    if (path === 'signal') {
      liveness.mockImplementation((pid) => ({ status: pid === 123 ? 'exited' : 'live' }))
    } else {
      release.mockReturnValue(true)
    }
    await vi.advanceTimersByTimeAsync(5000)
    expect(f.exited()).toBe(true)
  }
)
