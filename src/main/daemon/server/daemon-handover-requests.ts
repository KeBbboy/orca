import { rm } from 'node:fs/promises'
import { dirname } from 'node:path'
import {
  detachSharedRustPtyHostClient,
  getActiveRustPtyHostClient,
  isDetachedRustPtyHostOwnedByAnotherDaemon
} from '../../pty/rust-pty-host/pty-backend'
import type { RustPtyHostClient } from '../../pty/rust-pty-host/rust-pty-host-client'
import type { CompleteHandoverRetirementResult } from '../protocol/daemon-handover-protocol'
import type { DaemonRequest } from '../protocol/daemon-rpc-contract'
import {
  abortTerminalHostHandover,
  detachTerminalHostSessionsForHandover,
  exportTerminalHostHandover
} from '../terminal-host/terminal-host-handover'
import { releaseHostProcessKillOnCloseJob } from '../../windows/windows-pty-job'
import {
  HandoverImportReceiptCache,
  type DaemonHandoverContext
} from './daemon-handover-receipt-cache'
import { isSoleConnectedDaemonClient } from './daemon-shutdown-requests'

export type { DaemonHandoverContext }

const EXPORT_ABANDON_TIMEOUT_MS = 30_000
const MAX_POST_EVICTION_ABORT_RETRIES = 10

export class DaemonHandoverController {
  private state: 'idle' | 'exporting' | 'draining-relays' | 'retired' = 'idle'
  private exportAllowActiveRelays = false
  private retirement: Promise<CompleteHandoverRetirementResult> | null = null
  private preparingExport = false
  private exportGeneration = 0
  private postEvictionAbortRetries = 0
  private exportedRustClient: RustPtyHostClient | null = null
  private exportingClientId: string | null = null
  private exportingCtx: DaemonHandoverContext | null = null
  private exportAbandonTimer: ReturnType<typeof setTimeout> | null = null
  private readonly importReceipts = new HandoverImportReceiptCache()

  constructor(private readonly protocolVersion: number) {}

  get acceptsNewWork(): boolean {
    return this.state === 'idle'
  }
  get isDrainingForRelays(): boolean {
    return this.state === 'draining-relays'
  }

  get isExporting(): boolean {
    return this.state === 'exporting'
  }

  get isRetired(): boolean {
    return this.state === 'retired'
  }

  get busy(): boolean {
    return this.isExporting || this.importReceipts.busy
  }

  answer(
    request: DaemonRequest,
    clientId: string,
    ctx: DaemonHandoverContext
  ): Promise<unknown> | null {
    if (request.type === 'canImportHandover') {
      return Promise.resolve(this.importReceipts.canImport(ctx, this.acceptsNewWork))
    }
    if (request.type === 'exportHandoverState') {
      return this.exportState(clientId, ctx, request.payload?.targetProtocolVersion)
    }
    if (request.type === 'abortHandoverState') {
      return this.abortState(ctx)
    }
    if (request.type === 'importHandoverState') {
      const receipt = this.importReceipts.get(request.payload.bundlePath)
      if (receipt) {
        return receipt
      }
      return this.acceptsNewWork
        ? this.importReceipts.importState(request.payload, ctx)
        : Promise.reject(new Error('Handover export or retirement in progress'))
    }
    if (request.type === 'completeHandoverRetirement') {
      return this.completeRetirement(clientId, request.id, ctx)
    }
    if (request.type === 'rebindEndpoint') {
      return this.rebind(request.payload, ctx)
    }
    if (request.type === 'shutdownIfIdle') {
      return this.busy ? Promise.resolve({ retiring: false }) : null
    }
    return null
  }

  onClientDisconnected(clientId: string): void {
    if (this.isExporting && this.exportingClientId === clientId) {
      void this.abortAbandonedExport('client_disconnected')
    }
  }

  private clearExportLease(): void {
    clearTimeout(this.exportAbandonTimer ?? undefined)
    this.exportAbandonTimer = null
    this.exportAllowActiveRelays = false
    this.exportingClientId = null
    this.exportingCtx = null
    this.postEvictionAbortRetries = 0
  }

  private resetExportState(): void {
    this.state = 'idle'
    this.exportedRustClient = null
    this.clearExportLease()
  }

  private armExportLease(timeoutMs = EXPORT_ABANDON_TIMEOUT_MS): void {
    clearTimeout(this.exportAbandonTimer ?? undefined)
    this.exportAbandonTimer = setTimeout(() => {
      void this.abortAbandonedExport('lease_timeout')
    }, timeoutMs)
    this.exportAbandonTimer.unref?.()
  }

  private async abortAbandonedExport(reason: string): Promise<void> {
    if (!this.isExporting || !this.exportingCtx) {
      return
    }
    const ctx = this.exportingCtx
    try {
      await this.abortState(ctx, reason)
    } catch (error) {
      ctx.log().log('handover-abort-failed', {
        reason,
        error: error instanceof Error ? error.message : String(error)
      })
    }
  }

  private async exportState(
    clientId: string,
    ctx: DaemonHandoverContext,
    target = 0
  ): Promise<unknown> {
    const allowActiveRelays = Number.isSafeInteger(target) && target > this.protocolVersion
    const decline =
      this.isRetired || this.isDrainingForRelays
        ? 'handover_already_retired'
        : this.importReceipts.busy
          ? 'handover_import_in_progress'
          : this.isExporting || this.preparingExport
            ? 'handover_already_in_progress'
            : ctx.admission().inFlight > 0
              ? 'spawns_in_flight'
              : !allowActiveRelays && !ctx.relays().idle()
                ? 'provider_relays_active'
                : !isSoleConnectedDaemonClient(ctx.connections(), clientId)
                  ? 'other_clients_connected'
                  : null
    if (decline) {
      return { ok: false, reason: decline }
    }
    this.state = 'exporting'
    const generation = ++this.exportGeneration
    this.exportAllowActiveRelays = allowActiveRelays
    this.exportingClientId = clientId
    this.exportingCtx = ctx
    this.exportedRustClient = getActiveRustPtyHostClient()
    this.preparingExport = true
    try {
      const result = await exportTerminalHostHandover(
        ctx.hostHandover(),
        dirname(ctx.tokenPath()),
        !ctx.relays().idle()
      )
      if (!this.isExporting || generation !== this.exportGeneration) {
        if (result.ok) {
          await rm(result.bundlePath, { force: true }).catch(() => {})
        }
        return { ok: false, reason: 'handover_aborted' }
      }
      if (!result.ok) {
        this.resetExportState()
      } else {
        this.armExportLease()
        ctx.log().log('handover-exported', { count: result.exportedCount })
      }
      return result
    } catch (error) {
      if (this.isExporting && generation === this.exportGeneration) {
        await this.abortAbandonedExport('export_failed')
      }
      throw error
    } finally {
      this.preparingExport = false
    }
  }

  private async abortState(
    ctx: DaemonHandoverContext,
    abandonedReason?: string
  ): Promise<{ ok: true }> {
    if (!this.isExporting || !this.exportingClientId) {
      return { ok: true }
    }
    const generation = this.exportGeneration
    const current = () => this.isExporting && this.exportGeneration === generation
    const client = this.exportedRustClient
    if (client?.isClosed || client !== getActiveRustPtyHostClient()) {
      const claimed = await isDetachedRustPtyHostOwnedByAnotherDaemon().catch(() => false)
      if (!current()) {
        return { ok: true }
      }
      if (!claimed && this.postEvictionAbortRetries++ < MAX_POST_EVICTION_ABORT_RETRIES) {
        this.armExportLease(2_000)
        return { ok: true }
      }
      await this.finishCommit('abort-after-commit', ctx, (close) =>
        ctx.lifecycle().finishRpcShutdownWithoutReply(close)
      )
      return { ok: true }
    }
    try {
      await abortTerminalHostHandover()
    } catch (error) {
      if (current()) {
        this.armExportLease()
      }
      throw error
    }
    if (!current()) {
      return { ok: true }
    }
    this.resetExportState()
    ctx.lifecycle().reevaluateIdleShutdown()
    ctx.log().log('handover-aborted', abandonedReason ? { abandonedReason } : undefined)
    return { ok: true }
  }

  private completeRetirement(
    clientId: string,
    requestId: string,
    ctx: DaemonHandoverContext
  ): Promise<CompleteHandoverRetirementResult> {
    const controlSocket = ctx.connections().get(clientId)?.controlSocket
    return this.finishCommit('complete-retirement', ctx, (serverClose) => {
      if (controlSocket) {
        ctx.lifecycle().deferRpcShutdownUntilReply(clientId, requestId, controlSocket, serverClose)
      } else {
        ctx.lifecycle().finishRpcShutdownWithoutReply(serverClose)
      }
    })
  }

  private finishCommit(
    phase: 'complete-retirement' | 'abort-after-commit',
    ctx: DaemonHandoverContext,
    finishExit: (serverClose: Promise<void>) => void
  ): Promise<CompleteHandoverRetirementResult> {
    if (this.retirement) {
      return this.retirement
    }
    if (this.acceptsNewWork) {
      return Promise.reject(new Error('No handover in progress'))
    }
    const exportedClient = this.exportedRustClient
    const hostPid = exportedClient?.hostPid ?? null
    const retain =
      (this.exportAllowActiveRelays || this.isDrainingForRelays) && !ctx.relays().idle()
    const firstCommit = this.isExporting
    this.exportedRustClient = null
    this.clearExportLease()
    this.state = retain ? 'draining-relays' : 'retired'
    if (firstCommit && !releaseHostProcessKillOnCloseJob()) {
      ctx.lifecycle().protectAdoptedHost(hostPid)
      ctx.log().log('handover-windows-job-release-failed', { phase })
    }
    const fence = () => {
      this.state = 'retired'
      const close = ctx.lifecycle().beginOrdinaryShutdownFence()
      ctx.lifecycle().unlinkOwnedArtifacts()
      return close
    }
    const serverClose = retain ? null : fence()
    this.retirement = Promise.resolve().then(
      async (): Promise<CompleteHandoverRetirementResult> => {
        if (firstCommit) {
          ctx.stopHostTerminals()
          detachTerminalHostSessionsForHandover(ctx.hostHandover())
          if (exportedClient && getActiveRustPtyHostClient() === exportedClient) {
            await detachSharedRustPtyHostClient().catch(() => {})
          }
        }
        if (!serverClose && !ctx.relays().idle()) {
          ctx.lifecycle().requestDrainRetirement()
          this.retirement = null
          return { retiring: false, retainedForChats: true }
        }
        finishExit(serverClose ?? fence())
        return { retiring: true }
      }
    )
    return this.retirement
  }

  private rebind(
    payload: { socketPath: string; tokenPath: string; pidPath?: string },
    ctx: DaemonHandoverContext
  ): Promise<{ rebound: true }> {
    if (this.importReceipts.busy) {
      return Promise.reject(new Error('Handover import still in progress'))
    }
    return ctx.rebindEndpoint(payload).then(() => {
      ctx.log().log('handover-endpoint-rebound', { socketPath: payload.socketPath })
      return { rebound: true as const }
    })
  }
}
