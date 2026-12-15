import type { NativeChatUsageLimitCut } from '../../../../shared/native-chat/transcript/continuation/native-chat-usage-limit-cut'
import {
  agentSessionAccountHomePath,
  type AgentSessionAccountHome
} from '../../../../shared/agent-session/lifecycle/accounts/agent-session-account-home'
import {
  switchFreeIdentity,
  type HostUsageLimitCut,
  type SwitchReset
} from './structured-agent-session-usage-limit-chain'
import { withMovedCutReset } from './structured-agent-session-usage-limit-account-schedule'
import type {
  UsageLimitAccountLabel,
  UsageLimitAccountScope
} from './structured-agent-session-usage-limit-account-types'
import {
  sameAccountHome,
  type UsageLimitRelaunchedCuts
} from './structured-agent-session-usage-limit-relaunch'
import type {
  UsageLimitSavedAccountMove,
  UsageLimitSavedAccountResets
} from './structured-agent-session-usage-limit-saved-accounts'
import type { AgentSessionRecordStore } from '../../../runtime/agent-session/records/agent-session-record-store'
import { isSignedOutReSignInMove } from '../../../providers/accounts/automatic-switch-onward'
import type { AgentSessionRecord } from '../../../../shared/agent-session/lifecycle/agent-session-record'
import type { StructuredAgentSessionHostDeps } from '../host/structured-agent-session-host-types'

export type UsageLimitAccountMove = {
  cut: string
  to: AgentSessionAccountHome
  at: number
} & Partial<UsageLimitSavedAccountMove> &
  /** The account moved to, when it is out of quota too; its label is '' when it has none. */
  Partial<UsageLimitAccountLabel>

export async function resolveAttributedMove(args: {
  id: string
  record: AgentSessionRecord
  host: Pick<StructuredAgentSessionHostDeps, 'usageLimitAutoContinue'> & {
    store: Pick<AgentSessionRecordStore, 'getRecord'>
  }
  limited: Omit<HostUsageLimitCut, 'chain'> & SwitchReset
  hit: {
    cut: string
    home: AgentSessionAccountHome | null
    relaunched: boolean
    launchFence?: number
    accountId?: string
  }
  normalizedHitAccountId: string | undefined
  home: AgentSessionAccountHome
  savedAccounts: UsageLimitSavedAccountResets
  savedGroup: string | undefined
  hasOpenWork: (fence: number | undefined) => Promise<boolean>
  readings: Map<string, Promise<UsageLimitAccountScope | undefined>>
  witness: string | undefined
  now: number
}): Promise<{
  home: AgentSessionAccountHome
  movedTo: AgentSessionAccountHome | null
  savedMove: UsageLimitSavedAccountMove | null
  usableMove: { cut: string; label: string | null } | null
  scope: UsageLimitAccountScope | undefined
}> {
  const { record, host, limited, hit, hasOpenWork, readings, witness, now } = args
  let { home } = args
  let { compareHome, movedTo, savedMove, reSignIn } = resolveAccountMoveCandidate(args)
  if (movedTo && (await hasOpenWork(hit.launchFence ?? limited.fence))) {
    home = compareHome ?? home
    movedTo = null
    savedMove = null
  }
  let usableMove: { cut: string; label: string | null } | null = null
  const auto = host.usageLimitAutoContinue
  if (movedTo && !reSignIn && savedMove?.limitedUntil === undefined && auto?.usableStartAccount) {
    const usable = auto.usableStartAccount(record, now)
    if (!usable) {
      movedTo = null
      savedMove = null
      usableMove = { cut: hit.cut, label: null }
    } else {
      usableMove = { cut: hit.cut, label: usable.label }
    }
  }
  let scope: UsageLimitAccountScope | undefined
  const path = agentSessionAccountHomePath(home)
  if (auto?.accountUsage && home && path) {
    const key = JSON.stringify([witness, record.provider, path])
    const reading = readings.get(key) ?? auto.accountUsage(record.provider, home)
    readings.set(key, reading)
    scope = await reading
  }
  return { home, movedTo, savedMove, usableMove, scope }
}

export function resolveAccountMoveCandidate(args: {
  id: string
  record: AgentSessionRecord
  host: Pick<StructuredAgentSessionHostDeps, 'usageLimitAutoContinue'> & {
    store: Pick<AgentSessionRecordStore, 'getRecord'>
  }
  limited: Omit<HostUsageLimitCut, 'chain'> & SwitchReset
  hit: { home: AgentSessionAccountHome | null; relaunched: boolean; accountId?: string }
  normalizedHitAccountId: string | undefined
  home: AgentSessionAccountHome
  savedAccounts: UsageLimitSavedAccountResets
  savedGroup: string | undefined
  now: number
}): {
  compareHome: AgentSessionAccountHome | null
  movedTo: AgentSessionAccountHome | null
  savedMove: UsageLimitSavedAccountMove | null
  reSignIn: boolean
} {
  const {
    id,
    record,
    host,
    limited,
    hit,
    normalizedHitAccountId,
    home,
    savedAccounts,
    savedGroup,
    now
  } = args
  const auto = host.usageLimitAutoContinue
  const relaunchedHome = hit.relaunched ? (record.launchedAccount?.accountHome ?? null) : null
  const relaunchedAccountId =
    hit.relaunched && record.launchedAccount?.accountId !== undefined
      ? (auto?.normalizeHitAccountId?.(record.provider, record.launchedAccount.accountId) ??
        record.launchedAccount.accountId)
      : undefined
  const compareHome = hit.home ?? relaunchedHome
  let movedTo = compareHome && !sameAccountHome(home, compareHome) ? home : null
  const hitAccount =
    normalizedHitAccountId ??
    relaunchedAccountId ??
    (hit.relaunched
      ? undefined
      : auto?.legacyHitAccountId?.(record, hit.home ?? record.accountHome))
  const savedMove =
    !movedTo && (compareHome || hitAccount !== undefined)
      ? savedAccounts.move(
          record.provider,
          hitAccount,
          auto?.launchAccountId?.(record),
          now,
          savedGroup
        )
      : null
  const reSignIn =
    !movedTo &&
    !savedMove &&
    isSignedOutReSignInMove(host, id, record.launchedAccount?.fence, limited)
  movedTo = savedMove || reSignIn ? home : movedTo
  return { compareHome, movedTo, savedMove, reSignIn }
}

/** Keep the first observed move time while the cut, target and target quota stay the same. */
export function noteAccountMove(
  moves: Map<string, UsageLimitAccountMove>,
  id: string,
  move: UsageLimitAccountMove | null,
  label: () => UsageLimitAccountLabel | undefined
): void {
  if (!move) {
    moves.delete(id)
    return
  }
  const prior = moves.get(id)
  if (
    prior?.cut !== move.cut ||
    !sameAccountHome(prior.to, move.to) ||
    prior.account !== move.account ||
    prior.limitedUntil !== move.limitedUntil
  ) {
    moves.set(id, { ...move, ...label() })
  }
}

export async function wakeMovedUsageLimitSessions(args: {
  sessionIds: readonly string[]
  isDisposed: () => boolean
  activePass: () => Promise<boolean> | undefined
  deps: { sessions: ReadonlyMap<string, unknown> }
  cold: { has: (id: string) => boolean; read: (id: string, cold?: boolean) => Promise<unknown> }
  holds: { approveManualWake: (id: string) => void; clearManualWake: (id: string) => void }
  runScopedPass: (ids: ReadonlySet<string>, continued: Set<string>) => Promise<boolean>
  setWaiting: (delta: number) => void
  keepMoved?: (id: string) => boolean
}): Promise<readonly string[]> {
  const ids = new Set(args.sessionIds.filter((id) => id.length > 0))
  if (args.isDisposed() || ids.size === 0) {
    return []
  }
  const continued = new Set<string>()
  args.setWaiting(1)
  try {
    for (let pass = args.activePass(); pass; pass = args.activePass()) {
      await pass
    }
    if (args.isDisposed()) {
      return []
    }
    for (const id of ids) {
      if (args.isDisposed()) {
        return []
      }
      if (!args.deps.sessions.has(id) && !args.cold.has(id)) {
        await args.cold.read(id, true).catch(() => null)
      }
    }
    for (let attempt = 0; attempt < 3 && !args.isDisposed(); attempt += 1) {
      ids.forEach((id) => !continued.has(id) && args.holds.approveManualWake(id))
      if (!(await args.runScopedPass(ids, continued))) {
        break
      }
    }
    return [...ids].filter((id) => continued.has(id))
  } finally {
    ids.forEach(
      (id) => (!args.keepMoved?.(id) || continued.has(id)) && args.holds.clearManualWake(id)
    )
    args.setWaiting(-1)
  }
}

export function isMovedFreeForCut(
  moved: UsageLimitAccountMove | undefined,
  automaticMoved: boolean,
  approvedManualCut: string | null | undefined,
  cutId: string
): boolean {
  return (
    moved?.cut === cutId &&
    moved.limitedUntil === undefined &&
    (automaticMoved || approvedManualCut === cutId)
  )
}

export function accountSwitchReset<T extends NativeChatUsageLimitCut>(
  id: string,
  cut: T,
  moved: ReadonlyMap<string, UsageLimitAccountMove>,
  relaunched: UsageLimitRelaunchedCuts
): T & SwitchReset {
  const at = relaunched.at(id, switchFreeIdentity(cut))
  return withMovedCutReset(
    moved.get(id) ?? (at ? { cut: switchFreeIdentity(cut), at } : undefined),
    cut
  )
}

export function accountSwitchRoom(
  id: string,
  cut: NativeChatUsageLimitCut & SwitchReset,
  providers: ReadonlyMap<string, string>,
  scopes: ReadonlyMap<string, UsageLimitAccountScope | undefined>,
  relaunched: UsageLimitRelaunchedCuts,
  now: number
): void {
  relaunched.askForRoom({
    id,
    cut,
    provider: providers.get(id),
    scope: scopes.get(id),
    now
  })
}
