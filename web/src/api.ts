export interface GapInfo {
  fromSequence: number
  toSequence: number
  reason: string
  detectedAt: string
}

export interface OriginStatus {
  did: string
  status: string
  endpoint?: string
  endpointSource?: string
  discoverySource?: string
  discoveredAt?: string
  cursor: number
  latestSeq?: number
  earliestSeq?: number
  knownUpstreamSeq?: number
  historyBasis: 'start' | 'retained' | 'unknown'
  labelsApplied: number
  labelsDuplicated: number
  rejectedMessages: number
  lastEventAt?: string
  lastAttemptAt?: string
  attempts: number
  lastError?: string
}

export interface LabelerStat {
  did: string
  endpoint?: string
  status?: string
  historyBasis: 'start' | 'retained' | 'unknown'
  appliedCount: number
  negatedCount: number
  valueCount: number
  latestActivityAt: string
}

export interface ValueStat {
  value: string
  appliedCount: number
  negatedCount: number
  labelerCount: number
}

export interface StatsResponse {
  status: string
  relay: {
    cursor: number
    lastFrameAt?: string
    gapCount: number
    quarantineCount: number
    lastGap?: GapInfo
  }
  registeredLabelers: number
  enabledLabelers: number
  totalAppliedEvents: number
  totalNegatedEvents: number
  totalLabelerValues: number
  uniqueValueNames: number
  originLabelsApplied: number
  originLabelsDuplicated: number
  originRejectedMessages: number
  originsByStatus: Record<string, number>
  originsByHistoryBasis: Record<string, number>
  activeOrigins: OriginStatus[]
  topLabelers: LabelerStat[]
  topValues: ValueStat[]
}

export interface LabelerValue {
  value: string
  appliedCount: number
  negatedCount: number
  firstSeenAt?: string
  latestActivityAt: string
}

export interface LabelTarget {
  subject: string
  subjectCid?: string
  latestActivityAt: string
}

export interface LabelEvent {
  id: number
  labelerDid: string
  subjectUri: string
  subjectCid?: string
  value: string
  negated: boolean
  createdAt: string
  expiresAt?: string
}

export interface ActorMeta {
  did: string
  handle?: string
  displayName?: string
  avatar?: string
}

async function getJSON<T>(url: string, signal?: AbortSignal): Promise<T> {
  const res = await fetch(url, { signal })
  if (!res.ok) {
    let msg = `HTTP ${res.status}`
    try {
      const err = (await res.json()) as { error?: string; message?: string }
      if (err.message) msg = err.message
      else if (err.error) msg = err.error
    } catch {
      // ignore non-JSON body
    }
    throw new Error(msg)
  }
  return (await res.json()) as T
}

export function fetchStats(signal?: AbortSignal): Promise<StatsResponse> {
  return getJSON('/stats', signal)
}

export async function fetchAllOrigins(signal?: AbortSignal): Promise<OriginStatus[]> {
  const all: OriginStatus[] = []
  let cursor: string | undefined
  for (let page = 0; page < 20; page++) {
    const qs = new URLSearchParams({ limit: '200' })
    if (cursor) qs.set('cursor', cursor)
    const data = await getJSON<{ origins: OriginStatus[]; cursor?: string }>(
      `/xrpc/town.aly.labelview.getOriginBackfill?${qs}`,
      signal,
    )
    all.push(...data.origins)
    if (!data.cursor) break
    cursor = data.cursor
  }
  return all
}

export function fetchOrigin(did: string, signal?: AbortSignal): Promise<{ origins: OriginStatus[] }> {
  const qs = new URLSearchParams({ origin: did })
  return getJSON(`/xrpc/town.aly.labelview.getOriginBackfill?${qs}`, signal)
}

export function fetchLabelerValues(
  labeler: string,
  limit = 50,
  cursor?: string,
  signal?: AbortSignal,
): Promise<{ values: LabelerValue[]; cursor?: string }> {
  const qs = new URLSearchParams({ labeler, limit: String(limit) })
  if (cursor) qs.set('cursor', cursor)
  return getJSON(`/xrpc/town.aly.labelview.getLabelerValues?${qs}`, signal)
}

export function fetchLabelTargets(
  labeler: string,
  value: string,
  limit = 25,
  cursor?: string,
  signal?: AbortSignal,
): Promise<{ targets: LabelTarget[]; cursor?: string }> {
  const qs = new URLSearchParams({ labeler, value, limit: String(limit) })
  if (cursor) qs.set('cursor', cursor)
  return getJSON(`/xrpc/town.aly.labelview.getLabelTargets?${qs}`, signal)
}

export function fetchSubjectEvents(
  subject: string,
  limit = 30,
  signal?: AbortSignal,
): Promise<{ events: LabelEvent[]; cursor?: string }> {
  const qs = new URLSearchParams({ subject, limit: String(limit) })
  return getJSON(`/xrpc/town.aly.labelview.getSubjectEvents?${qs}`, signal)
}

export async function resolveHandle(handle: string, signal?: AbortSignal): Promise<string> {
  const clean = handle.trim().replace(/^@/, '')
  const qs = new URLSearchParams({ handle: clean })
  const data = await getJSON<{ did: string }>(
    `https://public.api.bsky.app/xrpc/com.atproto.identity.resolveHandle?${qs}`,
    signal,
  )
  return data.did
}

const profileCache = new Map<string, ActorMeta>()
const profileInFlight = new Set<string>()

export async function fetchProfiles(dids: string[]): Promise<Record<string, ActorMeta>> {
  const missing = [...new Set(dids)].filter(
    (d) => d.startsWith('did:') && !profileCache.has(d) && !profileInFlight.has(d),
  )
  if (missing.length === 0) return {}
  for (const d of missing) profileInFlight.add(d)
  const fresh: Record<string, ActorMeta> = {}
  try {
    for (let i = 0; i < missing.length; i += 25) {
      const batch = missing.slice(i, i + 25)
      const qs = new URLSearchParams()
      for (const did of batch) qs.append('actors', did)
      try {
        const data = await getJSON<{
          profiles: Array<{ did: string; handle?: string; displayName?: string; avatar?: string }>
        }>(`https://public.api.bsky.app/xrpc/app.bsky.actor.getProfiles?${qs}`)
        for (const p of data.profiles ?? []) {
          const entry: ActorMeta = {
            did: p.did,
            handle: p.handle,
            displayName: p.displayName,
            avatar: p.avatar,
          }
          profileCache.set(p.did, entry)
          fresh[p.did] = entry
        }
        for (const did of batch) {
          if (!profileCache.has(did)) profileCache.set(did, { did })
        }
      } catch {
        // Public Bluesky profile resolution is best-effort.
      }
    }
  } finally {
    for (const d of missing) profileInFlight.delete(d)
  }
  return fresh
}
