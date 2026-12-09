export const MAX_ALERT_GROUPS = 200
export const MAX_VISIBLE_ALERT_GROUPS = 12

/**
 * Format a Unix timestamp (seconds) into HH:MM:SS local time, or '–' if missing.
 */
export function formatAlertTime(ts) {
  if (ts === null || ts === undefined || ts === '') return '–'
  const num = Number(ts)
  if (!Number.isFinite(num)) return '–'
  return new Date(num * 1000).toLocaleTimeString([], {
    hour: '2-digit',
    minute: '2-digit',
    second: '2-digit',
    hour12: false,
  })
}

/**
 * Group incoming raw alerts by (src, dst) in a bounded LRU list (maxGroups).
 * Presentation-layer only: ground-truth labels are never read or used.
 *
 * Existing groups are ordered from most-recently-seen (index 0) to oldest.
 */
export function mergeAlertGroups(prevGroups, incomingAlerts, maxGroups = MAX_ALERT_GROUPS) {
  if (!incomingAlerts || !incomingAlerts.length) return prevGroups || []
  if (maxGroups <= 0) return []

  // Rebuild Map from oldest -> newest so LRU eviction pops map.keys().next().
  const map = new Map()
  const existing = prevGroups || []
  for (let i = existing.length - 1; i >= 0; i--) {
    const g = existing[i]
    if (g?.key) map.set(g.key, g)
  }

  for (const a of incomingAlerts) {
    if (!a || a.src == null || a.dst == null) continue
    const src = String(a.src)
    const dst = String(a.dst)
    const key = JSON.stringify([src, dst])
    const score = Number(a.score) || 0
    const ts = a.timestamp !== undefined && a.timestamp !== null ? Number(a.timestamp) : null
    const tick = a.tick !== undefined && a.tick !== null ? Number(a.tick) : null

    const prev = map.get(key)
    if (prev) {
      map.delete(key)
      map.set(key, {
        key,
        src,
        dst,
        count: prev.count + 1,
        firstTimestamp: prev.firstTimestamp !== null && ts !== null ? Math.min(prev.firstTimestamp, ts) : (prev.firstTimestamp ?? ts),
        lastTimestamp: prev.lastTimestamp !== null && ts !== null ? Math.max(prev.lastTimestamp, ts) : (ts ?? prev.lastTimestamp),
        firstTick: prev.firstTick !== null && tick !== null ? Math.min(prev.firstTick, tick) : (prev.firstTick ?? tick),
        lastTick: prev.lastTick !== null && tick !== null ? Math.max(prev.lastTick, tick) : (tick ?? prev.lastTick),
        maxScore: Math.max(prev.maxScore, score),
        latestScore: score,
        threshold: a.threshold ?? prev.threshold ?? null,
        currentCount: a.current_count ?? prev.currentCount ?? null,
        historicalCount: a.historical_count ?? prev.historicalCount ?? null,
        expectedCount: a.expected_count ?? prev.expectedCount ?? null,
        explanation: a.explanation || prev.explanation || null,
      })
    } else {
      if (map.size >= maxGroups) {
        const oldestKey = map.keys().next().value
        if (oldestKey !== undefined) map.delete(oldestKey)
      }
      map.set(key, {
        key,
        src,
        dst,
        count: 1,
        firstTimestamp: ts,
        lastTimestamp: ts,
        firstTick: tick,
        lastTick: tick,
        maxScore: score,
        latestScore: score,
        threshold: a.threshold ?? null,
        currentCount: a.current_count ?? null,
        historicalCount: a.historical_count ?? null,
        expectedCount: a.expected_count ?? null,
        explanation: a.explanation || null,
      })
    }
  }

  return Array.from(map.values()).reverse()
}
