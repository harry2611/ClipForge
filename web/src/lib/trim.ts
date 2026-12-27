// Rules for the selected range, in milliseconds.
export const MIN = 5_000
export const MAX = 60_000

export interface Range {
  start: number
  end: number
}

const clamp = (v: number, lo: number, hi: number) => Math.round(Math.min(Math.max(v, lo), hi))

export const initial = (duration: number): Range => ({ start: 0, end: Math.round(Math.min(15_000, duration)) })

/** Moves one edge; the other stays put. */
export const moveStart = (r: Range, to: number): Range => ({ ...r, start: clamp(to, Math.max(0, r.end - MAX), r.end - MIN) })
export const moveEnd = (r: Range, to: number, duration: number): Range => ({
  ...r, end: clamp(to, r.start + MIN, Math.min(duration, r.start + MAX)),
})

/** Moves the whole selection, keeping its length. */
export function moveTo(r: Range, start: number, duration: number): Range {
  const length = r.end - r.start
  const s = clamp(start, 0, Math.max(0, duration - length))
  return { start: s, end: s + length }
}

/** Longest stretch shown at once: in a two-hour video, a clip would otherwise be
 * too small to grab. */
export const WINDOW = 120_000

/** Picks the visible stretch, moving it only when the selection leaves it. */
export function windowFor(r: Range, duration: number, current: number): number {
  if (duration <= WINDOW) return 0
  if (r.start >= current && r.end <= current + WINDOW) return clamp(current, 0, duration - WINDOW)
  return clamp((r.start + r.end) / 2 - WINDOW / 2, 0, duration - WINDOW)
}
