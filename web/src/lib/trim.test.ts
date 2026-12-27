import { describe, expect, it } from 'vitest'
import { ago, parseTimecode, seconds, timecode } from './format'
import { MAX, MIN, WINDOW, initial, moveEnd, moveStart, moveTo, windowFor } from './trim'

describe('selection', () => {
  const r = { start: 10_000, end: 30_000 }
  it('keeps clips between 5 and 60 seconds and inside the video', () => {
    expect(moveStart(r, 29_000).start).toBe(30_000 - MIN)
    expect(moveStart({ start: 80_000, end: 100_000 }, 0).start).toBe(100_000 - MAX)
    expect(moveStart(r, -5).start).toBe(0)
    expect(moveEnd(r, 0, 90_000).end).toBe(10_000 + MIN)
    expect(moveEnd(r, 999_999, 90_000).end).toBe(10_000 + MAX)
    expect(moveEnd(r, 999_999, 40_000).end).toBe(40_000)
  })
  it('keeps its length when moved', () => {
    expect(moveTo(r, 99_000, 100_000)).toEqual({ start: 80_000, end: 100_000 })
    expect(moveTo(r, -1, 100_000)).toEqual({ start: 0, end: 20_000 })
  })
  it('starts inside short videos', () => expect(initial(7_400.6)).toEqual({ start: 0, end: 7401 }))
  it('shows a stretch of long videos that follows the selection', () => {
    expect(windowFor(r, 60_000, 0)).toBe(0)
    expect(windowFor(r, 3_600_000, 5_000)).toBe(5_000)
    const w = windowFor({ start: 3_590_000, end: 3_600_000 }, 3_600_000, 0)
    expect(w).toBe(3_600_000 - WINDOW)
  })
})

describe('format', () => {
  it('round-trips timecodes', () => {
    for (const ms of [0, 59_900, 83_400, 3_723_400]) expect(parseTimecode(timecode(ms))).toBe(ms)
    expect(timecode(59_960)).toBe('1:00.0')
    expect(parseTimecode('1:2x')).toBeNull()
  })
  it('formats durations and ages', () => {
    expect(seconds(60_000)).toBe('1:00')
    expect(seconds(5_000)).toBe('0:05')
    expect(ago('2026-01-01T00:00:00Z', Date.parse('2026-01-01T03:10:00Z'))).toBe('3 hours ago')
  })
})
