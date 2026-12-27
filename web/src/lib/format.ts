/** 83400 -> "1:23.4" */
export function timecode(ms: number): string {
  const tenths = Math.round(ms / 100)
  const s = Math.floor(tenths / 10)
  const h = Math.floor(s / 3600)
  const m = Math.floor(s / 60) % 60
  const sec = String(s % 60).padStart(2, '0')
  return `${h ? `${h}:${String(m).padStart(2, '0')}` : m}:${sec}.${tenths % 10}`
}

/** Reads "1:02:03.4", "1:23" or "83.4"; null if it is none of those. */
export function parseTimecode(text: string): number | null {
  if (!/^\s*(\d+:){0,2}\d+(\.\d+)?\s*$/.test(text)) return null
  return Math.round(text.split(':').reduce((total, part) => total * 60 + Number(part), 0) * 1000)
}

export const seconds = (ms: number) => `0:${String(Math.round(ms / 1000)).padStart(2, '0')}`.replace('0:60', '1:00')

export function bytes(n: number): string {
  if (n >= 1024 ** 3) return `${(n / 1024 ** 3).toFixed(2)} GB`
  return `${(n / 1024 ** 2).toFixed(n < 100 * 1024 ** 2 ? 1 : 0)} MB`
}

const units: [Intl.RelativeTimeFormatUnit, number][] = [['year', 31_536_000], ['month', 2_592_000], ['day', 86_400], ['hour', 3600], ['minute', 60]]
const relative = new Intl.RelativeTimeFormat('en', { numeric: 'auto' })

export function ago(iso: string, now = Date.now()): string {
  const s = (now - Date.parse(iso)) / 1000
  for (const [unit, size] of units) if (s >= size) return relative.format(-Math.floor(s / size), unit)
  return 'just now'
}

const compact = new Intl.NumberFormat('en', { notation: 'compact' })
export const viewCount = (n: number) => `${compact.format(n)} ${n === 1 ? 'view' : 'views'}`
