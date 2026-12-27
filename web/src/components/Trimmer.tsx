import { useEffect, useRef, type KeyboardEvent, type PointerEvent, type RefObject } from 'react'
import { timecode } from '../lib/format'
import { MAX, MIN, WINDOW, moveEnd, moveStart, moveTo, type Range } from '../lib/trim'

interface Props {
  range: Range
  duration: number
  /** Start of the visible stretch. */
  from: number
  playhead: number
  src?: string
  onChange(r: Range): void
  onSeek(ms: number): void
}

type Grip = 'start' | 'end' | 'middle'

export function Trimmer({ range, duration, from, playhead, src, onChange, onSeek }: Props) {
  const drag = useRef<{ grip: Grip; offset: number } | null>(null)
  const span = Math.min(WINDOW, duration)
  const pct = (ms: number) => `${((ms - from) / span) * 100}%`
  const at = (e: PointerEvent<HTMLElement>) => {
    const box = e.currentTarget.closest('[data-track]')!.getBoundingClientRect()
    return from + ((e.clientX - box.left) / box.width) * span
  }
  const move = (grip: Grip, to: number) => {
    const next = grip === 'start' ? moveStart(range, to) : grip === 'end' ? moveEnd(range, to, duration) : moveTo(range, to, duration)
    onChange(next)
    onSeek(grip === 'end' ? next.end : next.start)
  }
  const grab = (grip: Grip) => (e: PointerEvent<HTMLElement>) => {
    if (e.button !== 0) return
    e.stopPropagation()
    e.currentTarget.setPointerCapture(e.pointerId)
    drag.current = { grip, offset: at(e) - (grip === 'end' ? range.end : range.start) }
  }
  const pointer = (grip: Grip) => ({
    onPointerDown: grab(grip),
    onPointerMove: (e: PointerEvent<HTMLElement>) => drag.current?.grip === grip && move(grip, at(e) - drag.current.offset),
    onPointerUp: () => (drag.current = null),
    onPointerCancel: () => (drag.current = null),
  })
  const keys = (grip: 'start' | 'end') => (e: KeyboardEvent) => {
    const step = { ArrowLeft: -1, ArrowDown: -1, ArrowRight: 1, ArrowUp: 1 }[e.key]
    if (!step) return
    e.preventDefault()
    move(grip, range[grip] + step * (e.shiftKey ? 1000 : 100))
  }
  const handle = (grip: 'start' | 'end') => (
    <div
      role="slider"
      tabIndex={0}
      aria-label={grip === 'start' ? 'Clip start' : 'Clip end'}
      aria-valuemin={grip === 'start' ? Math.max(0, range.end - MAX) : range.start + MIN}
      aria-valuemax={grip === 'start' ? range.end - MIN : Math.min(duration, range.start + MAX)}
      aria-valuenow={range[grip]}
      aria-valuetext={timecode(range[grip])}
      onKeyDown={keys(grip)}
      {...pointer(grip)}
      className={`absolute inset-y-0 z-10 grid w-5 cursor-ew-resize touch-none place-items-center bg-handle ${grip === 'start' ? '-translate-x-full rounded-l-md' : 'rounded-r-md'}`}
      style={{ left: pct(range[grip]) }}
    >
      <span className="h-5 w-0.5 rounded bg-track" />
    </div>
  )

  return (
    <div className="grid gap-2">
      {duration > WINDOW && (
        <Overview range={range} duration={duration} from={from} onPick={(ms) => move('middle', ms - (range.end - range.start) / 2)} />
      )}
      {/* The padding leaves room for the handles at either end. */}
      <div className="rounded-lg bg-track px-5 py-1.5">
        <div data-track className="relative h-18 select-none" onPointerDown={(e) => onSeek(Math.min(Math.max(at(e), 0), duration))}>
          {src && <Filmstrip src={src} from={from} span={span} />}
          <div className="absolute inset-y-0 left-0 bg-track/70" style={{ width: pct(range.start) }} />
          <div className="absolute inset-y-0 right-0 bg-track/70" style={{ left: pct(range.end) }} />
          <div
            data-testid="selection"
            {...pointer('middle')}
            className="absolute inset-y-0 cursor-grab touch-none border-y-4 border-handle active:cursor-grabbing"
            style={{ left: pct(range.start), width: `${((range.end - range.start) / span) * 100}%` }}
          />
          {handle('start')}
          {handle('end')}
          {playhead >= from && playhead <= from + span && (
            <div className="pointer-events-none absolute -inset-y-1 z-20 w-0.5 -translate-x-1/2 bg-white" style={{ left: pct(playhead) }} />
          )}
        </div>
      </div>
      <div className="flex justify-between px-5 text-sm tabular-nums text-muted">
        <span>{timecode(from)}</span>
        <span>{timecode(from + span)}</span>
      </div>
    </div>
  )
}

/** The whole video, for jumping around long ones. */
function Overview({ range, duration, from, onPick }: { range: Range; duration: number; from: number; onPick(ms: number): void }) {
  const pct = (ms: number) => `${(ms / duration) * 100}%`
  return (
    <button
      type="button"
      aria-label="Whole video: jump to a position"
      className="relative mx-5 h-6 cursor-pointer rounded bg-track"
      onClick={(e) => {
        const box = e.currentTarget.getBoundingClientRect()
        if (e.detail > 0) onPick(((e.clientX - box.left) / box.width) * duration) // not from the keyboard
      }}
    >
      <span className="absolute inset-y-0 rounded bg-white/25" style={{ left: pct(from), width: pct(WINDOW) }} />
      <span className="absolute inset-y-0 min-w-1 bg-handle" style={{ left: pct(range.start), width: pct(range.end - range.start) }} />
    </button>
  )
}

const FRAMES = 10

function Filmstrip({ src, from, span }: { src: string; from: number; span: number }) {
  const canvas = useRef<HTMLCanvasElement>(null)
  useFrames(canvas, src, from, span)
  return <canvas ref={canvas} width={1200} height={90} aria-hidden className="absolute inset-0 size-full rounded-sm" />
}

/** Draws evenly spaced frames, one seek at a time. */
function useFrames(canvas: RefObject<HTMLCanvasElement | null>, src: string, from: number, span: number) {
  useEffect(() => {
    const ctx = canvas.current?.getContext('2d')
    if (!ctx) return
    const { width, height } = ctx.canvas
    const cell = width / FRAMES
    const video = document.createElement('video')
    video.muted = true
    video.preload = 'auto'
    let i = 0
    const seek = () => (video.currentTime = (from + (span * (i + 0.5)) / FRAMES) / 1000)
    video.onloadeddata = seek
    video.onseeked = () => {
      // Crop to fill the cell without stretching.
      const scale = Math.max(cell / video.videoWidth, height / video.videoHeight)
      const w = cell / scale
      const h = height / scale
      ctx.drawImage(video, (video.videoWidth - w) / 2, (video.videoHeight - h) / 2, w, h, i * cell, 0, cell, height)
      if (++i < FRAMES) seek()
    }
    // The window moves while dragging, so wait until it settles.
    const timer = setTimeout(() => (video.src = src), 250)
    return () => {
      clearTimeout(timer)
      video.onseeked = video.onloadeddata = null
      video.removeAttribute('src')
      video.load() // frees the connection
    }
  }, [canvas, src, from, span])
}
