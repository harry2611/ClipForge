import type HlsType from 'hls.js'
import { useEffect, useRef, useState } from 'react'
import { Problem } from './ui'

/** Plays an HLS clip. onWatched fires once, after three seconds of playback. */
export function Player({ src, poster, title, onWatched }: { src: string; poster?: string; title: string; onWatched?: () => void }) {
  const video = useRef<HTMLVideoElement>(null)
  const hls = useRef<HlsType | null>(null)
  const [levels, setLevels] = useState<number[]>([])
  const [level, setLevel] = useState(-1)
  const [error, setError] = useState<Error | null>(null)
  const [attempt, setAttempt] = useState(0)
  const watched = useRef({ ms: 0, last: 0, done: false })

  useEffect(() => {
    const el = video.current!
    let gone = false
    void (async () => {
      const { default: Hls } = await import('hls.js') // large, so only loaded to watch
      if (gone) return
      if (!Hls.isSupported()) {
        el.src = src // Safari on iOS plays HLS itself
        return
      }
      const player = new Hls({ capLevelToPlayerSize: true })
      hls.current = player
      let recoveries = 0
      player.on(Hls.Events.MANIFEST_PARSED, (_, data) => setLevels(data.levels.map((l) => l.height)))
      player.on(Hls.Events.ERROR, (_, data) => {
        if (!data.fatal) return
        if (data.type === Hls.ErrorTypes.MEDIA_ERROR && recoveries++ < 2) return player.recoverMediaError()
        player.destroy()
        setError(new Error('This clip could not be played. Check your connection and try again.'))
      })
      player.loadSource(src)
      player.attachMedia(el)
    })()
    return () => {
      gone = true
      hls.current?.destroy()
      hls.current = null
    }
  }, [src, attempt])

  const tick = () => {
    const w = watched.current
    const now = video.current!.currentTime * 1000
    const step = now - w.last
    w.last = now
    if (step > 0 && step < 1000) w.ms += step // larger steps are seeks
    if (w.ms >= 3000 && !w.done) {
      w.done = true
      onWatched?.()
    }
  }

  return (
    <div className="grid gap-2">
      <video ref={video} poster={poster} controls playsInline aria-label={title} onTimeUpdate={tick} className="aspect-video w-full rounded-lg bg-black" />
      {error && <Problem error={error} retry={() => (setError(null), setAttempt((n) => n + 1))} />}
      {levels.length > 1 && (
        <label className="flex items-center gap-2 justify-self-end text-sm text-muted">
          Quality
          <select
            className="h-8 rounded-md border border-line bg-panel px-2 text-ink"
            value={level}
            onChange={(e) => {
              const n = Number(e.target.value)
              setLevel(n)
              if (hls.current) hls.current.currentLevel = n
            }}
          >
            <option value={-1}>Auto</option>
            {levels.map((h, i) => <option key={i} value={i}>{h}p</option>)}
          </select>
        </label>
      )}
    </div>
  )
}
