import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { useEffect, useRef, useState, type FormEvent } from 'react'
import { Link, useNavigate, useParams } from 'react-router'
import { Trimmer } from '../components/Trimmer'
import { Button, buttonClass, Empty, Field, inputClass, Problem } from '../components/ui'
import { api, ApiError, type Visibility } from '../lib/api'
import { parseTimecode, timecode } from '../lib/format'
import { initial, MAX, MIN, moveEnd, moveStart, windowFor, type Range } from '../lib/trim'

export function Edit() {
  const { videoId = '' } = useParams()
  const source = useQuery({
    queryKey: ['source', videoId],
    queryFn: () => api.uploadSource(videoId),
    staleTime: Infinity, // a new URL would reload the video
  })
  if (source.error instanceof ApiError && [400, 404, 409].includes(source.error.status)) {
    return (
      <Empty title="Video not available">
        <p>{source.error.status === 409 ? 'This upload has not finished.' : 'There is no such video in your account.'}</p>
        <Link to="/upload" className={buttonClass()}>Upload a video</Link>
      </Empty>
    )
  }
  if (source.isError) return <Problem error={source.error} retry={() => void source.refetch()} />
  if (source.isPending) return <div aria-busy="true" aria-label="Loading video" className="aspect-video animate-pulse rounded-lg bg-line" />
  return <Editor key={videoId} videoId={videoId} src={source.data} />
}

function Editor({ videoId, src }: { videoId: string; src: string }) {
  const navigate = useNavigate()
  const client = useQueryClient()
  const video = useRef<HTMLVideoElement>(null)
  // Unknown until the browser reads the file, and for formats it cannot play.
  const [duration, setDuration] = useState<number | null>(null)
  const [unplayable, setUnplayable] = useState(false)
  const [range, setRange] = useState<Range>({ start: 0, end: 15_000 })
  const [from, setFrom] = useState(0)
  const [playhead, setPlayhead] = useState(0)
  const [playing, setPlaying] = useState(false)
  const [title, setTitle] = useState('')
  const [visibility, setVisibility] = useState<Visibility>('public')
  const limit = duration ?? Infinity

  const change = (r: Range) => {
    setRange(r)
    if (duration) setFrom((f) => windowFor(r, duration, f))
  }
  const seek = (ms: number) => {
    setPlayhead(ms)
    if (video.current && duration) video.current.currentTime = ms / 1000
  }

  // timeupdate fires only a few times a second: too coarse to stop on time.
  useEffect(() => {
    if (!playing) return
    let frame = 0
    const tick = () => {
      const v = video.current
      if (v) {
        const now = v.currentTime * 1000
        if (now >= range.end || now < range.start - 100) v.currentTime = range.start / 1000
        setPlayhead(now)
      }
      frame = requestAnimationFrame(tick)
    }
    frame = requestAnimationFrame(tick)
    return () => cancelAnimationFrame(frame)
  }, [playing, range])

  // The same request keeps its key, so pressing the button again after a lost
  // answer cannot make a second clip.
  const last = useRef({ body: '', key: '' })
  const create = useMutation({
    mutationFn: () => {
      const input = { video_id: videoId, title: title.trim(), start_ms: range.start, end_ms: range.end, visibility }
      const body = JSON.stringify(input)
      if (last.current.body !== body) last.current = { body, key: crypto.randomUUID() }
      return api.createClip(input, last.current.key)
    },
    onSuccess: () => {
      void client.invalidateQueries({ queryKey: ['clips'] })
      void navigate('/clips')
    },
  })

  if (duration !== null && duration < MIN) {
    return (
      <Empty title="This video is too short">
        <p>Clips are at least 5 seconds long.</p>
        <Link to="/upload" className={buttonClass()}>Upload another video</Link>
      </Empty>
    )
  }

  return (
    <form className="grid gap-6" onSubmit={(e: FormEvent) => (e.preventDefault(), create.mutate())}>
      <h1 className="text-3xl font-extrabold">Cut your clip</h1>
      {unplayable ? (
        <div className="rounded-lg border border-line bg-panel p-6">
          <p className="font-semibold">Your browser can’t preview this video.</p>
          <p className="text-muted">You can still make a clip: type the start and end times below.</p>
        </div>
      ) : (
        <>
          <video
            ref={video} src={src} preload="auto" playsInline aria-label="Video preview"
            className="mx-auto aspect-video max-h-[45vh] w-full rounded-lg bg-black"
            onLoadedMetadata={(e) => {
              const v = e.currentTarget
              // A codec the browser cannot decode may still load, without a picture.
              if (!Number.isFinite(v.duration) || v.videoWidth === 0) return setUnplayable(true)
              const d = Math.floor(v.duration * 1000)
              setDuration(d)
              setRange(initial(d))
            }}
            onError={() => setUnplayable(true)}
            onPlay={() => setPlaying(true)}
            onPause={() => setPlaying(false)}
          />
          {duration !== null && <Trimmer range={range} duration={duration} from={from} playhead={playhead} src={src} onChange={change} onSeek={seek} />}
        </>
      )}

      <div className="flex flex-wrap items-end gap-4">
        <TimeInput label="Start" value={range.start} onCommit={(ms) => {
          // Without a picture, let the start pass the end, to reach later parts.
          const next = unplayable ? { start: ms, end: Math.min(Math.max(range.end, ms + MIN), ms + MAX) } : moveStart(range, ms)
          change(next)
          seek(next.start)
        }} />
        <TimeInput label="End" value={range.end} onCommit={(ms) => {
          const next = moveEnd(range, ms, limit)
          change(next)
          seek(next.end)
        }} />
        <p className="flex h-10 items-center tabular-nums">{((range.end - range.start) / 1000).toFixed(1)} seconds</p>
        {!unplayable && (
          <div className="flex flex-wrap gap-3 sm:ml-auto">
            <Button onClick={() => change(moveStart(range, playhead))}>Start here</Button>
            <Button onClick={() => change(moveEnd(range, playhead, limit))}>End here</Button>
            <Button
              disabled={duration === null}
              onClick={() => {
                const v = video.current!
                if (!v.paused) return v.pause()
                if (v.currentTime * 1000 < range.start || v.currentTime * 1000 >= range.end) v.currentTime = range.start / 1000
                void v.play()
              }}
            >
              {playing ? 'Pause' : 'Play selection'}
            </Button>
          </div>
        )}
      </div>

      <div className="grid gap-5 border-t border-line pt-6 md:grid-cols-[1fr_auto] md:items-end">
        <Field label="Title" value={title} onChange={(e) => setTitle(e.target.value)} required maxLength={120} placeholder="What happens in this clip?" />
        <fieldset className="flex h-10 items-center gap-5">
          <legend className="sr-only">Who can see it</legend>
          {([['public', 'Public'], ['unlisted', 'Unlisted (link only)']] as const).map(([v, text]) => (
            <label key={v} className="flex cursor-pointer items-center gap-2">
              <input type="radio" name="visibility" className="size-4 accent-(--ink)" checked={visibility === v} onChange={() => setVisibility(v)} />
              {text}
            </label>
          ))}
        </fieldset>
      </div>
      <Problem error={create.error} />
      <Button type="submit" look="primary" className="justify-self-start" disabled={create.isPending || !title.trim() || (duration === null && !unplayable)}>
        {create.isPending ? 'Creating…' : 'Create clip'}
      </Button>
    </form>
  )
}

function TimeInput({ label, value, onCommit }: { label: string; value: number; onCommit(ms: number): void }) {
  const [draft, setDraft] = useState<string | null>(null) // null when not being edited
  const commit = () => {
    const ms = draft === null ? null : parseTimecode(draft)
    if (ms !== null) onCommit(ms)
    setDraft(null)
  }
  return (
    <label className="grid gap-1.5 font-medium">
      {label}
      <input
        className={`${inputClass} w-28! font-normal tabular-nums`} inputMode="decimal" value={draft ?? timecode(value)}
        onChange={(e) => setDraft(e.target.value)} onBlur={commit}
        onKeyDown={(e) => e.key === 'Enter' && (e.preventDefault(), commit())}
      />
    </label>
  )
}
