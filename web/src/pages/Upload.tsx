import { useCallback, useEffect, useRef, useState } from 'react'
import { useNavigate } from 'react-router'
import { Button, Problem } from '../components/ui'
import { api } from '../lib/api'
import { useAuth } from '../lib/auth'
import { bytes } from '../lib/format'
import { contentType, MAX_BYTES, resumeKey, uploadFile } from '../lib/upload'

type Phase = 'idle' | 'uploading' | 'paused' | 'failed'

export function Upload() {
  const auth = useAuth()
  const owner = auth.status === 'signed-in' ? auth.user.id : ''
  const navigate = useNavigate()
  const [file, setFile] = useState<File | null>(null)
  const [phase, setPhase] = useState<Phase>('idle')
  const [sent, setSent] = useState(0)
  const [resumed, setResumed] = useState(false)
  const [error, setError] = useState<Error | null>(null)
  const [over, setOver] = useState(false)
  const run = useRef<AbortController | null>(null)
  const id = useRef<string | null>(null)

  useEffect(() => () => run.current?.abort(), [])
  useEffect(() => {
    if (phase !== 'uploading') return
    const warn = (e: BeforeUnloadEvent) => e.preventDefault()
    window.addEventListener('beforeunload', warn)
    return () => window.removeEventListener('beforeunload', warn)
  }, [phase])

  const start = useCallback(async (f: File) => {
    const ctl = new AbortController()
    run.current = ctl
    setFile(f)
    setError(null)
    setPhase('uploading')
    try {
      const done = await uploadFile(f, {
        api, owner, signal: ctl.signal, onProgress: setSent,
        onStart: (uploadId, again) => {
          id.current = uploadId
          setResumed(again)
        },
      })
      void navigate(`/edit/${done}`)
    } catch (e) {
      if (ctl.signal.aborted) return
      setError(e as Error)
      setPhase('failed')
    }
  }, [navigate, owner])

  const pick = (f?: File) => {
    if (!f) return
    if (!contentType(f)) return setError(new Error('Choose an MP4, MOV, WebM or MKV video.'))
    if (f.size > MAX_BYTES) return setError(new Error(`That video is ${bytes(f.size)}. The limit is 2 GB.`))
    if (f.size === 0) return setError(new Error('That file is empty.'))
    void start(f)
  }

  const cancel = () => {
    run.current?.abort()
    if (file) localStorage.removeItem(resumeKey(owner, file))
    if (id.current) void api.abortUpload(id.current).catch(() => {}) // it expires by itself anyway
    id.current = null
    setFile(null)
    setSent(0)
    setPhase('idle')
  }

  if (!file || phase === 'idle') {
    return (
      <div className="mx-auto grid max-w-2xl gap-6">
        <h1 className="text-3xl font-extrabold">Upload a video</h1>
        <label
          onDragOver={(e) => (e.preventDefault(), setOver(true))}
          onDragLeave={() => setOver(false)}
          onDrop={(e) => (e.preventDefault(), setOver(false), pick(e.dataTransfer.files[0]))}
          className={`grid cursor-pointer justify-items-center gap-2 rounded-lg border-2 border-dashed bg-panel px-6 py-16 text-center focus-within:outline-2 focus-within:outline-offset-2 focus-within:outline-ink ${over ? 'border-ink' : 'border-line hover:border-muted'}`}
        >
          <span className="text-xl font-bold">Drop a video here, or choose a file</span>
          <span className="text-muted">MP4, MOV, WebM or MKV, up to 2 GB</span>
          <input type="file" accept=".mp4,.m4v,.mov,.webm,.mkv,video/*" className="sr-only" onChange={(e) => pick(e.target.files?.[0])} />
        </label>
        <Problem error={error} />
        <p className="text-muted">If an upload is interrupted, choose the same file within 24 hours and it continues where it stopped.</p>
      </div>
    )
  }

  const pct = Math.min(100, Math.floor((sent / file.size) * 100))
  return (
    <div className="mx-auto grid max-w-2xl gap-6">
      <h1 className="text-3xl font-extrabold">{phase === 'paused' ? 'Upload paused' : phase === 'failed' ? 'Upload stopped' : 'Uploading'}</h1>
      <div className="grid gap-4 rounded-lg border border-line bg-panel p-6">
        <div className="flex flex-wrap justify-between gap-x-4">
          <p className="min-w-0 truncate font-semibold">{file.name}</p>
          <p className="tabular-nums text-muted">{bytes(sent)} of {bytes(file.size)}</p>
        </div>
        <div role="progressbar" aria-label="Upload progress" aria-valuemin={0} aria-valuemax={100} aria-valuenow={pct} className="h-3 overflow-hidden rounded bg-line">
          <div className="h-full bg-ink transition-[width]" style={{ width: `${pct}%` }} />
        </div>
        <p className="text-muted">
          {pct === 100 && phase === 'uploading' ? 'Putting the parts together…' : resumed ? 'Continuing an earlier upload.' : 'You can pause and continue at any time.'}
        </p>
        <Problem error={error} />
        <div className="flex gap-3">
          {phase === 'uploading' ? (
            <Button onClick={() => (run.current?.abort(), setPhase('paused'))}>Pause</Button>
          ) : (
            <Button look="primary" onClick={() => void start(file)}>Continue</Button>
          )}
          <Button look="quiet" onClick={cancel}>Cancel upload</Button>
        </div>
      </div>
    </div>
  )
}
