import { useQuery } from '@tanstack/react-query'
import { useState } from 'react'
import { Link, useParams } from 'react-router'
import { Player } from '../components/Player'
import { Button, buttonClass, Empty, Problem } from '../components/ui'
import { api, ApiError } from '../lib/api'
import { useAuth } from '../lib/auth'
import { ago } from '../lib/format'

export function Watch() {
  const { id = '' } = useParams()
  const auth = useAuth()
  const [copied, setCopied] = useState(false)
  const q = useQuery({
    queryKey: ['clip', id],
    queryFn: () => api.clip(id),
    // Reached before the render finished: check until it has.
    refetchInterval: (s) => (s.state.data && ['pending', 'processing'].includes(s.state.data.status) ? 3000 : false),
  })
  if (q.error instanceof ApiError && [400, 404].includes(q.error.status)) {
    return (
      <Empty title="Clip not found">
        <p>It may have been deleted, or the link is incomplete.</p>
        <Link to="/" className={buttonClass()}>See what’s trending</Link>
      </Empty>
    )
  }
  if (q.isError) return <Problem error={q.error} retry={() => void q.refetch()} />
  if (q.isPending) return <div aria-busy="true" aria-label="Loading clip" className="mx-auto aspect-video max-w-4xl animate-pulse rounded-lg bg-line" />

  const clip = q.data
  const mine = auth.status === 'signed-in' && auth.user.id === clip.owner_id
  return (
    <article className="mx-auto grid max-w-4xl gap-4">
      {clip.playback_url ? (
        <Player key={clip.id} src={clip.playback_url} poster={clip.poster_url} title={clip.title} onWatched={() => void api.recordView(clip.id).catch(() => {})} />
      ) : (
        <div className="grid aspect-video place-items-center rounded-lg bg-track p-6 text-center text-white">
          {clip.status === 'failed' ? `This clip failed: ${clip.failure_reason ?? 'processing failed'}.` : 'Rendering this clip. It will play here when it’s ready.'}
        </div>
      )}
      <div className="flex flex-wrap items-start gap-3">
        <div className="min-w-0 flex-1 basis-64">
          <h1 className="text-2xl font-bold wrap-anywhere">{clip.title}</h1>
          <p className="text-muted">{ago(clip.created_at)}{clip.visibility === 'unlisted' && ', unlisted'}</p>
        </div>
        {mine && <Link to={`/edit/${clip.video_id}`} className={buttonClass()}>Cut another clip</Link>}
        <Button onClick={() => void navigator.clipboard.writeText(location.href).then(() => (setCopied(true), setTimeout(() => setCopied(false), 2000)))}>
          <span aria-live="polite">{copied ? 'Link copied' : 'Copy link'}</span>
        </Button>
      </div>
    </article>
  )
}
