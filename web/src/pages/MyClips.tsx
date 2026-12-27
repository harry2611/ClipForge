import { useInfiniteQuery, useMutation, useQueryClient } from '@tanstack/react-query'
import { useRef, useState, type FormEvent } from 'react'
import { Link } from 'react-router'
import { LoadMore } from '../components/LoadMore'
import { Button, buttonClass, Empty, Field, Problem } from '../components/ui'
import { api, type Clip } from '../lib/api'
import { ago, seconds } from '../lib/format'
import { useLiveClips } from '../lib/live'

export function MyClips() {
  useLiveClips()
  const q = useInfiniteQuery({
    queryKey: ['clips'],
    queryFn: ({ pageParam }) => api.myClips(pageParam),
    initialPageParam: '',
    getNextPageParam: (p) => p.next_cursor || undefined,
  })
  const clips = q.data?.pages.flatMap((p) => p.clips) ?? []
  return (
    <div className="grid gap-6">
      <h1 className="text-3xl font-extrabold">My clips</h1>
      {q.isPending && <div aria-busy="true" aria-label="Loading your clips" className="h-28 animate-pulse rounded-lg bg-line" />}
      {q.isError && !q.data && <Problem error={q.error} retry={() => void q.refetch()} />}
      {q.data && clips.length === 0 && (
        <Empty title="Nothing here yet">
          <p>Upload a video and cut your first clip from it.</p>
          <Link to="/upload" className={buttonClass()}>Upload a video</Link>
        </Empty>
      )}
      {clips.length > 0 && (
        <ul className="divide-y divide-line rounded-lg border border-line bg-panel">
          {clips.map((c) => <Row key={c.id} clip={c} />)}
        </ul>
      )}
      <LoadMore more={q.hasNextPage} busy={q.isFetchingNextPage} failed={q.isFetchNextPageError} load={q.fetchNextPage} />
    </div>
  )
}

const statuses = {
  pending: ['Waiting to render', 'text-muted'],
  processing: ['Rendering', 'text-warn'],
  ready: ['Ready', 'text-ok'],
  failed: ['Failed', 'text-rec'],
} as const

function Row({ clip }: { clip: Clip }) {
  const client = useQueryClient()
  const [editing, setEditing] = useState(false)
  const dialog = useRef<HTMLDialogElement>(null)
  const refresh = () => client.invalidateQueries({ queryKey: ['clips'] })
  const save = useMutation({
    mutationFn: (input: Parameters<typeof api.updateClip>[1]) => api.updateClip(clip.id, input),
    onSuccess: () => (setEditing(false), refresh()),
  })
  const remove = useMutation({ mutationFn: () => api.deleteClip(clip.id), onSuccess: refresh })
  const [label, color] = statuses[clip.status]
  const busy = clip.status === 'pending' || clip.status === 'processing'

  return (
    <li className="grid grid-cols-[7rem_1fr] gap-x-4 gap-y-3 p-4 sm:grid-cols-[10rem_1fr_auto]">
      <div className="aspect-video self-start overflow-hidden rounded bg-black">
        {clip.poster_url && <img src={clip.poster_url} alt="" className="size-full object-contain" />}
      </div>
      <div className="grid min-w-0 content-start gap-1">
        {editing ? (
          <form
            className="grid gap-3"
            onSubmit={(e: FormEvent<HTMLFormElement>) => {
              e.preventDefault()
              save.mutate({ title: String(new FormData(e.currentTarget).get('title')) })
            }}
          >
            <Field label="Title" name="title" defaultValue={clip.title} required maxLength={120} autoFocus />
            <div className="flex gap-3">
              <Button type="submit" disabled={save.isPending}>Save</Button>
              <Button look="quiet" onClick={() => (setEditing(false), save.reset())}>Cancel</Button>
            </div>
          </form>
        ) : (
          <h2 className="font-semibold wrap-anywhere">
            {clip.status === 'ready' ? <Link to={`/c/${clip.id}`} className="hover:underline">{clip.title}</Link> : clip.title}
          </h2>
        )}
        <p className={`flex items-center gap-2 font-medium ${color}`} aria-live="polite">
          <span aria-hidden className={`size-2 rounded-full bg-current ${busy ? 'animate-pulse' : ''}`} />
          {label}{clip.failure_reason && `: ${clip.failure_reason}`}
        </p>
        <p className="text-sm text-muted">
          {seconds(clip.end_ms - clip.start_ms)} long, {clip.visibility}, {ago(clip.created_at)}
        </p>
        <Problem error={save.error ?? remove.error} />
      </div>
      <div className="col-span-2 -mx-2 flex flex-wrap content-start gap-x-1 sm:col-span-1 sm:-mt-2">
        <Button look="quiet" className="px-2!" onClick={() => setEditing(true)}>Rename</Button>
        <Button look="quiet" className="px-2!" disabled={save.isPending} onClick={() => save.mutate({ visibility: clip.visibility === 'public' ? 'unlisted' : 'public' })}>
          Make {clip.visibility === 'public' ? 'unlisted' : 'public'}
        </Button>
        <Button look="quiet" className="px-2!" onClick={() => dialog.current?.showModal()}>Delete</Button>
      </div>
      <dialog ref={dialog} aria-label="Delete clip" className="m-auto max-w-sm rounded-lg border border-line bg-panel p-6 text-ink backdrop:bg-black/60">
        <form method="dialog" className="grid gap-4">
          <h2 className="text-xl font-bold">Delete this clip?</h2>
          <p className="wrap-anywhere">“{clip.title}” will stop playing for everyone. This can’t be undone.</p>
          <div className="flex gap-3">
            <Button type="submit" look="primary" onClick={() => remove.mutate()}>Delete clip</Button>
            <Button type="submit">Keep it</Button>
          </div>
        </form>
      </dialog>
    </li>
  )
}
