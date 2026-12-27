import { useInfiniteQuery } from '@tanstack/react-query'
import { Link, NavLink } from 'react-router'
import { LoadMore } from '../components/LoadMore'
import { buttonClass, Empty, Problem } from '../components/ui'
import { api, type FeedClip } from '../lib/api'
import { useAuth } from '../lib/auth'
import { ago, seconds, viewCount } from '../lib/format'

const tab = ({ isActive }: { isActive: boolean }) =>
  `border-b-2 pb-1 text-lg font-semibold ${isActive ? 'border-ink' : 'border-transparent text-muted hover:text-ink'}`

export function Feed({ sort }: { sort: 'trending' | 'recent' }) {
  const signedIn = useAuth().status === 'signed-in'
  const q = useInfiniteQuery({
    queryKey: ['feed', sort],
    queryFn: ({ pageParam }) => api.feed(sort, pageParam),
    initialPageParam: '',
    getNextPageParam: (p) => p.next_cursor || undefined,
  })
  // The ranking can change between pages, so a clip may arrive twice.
  const clips = [...new Map(q.data?.pages.flatMap((p) => p.clips).map((c) => [c.id, c])).values()]

  return (
    <>
      <h1 className="sr-only">{sort === 'trending' ? 'Trending clips' : 'New clips'}</h1>
      <nav aria-label="Feeds" className="mb-6 flex gap-6">
        <NavLink to="/" end className={tab}>Trending</NavLink>
        <NavLink to="/new" className={tab}>New</NavLink>
      </nav>
      {q.isPending && <Skeleton />}
      {q.isError && !q.data && <Problem error={q.error} retry={() => void q.refetch()} />}
      {q.data && clips.length === 0 && !q.hasNextPage && (
        <Empty title="No clips yet">
          <p>Clips show up here as soon as someone publishes one.</p>
          <Link to={signedIn ? '/upload' : '/signup'} className={buttonClass()}>{signedIn ? 'Upload a video' : 'Sign up to make the first one'}</Link>
        </Empty>
      )}
      <ul className="grid gap-x-5 gap-y-8 sm:grid-cols-2 lg:grid-cols-3">
        {clips.map((c) => <Card key={c.id} clip={c} />)}
      </ul>
      <LoadMore more={q.hasNextPage} busy={q.isFetchingNextPage} failed={q.isFetchNextPageError} load={q.fetchNextPage} />
    </>
  )
}

function Card({ clip }: { clip: FeedClip }) {
  return (
    <li className="min-w-0">
      <Link to={`/c/${clip.id}`} className="group grid gap-2">
        <div className="relative overflow-hidden rounded-lg bg-black">
          <img src={clip.poster_url} alt="" loading="lazy" className="aspect-video w-full object-contain transition-transform duration-300 group-hover:scale-103" />
          <span className="absolute bottom-2 right-2 rounded bg-black/80 px-1.5 text-sm font-medium tabular-nums text-white">
            {seconds(clip.end_ms - clip.start_ms)}
          </span>
        </div>
        <h2 className="line-clamp-2 font-semibold wrap-anywhere group-hover:underline">{clip.title}</h2>
      </Link>
      <p className="truncate text-sm text-muted">{clip.owner_name}</p>
      <p className="text-sm text-muted">{viewCount(clip.views)}, {ago(clip.created_at)}</p>
    </li>
  )
}

function Skeleton() {
  return (
    <div aria-busy="true" aria-label="Loading clips" className="grid gap-x-5 gap-y-8 sm:grid-cols-2 lg:grid-cols-3">
      {Array.from({ length: 6 }, (_, i) => <div key={i} className="aspect-video animate-pulse rounded-lg bg-line" />)}
    </div>
  )
}
