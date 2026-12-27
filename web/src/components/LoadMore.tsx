import { useEffect, useRef, useState } from 'react'
import { Button } from './ui'

/** Loads the next page when scrolled near. The button is for keyboards, and for
 * trying again after an error. */
export function LoadMore({ more, busy, failed, load }: { more: boolean; busy: boolean; failed: boolean; load: () => void }) {
  const ref = useRef<HTMLDivElement>(null)
  const [near, setNear] = useState(false)
  useEffect(() => {
    if (!more) return
    const o = new IntersectionObserver(([e]) => setNear(e!.isIntersecting), { rootMargin: '600px' })
    o.observe(ref.current!)
    return () => o.disconnect()
  }, [more])
  // Checked after every page, since a short one may leave the end in view.
  useEffect(() => {
    if (near && more && !busy && !failed) load()
  }, [near, more, busy, failed, load])
  if (!more) return null
  return (
    <div ref={ref} className="grid justify-items-center gap-3 py-8">
      {failed && <p role="alert">Could not load more clips.</p>}
      <Button onClick={load} disabled={busy}>{busy ? 'Loading…' : failed ? 'Try again' : 'Load more'}</Button>
    </div>
  )
}
