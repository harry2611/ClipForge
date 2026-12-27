import { useQueryClient } from '@tanstack/react-query'
import { useEffect } from 'react'
import { ApiError, authed } from './api'

/** Calls onEvent for each server-sent event until the stream ends. */
export async function readEvents(body: ReadableStream<Uint8Array>, onEvent: (name: string) => void) {
  const reader = body.pipeThrough(new TextDecoderStream() as ReadableWritablePair<string, Uint8Array>).getReader()
  let buffer = ''
  for (;;) {
    const { done, value } = await reader.read()
    if (done) return
    buffer += value
    const events = buffer.split('\n\n')
    buffer = events.pop()! // possibly incomplete
    for (const e of events) {
      const name = /^event: (.+)$/m.exec(e)?.[1]
      if (name) onEvent(name)
    }
  }
}

/** Keeps the signed-in user's clips current while mounted. fetch is used rather
 * than EventSource, which cannot send an Authorization header. */
export function useLiveClips() {
  const client = useQueryClient()
  useEffect(() => {
    const stop = new AbortController()
    const run = async () => {
      for (let failures = 0; !stop.signal.aborted; ) {
        try {
          const res = await authed('/v1/events', { signal: stop.signal })
          // "open" reloads as well, to catch what changed while disconnected.
          await readEvents(res.body!, () => {
            failures = 0
            void client.invalidateQueries({ queryKey: ['clips'] })
          })
        } catch (e) {
          if (stop.signal.aborted || (e instanceof ApiError && e.status === 401)) return
          failures++
        }
        const ceiling = Math.min(1000 * 2 ** failures, 30_000)
        await new Promise((r) => setTimeout(r, ceiling / 2 + Math.random() * (ceiling / 2)))
      }
    }
    void run()
    return () => stop.abort()
  }, [client])
}
