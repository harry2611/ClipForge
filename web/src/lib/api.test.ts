import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import { readEvents } from './live'

const json = (status: number, body: unknown) => new Response(JSON.stringify(body), { status })
const session = (token: string, ttl = 900_000) => ({
  access_token: token, expires_at: new Date(Date.now() + ttl).toISOString(), user: { id: 'u', email: 'e', display_name: 'n' },
})

let fetch: ReturnType<typeof vi.fn>
beforeEach(() => {
  vi.resetModules()
  localStorage.clear()
  fetch = vi.fn()
  vi.stubGlobal('fetch', fetch)
})
afterEach(() => vi.unstubAllGlobals())
const paths = () => fetch.mock.calls.map((c) => c[0])

it('does not refresh for visitors who never signed in', async () => {
  const { api } = await import('./api')
  fetch.mockResolvedValue(json(200, { clips: [], next_cursor: '' }))
  await api.feed('trending', '')
  expect(paths()).toEqual(['/v1/feed/trending?limit=24'])
})

it('shares one refresh between simultaneous requests', async () => {
  localStorage.setItem('clipforge.session', '1')
  const { api } = await import('./api')
  fetch.mockImplementation(async (p: string) => (p.endsWith('refresh') ? json(200, session('t1')) : json(200, { clips: [] })))
  await Promise.all([api.myClips(''), api.myClips(''), api.feed('recent', '')])
  expect(paths().filter((p) => p === '/v1/auth/refresh')).toHaveLength(1)
  expect(new Headers(fetch.mock.calls.at(-1)![1].headers).get('Authorization')).toBe('Bearer t1')
})

it('renews and retries once when a token is rejected', async () => {
  const { api } = await import('./api')
  fetch.mockResolvedValueOnce(json(200, session('old')))
  await api.login({ email: 'e', password: 'p' })
  fetch
    .mockResolvedValueOnce(json(401, { error: { code: 'unauthenticated', message: '' } }))
    .mockResolvedValueOnce(json(200, session('new')))
    .mockResolvedValueOnce(json(200, { clips: [] }))
  await api.myClips('')
  expect(paths().slice(1)).toEqual(['/v1/clips?limit=20', '/v1/auth/refresh', '/v1/clips?limit=20'])
})

it('signs out when the refresh token is no longer valid', async () => {
  localStorage.setItem('clipforge.session', '1')
  const { api, authStore } = await import('./api')
  fetch.mockImplementation(async () => json(401, { error: { code: 'unauthenticated', message: 'no' } }))
  await expect(api.myClips('')).rejects.toThrow('no')
  expect(authStore.get().status).toBe('signed-out')
})

it('stays signed in when the refresh fails for another reason', async () => {
  localStorage.setItem('clipforge.session', '1')
  const { api, authStore } = await import('./api')
  fetch.mockRejectedValue(new TypeError('offline'))
  await expect(api.myClips('')).rejects.toThrow('Could not reach')
  expect(authStore.get().status).toBe('loading')
})

it('parses events split across chunks', async () => {
  const chunks = ['event: open\ndata: {}\n\nev', 'ent: clip\nda', 'ta: {}\n\n: keep-alive\n\n']
  const body = new ReadableStream<Uint8Array>({
    start(c) {
      for (const s of chunks) c.enqueue(new TextEncoder().encode(s))
      c.close()
    },
  })
  const seen: string[] = []
  await readEvents(body, (n) => seen.push(n))
  expect(seen).toEqual(['open', 'clip'])
})
