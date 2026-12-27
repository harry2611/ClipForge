// A typed client for the gateway. The access token lives in memory only; the
// refresh token is an HttpOnly cookie that scripts never see.

export interface User {
  id: string
  email: string
  display_name: string
}
export type ClipStatus = 'pending' | 'processing' | 'ready' | 'failed'
export type Visibility = 'public' | 'unlisted'
export interface Clip {
  id: string
  owner_id: string
  video_id: string
  title: string
  start_ms: number
  end_ms: number
  status: ClipStatus
  visibility: Visibility
  created_at: string
  playback_url?: string
  poster_url?: string
  failure_reason?: string
}
export interface FeedClip extends Clip {
  owner_name: string
  views: number
}
export interface Upload {
  id: string
  size_bytes: number
  part_size: number
  part_count: number
  status: 'uploading' | 'completed' | 'aborted'
  uploaded_parts: number[]
}
export interface Page<T> {
  clips: T[]
  next_cursor: string
}
interface Session {
  access_token: string
  expires_at: string
  user: User
}

export class ApiError extends Error {
  constructor(
    readonly status: number,
    readonly code: string,
    message: string,
    readonly retryAfter = 0,
  ) {
    super(message)
  }
}

// Remembers that a session probably exists, so that visitors who never signed
// in do not trigger a pointless refresh. It is a hint, not a credential.
const HINT = 'clipforge.session'
const LOCK = 'clipforge.refresh'

export type AuthState = { status: 'loading' | 'signed-out' } | { status: 'signed-in'; user: User }

let token: { value: string; expires: number } | null = null
let state: AuthState = { status: localStorage.getItem(HINT) ? 'loading' : 'signed-out' }
const listeners = new Set<() => void>()
const channel = typeof BroadcastChannel === 'undefined' ? null : new BroadcastChannel('clipforge.auth')
if (channel) channel.onmessage = () => clearSession()

export const authStore = {
  get: () => state,
  subscribe(fn: () => void) {
    listeners.add(fn)
    return () => void listeners.delete(fn)
  },
}

function setState(next: AuthState) {
  state = next
  for (const fn of listeners) fn()
}

function setSession(s: Session) {
  token = { value: s.access_token, expires: Date.parse(s.expires_at) }
  localStorage.setItem(HINT, '1')
  setState({ status: 'signed-in', user: s.user })
}

function clearSession() {
  token = null
  localStorage.removeItem(HINT)
  setState({ status: 'signed-out' })
}

async function send(path: string, init: RequestInit = {}): Promise<Response> {
  let res: Response
  try {
    res = await fetch(path, init)
  } catch (e) {
    if (init.signal?.aborted) throw e
    throw new ApiError(0, 'network', 'Could not reach ClipForge. Check your connection.')
  }
  if (res.ok) return res
  const body = await res.json().catch(() => null)
  throw new ApiError(
    res.status,
    body?.error?.code ?? 'unknown',
    body?.error?.message ?? 'Something went wrong. Try again.',
    Number(res.headers.get('Retry-After') ?? 0),
  )
}

// Refresh tokens work once, and reusing one later ends the session. The browser-wide
// lock makes tabs take turns, so each sends the newest cookie.
function withLock<T>(fn: () => Promise<T>): Promise<T> {
  return navigator.locks ? navigator.locks.request(LOCK, fn) as Promise<T> : fn()
}

let refreshing: Promise<void> | null = null

export function refresh(): Promise<void> {
  refreshing ??= withLock(async () => {
    try {
      const res = await send('/v1/auth/refresh', { method: 'POST' })
      setSession(await res.json())
    } catch (e) {
      if (e instanceof ApiError && e.status === 401) clearSession()
      throw e
    }
  }).finally(() => (refreshing = null))
  return refreshing
}

/** Sends a request, signed in if possible, renewing the token when needed. */
export async function authed(path: string, init: RequestInit = {}): Promise<Response> {
  const attempt = async () => {
    if (state.status !== 'signed-out' && (!token || token.expires - Date.now() < 30_000)) {
      await refresh().catch((e: unknown) => {
        if (!(e instanceof ApiError && e.status === 401)) throw e
      })
    }
    const headers = new Headers(init.headers)
    if (token) headers.set('Authorization', `Bearer ${token.value}`)
    return send(path, { ...init, headers })
  }
  try {
    return await attempt()
  } catch (e) {
    if (!(e instanceof ApiError && e.code === 'unauthenticated' && token)) throw e
    token = null // rejected early, for example after a key change
    return attempt()
  }
}

async function call<T>(method: string, path: string, body?: unknown, init: RequestInit = {}): Promise<T> {
  const res = await authed(path, { ...init, method, body: body === undefined ? undefined : JSON.stringify(body) })
  return res.status === 204 ? (undefined as T) : res.json()
}

const query = (cursor: string, limit: number) => `limit=${limit}${cursor ? `&cursor=${encodeURIComponent(cursor)}` : ''}`

export const api = {
  async signup(input: { email: string; display_name: string; password: string }) {
    setSession(await (await send('/v1/auth/signup', { method: 'POST', body: JSON.stringify(input) })).json())
  },
  async login(input: { email: string; password: string }) {
    setSession(await (await send('/v1/auth/login', { method: 'POST', body: JSON.stringify(input) })).json())
  },
  async logout() {
    await withLock(() => send('/v1/auth/logout', { method: 'POST' }))
    clearSession()
    channel?.postMessage('signed-out')
  },
  feed: (sort: 'trending' | 'recent', cursor: string) => call<Page<FeedClip>>('GET', `/v1/feed/${sort}?${query(cursor, 24)}`),
  clip: (id: string) => call<Clip>('GET', `/v1/clips/${encodeURIComponent(id)}`),
  myClips: (cursor: string) => call<Page<Clip>>('GET', `/v1/clips?${query(cursor, 20)}`),
  createClip: (input: Pick<Clip, 'video_id' | 'title' | 'start_ms' | 'end_ms' | 'visibility'>, key: string) =>
    call<Clip>('POST', '/v1/clips', input, { headers: { 'Idempotency-Key': key } }),
  updateClip: (id: string, input: Partial<Pick<Clip, 'title' | 'visibility'>>) => call<Clip>('PATCH', `/v1/clips/${id}`, input),
  deleteClip: (id: string) => call<void>('DELETE', `/v1/clips/${id}`),
  recordView: (id: string) => call<void>('POST', `/v1/clips/${id}/views`),
  createUpload: (input: { filename: string; content_type: string; size_bytes: number }) => call<Upload>('POST', '/v1/uploads', input),
  upload: (id: string) => call<Upload>('GET', `/v1/uploads/${encodeURIComponent(id)}`),
  presignPart: async (id: string, part: number) =>
    (await call<{ parts: { url: string }[] }>('POST', `/v1/uploads/${id}/parts`, { part_numbers: [part] })).parts[0]!.url,
  completeUpload: (id: string) => call<Upload>('POST', `/v1/uploads/${id}/complete`),
  abortUpload: (id: string) => call<void>('DELETE', `/v1/uploads/${id}`),
  uploadSource: async (id: string) => (await call<{ url: string }>('GET', `/v1/uploads/${encodeURIComponent(id)}/source`)).url,
}
