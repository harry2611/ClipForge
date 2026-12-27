import { ApiError, type Upload } from './api'

export interface UploadApi {
  createUpload(input: { filename: string; content_type: string; size_bytes: number }): Promise<Upload>
  upload(id: string): Promise<Upload>
  presignPart(id: string, part: number): Promise<string>
  completeUpload(id: string): Promise<Upload>
}
export type PutPart = (url: string, body: Blob, onBytes: (sent: number) => void, signal: AbortSignal) => Promise<void>

export interface Options {
  api: UploadApi
  owner: string
  signal: AbortSignal
  onProgress(sent: number): void
  /** Called once the ID is known, and whether an earlier upload is continuing. */
  onStart?(id: string, resumed: boolean): void
  put?: PutPart
  storage?: Pick<Storage, 'getItem' | 'setItem' | 'removeItem'>
  sleep?(ms: number, signal: AbortSignal): Promise<void>
}

const CONCURRENCY = 3
const ATTEMPTS = 7
export const MAX_BYTES = 2 * 1024 ** 3

const types: Record<string, string> = {
  mp4: 'video/mp4', m4v: 'video/mp4', mov: 'video/quicktime', webm: 'video/webm', mkv: 'video/x-matroska',
}

/** Browsers often leave the type empty for MKV, so go by the file name. */
export function contentType(file: File): string | undefined {
  return types[file.name.split('.').pop()?.toLowerCase() ?? '']
}

/** Finds an interrupted upload of the same file, as far as a browser can tell. */
export const resumeKey = (owner: string, f: File) => `clipforge.upload:${owner}:${f.name}:${f.size}:${f.lastModified}`

/** Uploads file in parts and returns the upload ID. Call it again with the same
 * file to carry on after a pause, a crash or a reload: storage knows which parts
 * it has, so only the missing ones are sent. */
export async function uploadFile(file: File, o: Options): Promise<string> {
  const storage = o.storage ?? localStorage
  const put = o.put ?? putPart
  const sleep = o.sleep ?? wait
  const key = resumeKey(o.owner, file)
  const retry = <T>(fn: () => Promise<T>) => withRetry(fn, sleep, o.signal)

  let upload: Upload | null = null
  const saved = storage.getItem(key)
  if (saved) {
    upload = await retry(() => o.api.upload(saved)).catch((e: unknown) => {
      if (e instanceof ApiError && e.status === 404) return null
      throw e
    })
    if (upload?.status === 'aborted') upload = null
  }
  const resumed = upload !== null
  if (!upload) {
    const content_type = contentType(file)
    if (!content_type) throw new Error('Choose an MP4, MOV, WebM or MKV video.')
    upload = await retry(() => o.api.createUpload({ filename: file.name, content_type, size_bytes: file.size }))
    storage.setItem(key, upload.id)
  }
  const { id, part_size, part_count } = upload
  o.onStart?.(id, resumed)

  if (upload.status !== 'completed') {
    const stored = new Set(upload.uploaded_parts)
    const slice = (n: number) => file.slice((n - 1) * part_size, Math.min(n * part_size, file.size))
    const sent = new Map<number, number>([...stored].map((n) => [n, slice(n).size]))
    const report = () => o.onProgress([...sent.values()].reduce((a, b) => a + b, 0))
    report()
    const queue = Array.from({ length: part_count }, (_, i) => i + 1).filter((n) => !stored.has(n))

    // If one worker gives up, stop the others too.
    const stop = new AbortController()
    const signal = AbortSignal.any([o.signal, stop.signal])
    const worker = async () => {
      for (let n = queue.shift(); n !== undefined; n = queue.shift()) {
        const part = n
        const body = slice(part)
        await withRetry(async () => {
          // A new URL for each attempt, since the last one may have expired.
          const url = await o.api.presignPart(id, part)
          await put(url, body, (bytes) => (sent.set(part, bytes), report()), signal)
        }, async (ms, s) => {
          sent.set(part, 0)
          report()
          await sleep(ms, s)
        }, signal)
        sent.set(part, body.size)
        report()
      }
    }
    try {
      await Promise.all(Array.from({ length: CONCURRENCY }, worker))
    } catch (e) {
      stop.abort()
      throw e
    }
    await retry(() => o.api.completeUpload(id))
  }
  storage.removeItem(key)
  return id
}

function permanent(e: unknown) {
  return e instanceof ApiError && e.status >= 400 && e.status < 500 && e.status !== 429
}

async function withRetry<T>(fn: () => Promise<T>, sleep: NonNullable<Options['sleep']>, signal: AbortSignal): Promise<T> {
  for (let attempt = 1; ; attempt++) {
    signal.throwIfAborted()
    try {
      return await fn()
    } catch (e) {
      signal.throwIfAborted()
      if (permanent(e) || attempt === ATTEMPTS) throw e
      const ceiling = Math.min(1000 * 2 ** (attempt - 1), 30_000)
      const asked = e instanceof ApiError ? e.retryAfter * 1000 : 0
      await sleep(Math.max(asked, ceiling / 2 + Math.random() * (ceiling / 2)), signal)
    }
  }
}

function wait(ms: number, signal: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    const done = () => {
      clearTimeout(timer)
      window.removeEventListener('online', done)
      signal.removeEventListener('abort', aborted)
      resolve()
    }
    const aborted = () => (done(), reject(signal.reason))
    const timer = setTimeout(done, ms)
    window.addEventListener('online', done) // no need to wait once we are back
    signal.addEventListener('abort', aborted)
  })
}

// XMLHttpRequest, because fetch cannot report upload progress.
const putPart: PutPart = (url, body, onBytes, signal) =>
  new Promise((resolve, reject) => {
    const xhr = new XMLHttpRequest()
    const abort = () => xhr.abort()
    signal.addEventListener('abort', abort)
    xhr.upload.onprogress = (e) => onBytes(e.loaded)
    xhr.onload = () => (xhr.status === 200 ? resolve() : reject(new Error(`Storage answered ${xhr.status}.`)))
    xhr.onerror = () => reject(new Error('The connection dropped.'))
    xhr.onabort = () => reject(signal.reason)
    xhr.onloadend = () => signal.removeEventListener('abort', abort)
    xhr.open('PUT', url)
    xhr.send(body)
  })
