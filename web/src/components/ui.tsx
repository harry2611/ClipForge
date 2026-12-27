import type { ButtonHTMLAttributes, InputHTMLAttributes, ReactNode } from 'react'
import { useId } from 'react'

const looks = {
  primary: 'bg-rec text-rec-ink hover:brightness-110',
  plain: 'bg-panel text-ink border border-line hover:border-muted',
  quiet: 'text-muted hover:text-ink',
}
export const buttonClass = (look: keyof typeof looks = 'plain') =>
  `inline-flex h-10 items-center justify-center gap-2 whitespace-nowrap rounded-md px-4 font-semibold transition-[filter,border-color,color] cursor-pointer disabled:cursor-not-allowed disabled:opacity-50 ${looks[look]}`

export function Button({ look = 'plain', className = '', ...props }: ButtonHTMLAttributes<HTMLButtonElement> & { look?: keyof typeof looks }) {
  return <button type="button" className={`${buttonClass(look)} ${className}`} {...props} />
}

export const inputClass = 'h-10 w-full rounded-md border border-line bg-panel px-3 text-ink'

export function Field({ label, hint, ...props }: InputHTMLAttributes<HTMLInputElement> & { label: string; hint?: string }) {
  const id = useId()
  return (
    <div className="grid gap-1.5">
      <label htmlFor={id} className="font-medium">{label}</label>
      <input id={id} aria-describedby={hint ? `${id}-hint` : undefined} className={inputClass} {...props} />
      {hint && <p id={`${id}-hint`} className="text-sm text-muted">{hint}</p>}
    </div>
  )
}

export function Problem({ error, retry }: { error: unknown; retry?: () => void }) {
  if (!error) return null
  return (
    <div role="alert" className="flex flex-wrap items-center gap-3 rounded-md border border-rec bg-panel px-4 py-3">
      <p className="min-w-0 flex-1">{error instanceof Error ? error.message : 'Something went wrong. Try again.'}</p>
      {retry && <Button onClick={retry}>Try again</Button>}
    </div>
  )
}

export function Empty({ title, children }: { title: string; children: ReactNode }) {
  return (
    <div className="grid justify-items-start gap-4 rounded-lg border border-line bg-panel p-8">
      <h2 className="text-xl font-bold">{title}</h2>
      <div className="grid justify-items-start gap-4 text-muted">{children}</div>
    </div>
  )
}
