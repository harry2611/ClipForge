import { useMutation } from '@tanstack/react-query'
import type { FormEvent } from 'react'
import { Link, Navigate, useLocation } from 'react-router'
import { Button, Field, Problem } from '../components/ui'
import { api } from '../lib/api'
import { useAuth } from '../lib/auth'

export function Auth({ mode }: { mode: 'login' | 'signup' }) {
  const auth = useAuth()
  const from = (useLocation().state as { from?: string } | null)?.from
  const signup = mode === 'signup'
  const submit = useMutation({
    mutationFn: (f: FormData) => {
      const get = (k: string) => String(f.get(k) ?? '')
      const base = { email: get('email'), password: get('password') }
      return signup ? api.signup({ ...base, display_name: get('name') }) : api.login(base)
    },
  })
  if (auth.status === 'signed-in') return <Navigate to={from ?? (signup ? '/upload' : '/')} replace />

  return (
    <div className="mx-auto grid max-w-sm gap-6 pt-4">
      <h1 className="text-3xl font-extrabold">{signup ? 'Create your account' : 'Sign in'}</h1>
      <form
        className="grid gap-4"
        onSubmit={(e: FormEvent<HTMLFormElement>) => {
          e.preventDefault()
          submit.mutate(new FormData(e.currentTarget))
        }}
      >
        {signup && <Field label="Display name" name="name" required maxLength={50} autoComplete="nickname" hint="Shown on your clips." />}
        <Field label="Email" name="email" type="email" required autoComplete="email" />
        <Field
          label="Password" name="password" type="password" required minLength={signup ? 10 : undefined} maxLength={128}
          autoComplete={signup ? 'new-password' : 'current-password'} hint={signup ? 'At least 10 characters.' : undefined}
        />
        <Problem error={submit.error} />
        <Button type="submit" look="primary" disabled={submit.isPending}>{signup ? 'Sign up' : 'Sign in'}</Button>
      </form>
      <p className="text-muted">
        {signup ? 'Have an account? ' : 'New here? '}
        <Link className="text-ink underline" to={signup ? '/login' : '/signup'} state={{ from }}>{signup ? 'Sign in' : 'Create an account'}</Link>
      </p>
    </div>
  )
}
