import { useQueryClient } from '@tanstack/react-query'
import { useEffect, useRef } from 'react'
import { Link, NavLink, Navigate, Outlet, useLocation } from 'react-router'
import { api, refresh } from '../lib/api'
import { useAuth } from '../lib/auth'
import { buttonClass } from './ui'

const nav = ({ isActive }: { isActive: boolean }) => `whitespace-nowrap py-2 text-sm font-medium sm:text-base ${isActive ? 'text-ink' : 'text-muted hover:text-ink'}`

export function Layout() {
  const auth = useAuth()
  const client = useQueryClient()
  const user = auth.status === 'signed-in' ? auth.user.id : null

  useEffect(() => {
    if (auth.status === 'loading') void refresh().catch(() => {}) // requests try again by themselves
  }, [auth.status])

  // Never show one account's data to the next.
  const last = useRef(user)
  useEffect(() => {
    if (last.current && last.current !== user) client.clear()
    last.current = user
  }, [user, client])

  return (
    <div className="flex min-h-dvh flex-col">
      <header className="border-b border-line bg-panel">
        <div className="mx-auto flex max-w-6xl flex-wrap items-center gap-x-3 gap-y-1 px-4 py-2 sm:gap-x-6">
          <Link to="/" className="py-2 text-lg font-extrabold tracking-tight [font-stretch:120%] sm:text-xl">ClipForge</Link>
          <nav className="flex flex-1 items-center gap-5">
            {/* On phones the logo, which goes to the same place, is enough. */}
            <span className="hidden sm:inline"><NavLink to="/" end className={nav}>Watch</NavLink></span>
            {user && <NavLink to="/clips" className={nav}>My clips</NavLink>}
          </nav>
          {auth.status === 'signed-in' && (
            <>
              <button type="button" className="cursor-pointer whitespace-nowrap py-2 text-sm text-muted hover:text-ink sm:text-base" onClick={() => void api.logout().catch(() => {})}>
                Sign out
              </button>
              <Link to="/upload" className={buttonClass('primary')}>Upload</Link>
            </>
          )}
          {auth.status === 'signed-out' && (
            <>
              <Link to="/login" className="whitespace-nowrap py-2 text-sm text-muted hover:text-ink sm:text-base">Sign in</Link>
              <Link to="/signup" className={buttonClass('primary')}>Sign up</Link>
            </>
          )}
        </div>
      </header>
      <main className="mx-auto w-full max-w-6xl flex-1 px-4 py-8">
        <Outlet />
      </main>
    </div>
  )
}

export function RequireAuth() {
  const auth = useAuth()
  const location = useLocation()
  if (auth.status === 'loading') return <p className="text-muted">Signing you in…</p>
  if (auth.status === 'signed-out') return <Navigate to="/login" replace state={{ from: location.pathname }} />
  return <Outlet />
}
