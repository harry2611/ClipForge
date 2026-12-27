import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { StrictMode } from 'react'
import { createRoot } from 'react-dom/client'
import { createBrowserRouter, Link, RouterProvider } from 'react-router'
import { Layout, RequireAuth } from './components/Layout'
import { buttonClass, Empty } from './components/ui'
import './index.css'
import { ApiError } from './lib/api'
import { Auth } from './pages/Auth'
import { Edit } from './pages/Edit'
import { Feed } from './pages/Feed'
import { MyClips } from './pages/MyClips'
import { Upload } from './pages/Upload'
import { Watch } from './pages/Watch'

const client = new QueryClient({
  defaultOptions: {
    queries: {
      staleTime: 15_000,
      // Asking again does not help when the request itself is refused.
      retry: (count, e) => count < 2 && !(e instanceof ApiError && e.status >= 400 && e.status < 500),
    },
  },
})

const notFound = (
  <Empty title="Page not found">
    <p>There is nothing at this address.</p>
    <Link to="/" className={buttonClass()}>See what’s trending</Link>
  </Empty>
)

const router = createBrowserRouter([
  {
    element: <Layout />,
    children: [
      // Keys keep the two versions of a page from sharing state.
      { path: '/', element: <Feed key="trending" sort="trending" /> },
      { path: '/new', element: <Feed key="recent" sort="recent" /> },
      { path: '/c/:id', element: <Watch /> },
      { path: '/login', element: <Auth key="login" mode="login" /> },
      { path: '/signup', element: <Auth key="signup" mode="signup" /> },
      {
        element: <RequireAuth />,
        children: [
          { path: '/upload', element: <Upload /> },
          { path: '/edit/:videoId', element: <Edit /> },
          { path: '/clips', element: <MyClips /> },
        ],
      },
      { path: '*', element: notFound },
    ],
  },
])

createRoot(document.getElementById('root')!).render(
  <StrictMode>
    <QueryClientProvider client={client}>
      <RouterProvider router={router} />
    </QueryClientProvider>
  </StrictMode>,
)
