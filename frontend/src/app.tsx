import { Database, LayoutDashboard, Server, ShieldCheck, SquareTerminal, UsersRound, Waypoints, Workflow, Wrench } from 'lucide-react'
import { useCallback, useEffect, useState, type FormEvent } from 'react'
import { ApiContext, ApiError, errorMessage, request, type RequestApi } from './api'
import { isEngineer } from './format'
import { decodeSegment, href, navigate, useLocation } from './navigation'
import { DatasetPageView, Datasets } from './pages/datasets'
import Lineage from './pages/lineage'
import { Infrastructure, Maintenance, Pipelines, UserManagement } from './pages/operations'
import Overview from './pages/overview'
import Quality from './pages/quality'
import SqlWorkspace from './pages/sql'
import { SignInLayout, WorkspaceShell, type NavigationItem } from './shell'
import type { Session, User } from './types'
import { Button, Empty, Loading, Notice, PasswordInput } from './ui'

const SESSION_KEY = 'stratum-session'
const navItems: NavigationItem[] = [
  { path: '/overview', label: 'Overview', icon: LayoutDashboard, tone: 'blue', group: 'Workspace' },
  { path: '/datasets', label: 'Data explorer', icon: Database, tone: 'cyan', group: 'Workspace' },
  { path: '/sql', label: 'SQL workspace', icon: SquareTerminal, tone: 'violet', group: 'Workspace' },
  { path: '/quality', label: 'Data quality', icon: ShieldCheck, tone: 'green', group: 'Workspace' },
  { path: '/lineage', label: 'Lineage', icon: Waypoints, tone: 'teal', group: 'Workspace' },
  { path: '/pipelines', label: 'Pipelines', icon: Workflow, tone: 'blue', group: 'Operations' },
  { path: '/maintenance', label: 'Maintenance', icon: Wrench, tone: 'amber', group: 'Operations' },
  { path: '/infrastructure', label: 'Infrastructure', icon: Server, tone: 'cyan', group: 'Operations' },
  { path: '/users', label: 'Users', icon: UsersRound, tone: 'violet', group: 'Administration' },
]

export function App() {
  const [token, setToken] = useState(() => sessionStorage.getItem(SESSION_KEY) ?? '')
  const [user, setUser] = useState<User | null>(null)
  const [checking, setChecking] = useState(Boolean(token))
  const [loginError, setLoginError] = useState('')
  const [submitting, setSubmitting] = useState(false)
  const { path, params } = useLocation()

  const clearSession = useCallback(() => {
    sessionStorage.removeItem(SESSION_KEY)
    setToken('')
    setUser(null)
    setChecking(false)
  }, [])

  const api: RequestApi = useCallback(async (route, options) => {
    try {
      return await request(route, options, token)
    } catch (error) {
      if (error instanceof ApiError && error.status === 401) clearSession()
      throw error
    }
  }, [clearSession, token])

  useEffect(() => {
    if (!token || !checking) return
    const abort = new AbortController()
    api<User>('/session', { signal: abort.signal }).then(setUser).catch(error => {
      if (!abort.signal.aborted) {
        clearSession()
        setLoginError(errorMessage(error))
      }
    }).finally(() => { if (!abort.signal.aborted) setChecking(false) })
    return () => abort.abort()
  }, [api, checking, clearSession, token])

  async function signIn(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()
    setSubmitting(true)
    setLoginError('')
    const values = new FormData(event.currentTarget)
    try {
      const signed = await request<Session>('/session', {
        method: 'POST', body: { username: values.get('username'), password: values.get('password') },
      })
      sessionStorage.setItem(SESSION_KEY, signed.token)
      setToken(signed.token)
      setUser(signed.user)
      navigate('/overview')
    } catch (error) {
      setLoginError(errorMessage(error))
    } finally {
      setSubmitting(false)
    }
  }

  async function signOut() {
    try {
      await api('/session', { method: 'DELETE' })
    } catch (error) {
      if (!(error instanceof ApiError && error.status === 401)) {
        setLoginError('Signed out on this device. The server session could not be revoked.')
      }
    } finally {
      clearSession()
    }
  }

  if (checking) return <SignInLayout><Loading label="Checking your session" /></SignInLayout>
  if (!user) return <SignInLayout>
    <h1>Sign in to Stratum</h1><p className="login-description">Enter your username and password to access your workspace.</p>
    <form className="form-stack" onSubmit={signIn}>
      {loginError && <Notice>{loginError}</Notice>}
      <label>Username<input name="username" autoComplete="username" required maxLength={64} /></label>
      <PasswordInput label="Password" name="password" autoComplete="current-password" required maxLength={256} />
      <Button type="submit" variant="primary" disabled={submitting}>{submitting ? 'Signing in…' : 'Sign in'}</Button>
    </form>
  </SignInLayout>

  const engineer = isEngineer(user.role)
  const permitted = navItems.filter(item => (
    (item.path !== '/sql' || user.role !== 'viewer') &&
    (item.path !== '/maintenance' && item.path !== '/infrastructure' || engineer) &&
    (item.path !== '/users' || user.role === 'admin')
  ))
  const active = permitted.find(item => path === item.path || path.startsWith(item.path + '/'))
  const parts = path.split('/').filter(Boolean)
  let view
  if (!active) view = <Empty title="Page unavailable" action={<Button asChild><a href={href('/overview')}>Open overview</a></Button>} />
  else if (parts[0] === 'datasets' && parts.length === 3) view = <DatasetPageView schema={decodeSegment(parts[1])}
    table={decodeSegment(parts[2])} params={params} role={user.role} />
  else switch (active.path) {
    case '/overview': view = <Overview user={user} />; break
    case '/datasets': view = <Datasets params={params} />; break
    case '/sql': view = <SqlWorkspace queryId={params.get('query')} />; break
    case '/quality': view = <Quality />; break
    case '/lineage': view = <Lineage />; break
    case '/pipelines': view = <Pipelines user={user} params={params} />; break
    case '/maintenance': view = <Maintenance user={user} params={params} />; break
    case '/infrastructure': view = <Infrastructure />; break
    case '/users': view = <UserManagement user={user} />; break
  }

  return <ApiContext.Provider value={api}>
    <WorkspaceShell items={permitted} active={active} user={user} onSignOut={() => void signOut()}>{view}</WorkspaceShell>
  </ApiContext.Provider>
}
