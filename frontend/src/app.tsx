import { Activity, Boxes, Database, GitBranch, HardDrive, LayoutDashboard, LogOut, Menu, ShieldCheck, Terminal, Users, Wrench } from 'lucide-react'
import { useCallback, useEffect, useState, type FormEvent } from 'react'
import { ApiContext, ApiError, errorMessage, request, type RequestApi } from './api'
import { isEngineer, roleLabels } from './format'
import { decodeSegment, href, navigate, useLocation } from './navigation'
import { DatasetPageView, Datasets } from './pages/datasets'
import Lineage from './pages/lineage'
import { Infrastructure, Maintenance, Pipelines, UserManagement } from './pages/operations'
import Overview from './pages/overview'
import Quality from './pages/quality'
import SqlWorkspace from './pages/sql'
import type { Session, User } from './types'
import { Button, Empty, Loading, Notice } from './ui'

const SESSION_KEY = 'stratum-session'
const navItems = [
  { path: '/overview', label: 'Overview', icon: LayoutDashboard },
  { path: '/datasets', label: 'Data explorer', icon: Database },
  { path: '/sql', label: 'SQL workspace', icon: Terminal },
  { path: '/pipelines', label: 'Pipelines', icon: Activity },
  { path: '/quality', label: 'Data quality', icon: ShieldCheck },
  { path: '/lineage', label: 'Lineage', icon: GitBranch },
  { path: '/maintenance', label: 'Maintenance', icon: Wrench },
  { path: '/infrastructure', label: 'Infrastructure', icon: HardDrive },
  { path: '/users', label: 'Users', icon: Users },
]

function Brand() {
  return <div className="brand"><span className="brand-mark"><Boxes size={22} /></span><strong>Stratum</strong></div>
}

export function App() {
  const [token, setToken] = useState(() => sessionStorage.getItem(SESSION_KEY) ?? '')
  const [user, setUser] = useState<User | null>(null)
  const [checking, setChecking] = useState(Boolean(token))
  const [loginError, setLoginError] = useState('')
  const [submitting, setSubmitting] = useState(false)
  const [menuOpen, setMenuOpen] = useState(false)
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

  if (checking) return <main className="login-layout"><Loading label="Checking your session" /></main>
  if (!user) return <main className="login-layout">
    <section className="login-card"><Brand /><h1>Sign in</h1><p>Access your lakehouse workspace.</p>
      <form className="form-stack" onSubmit={signIn}>
        {loginError && <Notice>{loginError}</Notice>}
        <label>Username<input name="username" autoComplete="username" required maxLength={64} /></label>
        <label>Password<input name="password" autoComplete="current-password" type="password" required maxLength={256} /></label>
        <Button type="submit" variant="primary" disabled={submitting}>{submitting ? 'Signing in…' : 'Sign in'}</Button>
      </form>
    </section>
  </main>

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
    <div className="app-shell">
      <aside className={'sidebar' + (menuOpen ? ' sidebar-open' : '')}>
        <a className="brand-link" href={href('/overview')} onClick={() => setMenuOpen(false)}><Brand /></a>
        <nav aria-label="Workspace">{permitted.map(({ path: route, label, icon: Icon }) =>
          <a href={href(route)} key={route} aria-current={active?.path === route ? 'page' : undefined}
            onClick={() => setMenuOpen(false)}><Icon size={18} />{label}</a>)}</nav>
        <div className="sidebar-foot"><span className="initial">{user.username.slice(0, 1).toUpperCase()}</span>
          <div><strong>{user.username}</strong><small>{roleLabels[user.role]}</small></div>
          <Button variant="ghost" size="icon" aria-label="Sign out" onClick={() => void signOut()}><LogOut size={17} /></Button>
        </div>
      </aside>
      {menuOpen && <button className="mobile-shade" onClick={() => setMenuOpen(false)} aria-label="Close navigation" />}
      <main className="workspace">
        <div className="topbar">
          <Button variant="ghost" size="icon" className="mobile-toggle" aria-label="Open navigation"
            onClick={() => setMenuOpen(!menuOpen)}><Menu size={20} /></Button>
          <span>Lakehouse</span><span className="breadcrumbs-slash">/</span><strong>{active?.label || 'Workspace'}</strong>
        </div>
        <div className="page-content" key={active?.path}>{view}</div>
      </main>
    </div>
  </ApiContext.Provider>
}
