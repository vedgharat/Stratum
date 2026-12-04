import * as Dialog from '@radix-ui/react-dialog'
import { ChevronRight, Layers3, LogOut, Menu, X, type LucideIcon } from 'lucide-react'
import { useEffect, useState, type ReactNode } from 'react'
import { roleLabels } from './format'
import { href } from './navigation'
import type { User } from './types'
import { Button, IconTile, type IconTone } from './ui'

export interface NavigationItem {
  path: string
  label: string
  icon: LucideIcon
  tone: IconTone
  group: 'Workspace' | 'Operations' | 'Administration'
}

export function Brand() {
  return <div className="brand">
    <span className="brand-mark" aria-hidden="true"><i /><i /><i /></span>
    <span>Stratum</span>
  </div>
}

function WorkspaceNavigation({ items, active, user, onNavigate, onSignOut }: {
  items: NavigationItem[]; active?: NavigationItem; user: User; onNavigate?: () => void; onSignOut: () => void
}) {
  const groups = [...new Set(items.map(item => item.group))]

  return <>
    <div className="sidebar-head">
      <a className="brand-link" href={href('/overview')} onClick={onNavigate}><Brand /></a>
      {onNavigate && <Dialog.Close asChild>
        <Button variant="ghost" size="icon" aria-label="Close navigation"><X size={18} /></Button>
      </Dialog.Close>}
    </div>
    <nav className="workspace-navigation" aria-label="Workspace">
      {groups.map(group => <div className="nav-group" key={group}>
        <p className="nav-group-label">{group}</p>
        <ul>{items.filter(item => item.group === group).map(({ path, label, icon, tone }) =>
          <li key={path}><a href={href(path)} aria-current={active?.path === path ? 'page' : undefined} onClick={onNavigate}>
            <IconTile className="nav-icon" icon={icon} tone={tone} size={17} /><span>{label}</span>
          </a></li>)}</ul>
      </div>)}
    </nav>
    <div className="sidebar-foot">
      <span className="initial" aria-hidden="true">{user.username.slice(0, 1).toUpperCase()}</span>
      <div className="account"><strong title={user.username}>{user.username}</strong><small>{roleLabels[user.role]}</small></div>
      <Button variant="ghost" size="icon" aria-label="Sign out" title="Sign out" onClick={onSignOut}>
        <LogOut size={16} aria-hidden="true" />
      </Button>
    </div>
  </>
}

export function WorkspaceShell({ items, active, user, onSignOut, children }: {
  items: NavigationItem[]; active?: NavigationItem; user: User; onSignOut: () => void; children: ReactNode
}) {
  const [menuOpen, setMenuOpen] = useState(false)

  useEffect(() => {
    if (!menuOpen) return
    const desktop = window.matchMedia('(min-width: 761px)')
    function closeOnDesktop(event: MediaQueryListEvent) {
      if (event.matches) setMenuOpen(false)
    }
    desktop.addEventListener('change', closeOnDesktop)
    return () => desktop.removeEventListener('change', closeOnDesktop)
  }, [menuOpen])

  const navigation = { items, active, user, onSignOut }
  return <Dialog.Root open={menuOpen} onOpenChange={setMenuOpen}>
    <div className="app-shell">
      <a className="skip-link" href="#main-content" onClick={event => {
        event.preventDefault()
        document.getElementById('main-content')?.focus()
      }}>Skip to content</a>
      <aside className="sidebar"><WorkspaceNavigation {...navigation} /></aside>
      <section className="workspace">
        <header className="topbar">
          <div className="topbar-inner">
            <Dialog.Trigger asChild>
              <Button variant="ghost" size="icon" className="mobile-toggle" aria-label="Open navigation">
                <Menu size={19} aria-hidden="true" />
              </Button>
            </Dialog.Trigger>
            <nav className="breadcrumbs" aria-label="Breadcrumb">
              <a href={href('/overview')} className="breadcrumb-home"><Layers3 size={16} aria-hidden="true" />Lakehouse</a>
              <ChevronRight size={13} aria-hidden="true" />
              <span aria-current="page">{active?.label ?? 'Workspace'}</span>
            </nav>
          </div>
        </header>
        <main id="main-content" tabIndex={-1} className="page-content" key={active?.path}>{children}</main>
      </section>
    </div>
    <Dialog.Portal>
      <Dialog.Overlay className="modal-overlay" />
      <Dialog.Content className="sidebar mobile-sidebar" aria-describedby={undefined}>
        <Dialog.Title className="sr-only">Workspace navigation</Dialog.Title>
        <WorkspaceNavigation {...navigation} onNavigate={() => setMenuOpen(false)} />
      </Dialog.Content>
    </Dialog.Portal>
  </Dialog.Root>
}

export function SignInLayout({ children }: { children: ReactNode }) {
  return <main className="login-layout">
    <div className="login-main">
      <header className="login-brand"><Brand /></header>
      <section className="login-card">{children}</section>
    </div>
    <div className="login-art" aria-hidden="true">
      <div className="warehouse-mark">
        <div /><div /><div />
      </div>
    </div>
  </main>
}
