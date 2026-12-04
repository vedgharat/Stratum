import * as Dialog from '@radix-ui/react-dialog'
import { Slot } from '@radix-ui/react-slot'
import { cva, type VariantProps } from 'class-variance-authority'
import { AlertCircle, CheckCircle2, Eye, EyeOff, Inbox, Info, LoaderCircle, RefreshCw, Search, X, type LucideIcon } from 'lucide-react'
import { useId, useState, type ComponentProps, type ReactNode } from 'react'
import { displayCell } from './format'

const buttonVariants = cva('button', {
  variants: {
    variant: { primary: 'button-primary', outline: 'button-outline', ghost: 'button-ghost', danger: 'button-danger' },
    size: { normal: '', small: 'button-small', icon: 'button-icon' },
  },
  defaultVariants: { variant: 'outline', size: 'normal' },
})

interface ButtonProps extends ComponentProps<'button'>, VariantProps<typeof buttonVariants> { asChild?: boolean }

export function Button({ asChild, variant, size, className, type = 'button', ...props }: ButtonProps) {
  const Comp = asChild ? Slot : 'button'
  return <Comp className={buttonVariants({ variant, size, className })} {...(!asChild && { type })} {...props} />
}

export function SearchInput({ label, compact, ...props }: Omit<ComponentProps<'input'>, 'type' | 'className'> & {
  label: string; compact?: boolean
}) {
  return <label className={compact ? 'search-input compact-search' : 'search-input'}>
    <Search size={16} aria-hidden="true" /><span className="sr-only">{label}</span>
    <input type="search" {...props} />
  </label>
}

export function PasswordInput({ label, ...props }: Omit<ComponentProps<'input'>, 'id' | 'type'> & { label: string }) {
  const id = useId()
  const [visible, setVisible] = useState(false)
  const Icon = visible ? EyeOff : Eye
  return <div className="password-field">
    <label htmlFor={id}>{label}</label>
    <div className="password-input">
      <input id={id} type={visible ? 'text' : 'password'} {...props} />
      <Button variant="ghost" size="icon" aria-label={visible ? 'Hide password' : 'Show password'}
        aria-controls={id} onClick={() => setVisible(value => !value)}><Icon size={17} aria-hidden="true" /></Button>
    </div>
  </div>
}

export function PageHeader({ title, description, action, children }: {
  title: string; description?: string; action?: ReactNode; children?: ReactNode
}) {
  return <header className="page-heading">
    <div className="page-heading-copy">{children}<h1>{title}</h1>{description && <p>{description}</p>}</div>
    {action && <div className="page-actions">{action}</div>}
  </header>
}

export function Panel({ title, icon: Icon, action, description, children, className = '' }: {
  title?: string; icon?: LucideIcon; action?: ReactNode; description?: string; children: ReactNode; className?: string
}) {
  return <section className={`panel ${className}`}>
    {(title || action) && <header className="panel-heading">
      <div>{title && <h2>{Icon && <Icon size={17} aria-hidden="true" />}{title}</h2>}
        {description && <p>{description}</p>}</div>{action}
    </header>}
    {children}
  </section>
}

export function Loading({ label = 'Loading', small = false }: { label?: string; small?: boolean }) {
  return <div role="status" className={small ? 'inline-loading' : 'loading-state'}>
    <LoaderCircle className="spinner" size={small ? 14 : 20} aria-hidden="true" /> <span>{label}</span>
  </div>
}

export function Empty({ title, detail, icon: Icon = Inbox, action }: {
  title: string; detail?: string; icon?: LucideIcon; action?: ReactNode
}) {
  return <div className="empty-state"><span className="state-icon"><Icon size={22} aria-hidden="true" /></span>
    <strong>{title}</strong>{detail && <p>{detail}</p>}{action}
  </div>
}

export function Notice({ children, retry, variant = 'error' }: {
  children: ReactNode; retry?: () => void; variant?: 'error' | 'success' | 'information'
}) {
  const Icon = { error: AlertCircle, success: CheckCircle2, information: Info }[variant]
  return <div className={`notice notice-${variant}`} role={variant === 'error' ? 'alert' : 'status'}>
    <Icon size={17} aria-hidden="true" /><div>{children}</div>
    {retry && <Button size="small" onClick={retry}>Retry</Button>}
  </div>
}

export function Refresh({ onClick, loading = false }: { onClick: () => void; loading?: boolean }) {
  return <Button onClick={onClick} disabled={loading} aria-busy={loading}>
    <RefreshCw size={15} aria-hidden="true" className={loading ? 'spinner' : ''} />Refresh
  </Button>
}

export function Status({ value }: { value: string | null }) {
  const text = (value || 'Pending').replaceAll('_', ' ').toLowerCase()
  const tone = ['healthy', 'online', 'up', 'ok', 'alive', 'success', 'finished', 'passed', 'available', 'clear'].includes(text) ? 'positive'
    : ['failed', 'blocked', 'unhealthy', 'offline', 'down', 'unavailable', 'error', 'dead', 'upstream failed'].includes(text) ? 'negative'
      : ['running', 'active', 'queued', 'retrying', 'up for retry', 'scheduled', 'degraded'].includes(text) ? 'warning' : 'neutral'
  return <span className={`status status-${tone}`}><span className="status-dot" aria-hidden="true" />{text}</span>
}

export function Layer({ layer }: { layer: string }) {
  const tone = ['bronze', 'silver', 'gold'].includes(layer.toLowerCase()) ? layer.toLowerCase() : 'other'
  return <span className={`layer layer-${tone}`}>{layer}</span>
}

export type IconTone = 'blue' | 'cyan' | 'violet' | 'teal' | 'green' | 'amber' | 'red'

export function IconTile({ icon: Icon, tone = 'blue', size = 17, className = '' }: {
  icon: LucideIcon; tone?: IconTone; size?: number; className?: string
}) {
  return <span className={`icon-tile ${className}`} data-tone={tone}><Icon size={size} aria-hidden="true" /></span>
}

export function Metric({ label, value, icon, tone }: {
  label: string; value: ReactNode; icon: LucideIcon; tone?: IconTone
}) {
  return <article className="metric">
    <h2 className="metric-label">{label}</h2>
    <div className="metric-value">{value}</div>
    <IconTile className="metric-icon" icon={icon} tone={tone} size={20} />
  </article>
}

export function DataTable({ caption, children, className = '', scrollClassName = '' }: {
  caption: string; children: ReactNode; className?: string; scrollClassName?: string
}) {
  return <div className={`table-scroll ${scrollClassName}`} tabIndex={0} role="region" aria-label={caption}>
    <table className={className}><caption className="sr-only">{caption}</caption>{children}</table>
  </div>
}

export function RecordsTable({ columns, rows, caption }: { columns: string[]; rows: unknown[][]; caption: string }) {
  if (!rows.length) return <Empty title="No rows returned" />
  return <DataTable caption={caption} scrollClassName="dataset-preview">
    <thead><tr>
      {columns.map((column, index) => <th key={`${column}-${index}`} scope="col">{column}</th>)}
    </tr></thead><tbody>
      {rows.map((row, index) => <tr key={index}>{columns.map((column, position) => {
        const value = row[position]
        return <td key={`${column}-${position}`} className={value == null ? 'text-dim' : ''}>
          <span className="cell-content" title={displayCell(value)}>{displayCell(value)}</span>
        </td>
      })}</tr>)}
    </tbody>
  </DataTable>
}

export function Modal({ title, description, open, onOpenChange, children }: {
  title: string; description: string; open: boolean; onOpenChange: (open: boolean) => void; children: ReactNode
}) {
  return <Dialog.Root open={open} onOpenChange={onOpenChange}><Dialog.Portal>
    <Dialog.Overlay className="modal-overlay" />
    <Dialog.Content className="modal-content">
      <header><div><Dialog.Title>{title}</Dialog.Title><Dialog.Description>{description}</Dialog.Description>
      </div><Dialog.Close asChild><Button variant="ghost" size="icon" aria-label="Close dialog"><X size={18} /></Button></Dialog.Close></header>
      {children}
    </Dialog.Content>
  </Dialog.Portal></Dialog.Root>
}
