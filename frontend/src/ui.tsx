import * as Dialog from '@radix-ui/react-dialog'
import { Slot } from '@radix-ui/react-slot'
import { cva, type VariantProps } from 'class-variance-authority'
import { AlertCircle, Inbox, LoaderCircle, RefreshCw, X, type LucideIcon } from 'lucide-react'
import { type ComponentProps, type ReactNode } from 'react'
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

export function PageHeader({ title, description, action, children }: {
  title: string; description?: string; action?: ReactNode; children?: ReactNode
}) {
  return <header className="page-heading">
    <div className="page-heading-copy">{children}<h1>{title}</h1>{description && <p>{description}</p>}</div>
    {action && <div className="page-actions">{action}</div>}
  </header>
}

export function Panel({ title, action, description, children, className = '' }: {
  title?: string; action?: ReactNode; description?: string; children: ReactNode; className?: string
}) {
  return <section className={`panel ${className}`}>
    {(title || action) && <header className="panel-heading">
      <div>{title && <h2>{title}</h2>}{description && <p>{description}</p>}</div>{action}
    </header>}
    {children}
  </section>
}

export function Loading({ label = 'Loading', small = false }: { label?: string; small?: boolean }) {
  return <div role="status" className={small ? 'inline-loading' : 'loading-state'}>
    <LoaderCircle className="animate-spin" size={small ? 14 : 20} /> <span>{label}</span>
  </div>
}

export function Empty({ title, detail, icon: Icon = Inbox, action }: {
  title: string; detail?: string; icon?: LucideIcon; action?: ReactNode
}) {
  return <div className="empty-state"><span className="state-icon"><Icon size={21} /></span>
    <strong>{title}</strong>{detail && <p>{detail}</p>}{action}
  </div>
}

export function Notice({ children, retry, variant = 'error' }: {
  children: ReactNode; retry?: () => void; variant?: 'error' | 'success' | 'information'
}) {
  return <div className={`notice notice-${variant}`} role={variant === 'error' ? 'alert' : 'status'}>
    <AlertCircle size={17} aria-hidden="true" /><div>{children}</div>
    {retry && <Button size="small" onClick={retry}>Retry</Button>}
  </div>
}

export function Refresh({ onClick, loading = false }: { onClick: () => void; loading?: boolean }) {
  return <Button onClick={onClick} disabled={loading}><RefreshCw size={15} className={loading ? 'animate-spin' : ''} />Refresh</Button>
}

export function Status({ value }: { value: string | null }) {
  const text = (value || 'Pending').replaceAll('_', ' ').toLowerCase()
  const tone = ['healthy', 'online', 'up', 'ok', 'alive', 'success', 'finished', 'passed', 'available', 'clear'].includes(text) ? 'positive'
    : ['failed', 'blocked', 'unhealthy', 'offline', 'down', 'unavailable', 'error', 'dead', 'upstream failed'].includes(text) ? 'negative'
      : ['running', 'active', 'queued', 'retrying', 'up for retry', 'scheduled', 'degraded'].includes(text) ? 'warning' : 'neutral'
  return <span className={`status status-${tone}`}><span className="status-dot" />{text}</span>
}

export function Layer({ layer }: { layer: string }) {
  const tone = ['bronze', 'silver', 'gold'].includes(layer.toLowerCase()) ? layer.toLowerCase() : 'other'
  return <span className={`layer layer-${tone}`}>{layer}</span>
}

export function Metric({ label, value, icon: Icon }: { label: string; value: ReactNode; icon: LucideIcon }) {
  return <article className="metric"><div className="metric-label"><span>{label}</span><Icon size={16} /></div>
    <div className="metric-value">{value}</div>
  </article>
}

export function RecordsTable({ columns, rows, caption }: { columns: string[]; rows: unknown[][]; caption: string }) {
  if (!rows.length) return <Empty title="No rows returned" />
  return <div className="table-scroll dataset-preview" tabIndex={0} aria-label={caption}>
    <table><caption className="sr-only">{caption}</caption><thead><tr>
      {columns.map((column, index) => <th key={`${column}-${index}`} scope="col">{column}</th>)}
    </tr></thead><tbody>
      {rows.map((row, index) => <tr key={index}>{columns.map((column, position) => {
        const value = row[position]
        return <td key={`${column}-${position}`} className={value == null ? 'text-dim' : ''}>
          <span className="cell-content" title={displayCell(value)}>{displayCell(value)}</span>
        </td>
      })}</tr>)}
    </tbody></table>
  </div>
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
