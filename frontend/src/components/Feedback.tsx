import { LoaderCircle, CircleAlert } from 'lucide-react'
import type { ReactNode } from 'react'

export function Loading({
  message = 'Loading workspace…',
}: {
  message?: string
}) {
  return (
    <div className="tm-loading" role="status">
      <LoaderCircle
        size={22}
        className="animate-spin"
        aria-hidden="true"
      />
      {message}
    </div>
  )
}

export function Alert({
  children,
}: {
  children: ReactNode
}) {
  return (
    <div className="tm-alert" role="alert">
      <CircleAlert size={18} aria-hidden="true" />
      <div>{children}</div>
    </div>
  )
}

export function PageHeading({
  title,
  description,
}: {
  title: string
  description: string
}) {
  return (
    <header className="tm-page-heading">
      <p className="tm-eyebrow">TaskMesh workspace</p>
      <h1>{title}</h1>
      <p>{description}</p>
    </header>
  )
}
