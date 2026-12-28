import { Component } from 'react'
import type { ReactNode } from 'react'

type Props = { children: ReactNode }
type State = { failed: boolean }

export default class ErrorBoundary
  extends Component<Props, State> {

  state: State = { failed: false }

  static getDerivedStateFromError(): State {
    return { failed: true }
  }

  render() {
    if (this.state.failed) {
      return (
        <div className="tm-center">
          <section className="tm-card">
            <h1>Something went wrong</h1>
            <p>The workspace could not be displayed.</p>
            <button
              className="tm-button"
              onClick={() => window.location.reload()}
            >
              Reload application
            </button>
          </section>
        </div>
      )
    }

    return this.props.children
  }
}
