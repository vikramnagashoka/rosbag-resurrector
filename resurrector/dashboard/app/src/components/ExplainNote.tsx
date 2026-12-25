import type { CSSProperties } from 'react'
import type { ExplainResult } from '../api'

// Under an explanation's badge: why the AI narrative is missing although it's
// set up, and, when it's there, that the evidence left this machine for it.
export function ExplainNote({ result, className, style }: {
  result: ExplainResult
  className?: string
  style?: CSSProperties
}) {
  const text = [
    result.source === 'llm' && 'Written by a Claude model from the evidence below, sent to Anthropic’s API.',
    result.note,
    result.source !== 'llm' && result.note && 'This is the rule-based summary.',
  ].filter(Boolean).join(' ')
  return text ? <div className={className} style={style}>{text}</div> : null
}
