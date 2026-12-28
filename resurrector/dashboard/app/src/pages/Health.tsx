import { useParams, Link } from 'react-router-dom'
import HealthBadge from '../components/HealthBadge'
import PageProblem from '../components/PageProblem'
import { api, bagLabel } from '../api'
import { count, fmtSec, issueWindow } from '../lib/format'
import { recordedText } from '../lib/frameSearch'
import { useBagNow } from '../lib/useBagNow'
import { isAnswer, useLoad } from '../lib/useLoad'
import { useTitle } from '../lib/useTitle'

const severityColors: Record<string, string> = {
  info: '#8b949e',
  warning: '#d29922',
  error: '#f85149',
  critical: '#da3633',
}

function plotLink(id: string, topic: string, [start, end]: [number, number]): string {
  return `/classic/bag/${id}?${new URLSearchParams({ topic, start: String(start), end: String(end) })}`
}

export default function Health() {
  const { id } = useParams<{ id: string }>()
  const { data, problem, retry, refresh } = useLoad(async () => {
    const bag = await api.getBagAt(id)
    try {
      return { bag, report: await api.getBagHealth(bag.id) }
    } catch (e) {
      if (!isAnswer(e)) throw e
      return { bag, unread: e.message }   // until the file is another one, which the page still looks for
    }
  }, [id])
  useBagNow(data ? [data.bag] : [], refresh)
  useTitle(data && `Health of ${bagLabel(data.bag)}`)

  const why = problem ?? data?.unread
  if (why) return <PageProblem title="No health report" message={why} onRetry={retry} />
  if (!data?.report) return <p style={{ color: '#8b949e' }}>Loading health report...</p>
  const { bag, report } = data

  return (
    <div>
      <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', marginBottom: '24px' }}>
        <div style={{ minWidth: 0, overflowWrap: 'anywhere' }}>
          <Link to={`/classic/bag/${id}`} style={{ color: '#8b949e', fontSize: '13px' }}>Back to Explorer</Link>
          <h1 style={{ fontSize: '24px', fontWeight: 600, marginTop: '4px' }}>Health Report</h1>
          <p style={{ color: '#8b949e', fontSize: '14px', marginTop: '4px' }}>{bagLabel(bag)}</p>
        </div>
        <HealthBadge score={report.score} empty={bag.message_count === 0} size="large" />
      </div>

      {/* Recommendations */}
      {report.recommendations.length > 0 && (
        <div style={{
          background: '#1c1c0e',
          border: '1px solid #d29922',
          borderRadius: '8px',
          padding: '16px',
          marginBottom: '24px',
        }}>
          <h3 style={{ fontSize: '14px', fontWeight: 600, marginBottom: '8px', color: '#d29922' }}>Recommendations</h3>
          <ul style={{ paddingLeft: '20px', color: '#e1e4e8', fontSize: '14px', overflowWrap: 'anywhere' }}>
            {report.recommendations.map((rec, i) => (
              <li key={i} style={{ marginBottom: '4px' }}>{rec}</li>
            ))}
          </ul>
        </div>
      )}

      {/* Per-topic scores */}
      <div style={{ marginBottom: '24px' }}>
        <h3 style={{ fontSize: '16px', fontWeight: 600, marginBottom: '12px' }}>Per-Topic Scores</h3>
        <div style={{ display: 'grid', gridTemplateColumns: 'repeat(auto-fill, minmax(min(250px, 100%), 1fr))', gap: '12px' }}>
          {Object.entries(report.topic_scores).sort(([, a], [, b]) => a.score - b.score).map(([topic, ts]) => (
            <div key={topic} style={{
              background: '#161b22',
              border: '1px solid #30363d',
              borderRadius: '8px',
              padding: '12px',
            }}>
              <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', gap: '8px' }}>
                <span style={{ color: '#58a6ff', fontSize: '13px', fontWeight: 500, minWidth: 0, overflowWrap: 'anywhere' }}>{topic}</span>
                <HealthBadge score={ts.score} empty={ts.empty} size="small" />
              </div>
              {ts.issue_count > 0 && (
                <div style={{ color: '#8b949e', fontSize: '12px', marginTop: '4px' }}>
                  {count(ts.issue_count, 'issue')}
                </div>
              )}
            </div>
          ))}
        </div>
      </div>

      {/* Issues table */}
      {report.issues.length > 0 && (
        <div>
          <h3 style={{ fontSize: '16px', fontWeight: 600, marginBottom: '12px' }}>Issues ({report.issues.length})</h3>
          <div style={{ overflowX: 'auto', background: '#161b22', borderRadius: '8px' }}>
          <table style={{ width: '100%', borderCollapse: 'collapse' }}>
            <thead>
              <tr style={{ borderBottom: '1px solid #30363d' }}>
                <th style={{ padding: '10px 12px', textAlign: 'left', color: '#8b949e', fontSize: '13px' }}>Severity</th>
                <th style={{ padding: '10px 12px', textAlign: 'left', color: '#8b949e', fontSize: '13px' }}>Topic</th>
                <th style={{ padding: '10px 12px', textAlign: 'left', color: '#8b949e', fontSize: '13px' }}>Check</th>
                <th style={{ padding: '10px 12px', textAlign: 'left', color: '#8b949e', fontSize: '13px' }}>Message</th>
                <th style={{ padding: '10px 12px', textAlign: 'right', color: '#8b949e', fontSize: '13px', whiteSpace: 'nowrap' }}>Time into the bag</th>
              </tr>
            </thead>
            <tbody>
              {report.issues.map((issue, i) => (
                <tr key={i} style={{ borderBottom: '1px solid #21262d' }}>
                  <td style={{ padding: '8px 12px' }}>
                    <span style={{
                      color: severityColors[issue.severity] || '#8b949e',
                      fontWeight: 600,
                      fontSize: '12px',
                      textTransform: 'uppercase',
                    }}>
                      {issue.severity}
                    </span>
                  </td>
                  <td style={{ padding: '8px 12px', color: '#58a6ff', fontSize: '13px', minWidth: '110px', overflowWrap: 'anywhere' }}>{issue.topic || '-'}</td>
                  <td style={{ padding: '8px 12px', color: '#8b949e', fontSize: '13px' }}>{issue.check}</td>
                  <td style={{ padding: '8px 12px', fontSize: '13px' }}>{issue.message}</td>
                  <td style={{ padding: '8px 12px', textAlign: 'right', color: '#8b949e', fontSize: '13px' }}>
                    <span title={issue.start_time != null ? recordedText(issue.start_time) : undefined}>
                      {issue.start_sec == null ? '-' : !issue.topic ? fmtSec(issue.start_sec) : (
                        <Link title={`Plot ${issue.topic} around this time`} to={plotLink(id!, issue.topic, issueWindow(issue))} style={{ color: '#58a6ff' }}>
                          {fmtSec(issue.start_sec)}
                        </Link>
                      )}
                    </span>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
          </div>
        </div>
      )}

      {report.issues.length === 0 && (
        <div style={{
          background: '#0d2818',
          border: '1px solid #238636',
          borderRadius: '8px',
          padding: '24px',
          textAlign: 'center',
          color: '#3fb950',
          fontSize: '16px',
        }}>
          All checks passed. No issues detected.
        </div>
      )}
    </div>
  )
}
