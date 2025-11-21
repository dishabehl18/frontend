import {useEffect, useMemo, useRef, useState} from 'react'
import {ResponsiveContainer, LineChart, Line, XAxis, YAxis, Tooltip, CartesianGrid} from 'recharts'

const API_URL = process.env.NEXT_PUBLIC_API_URL || 'http://localhost:8000'

export default function Home() {
  const [logs, setLogs] = useState([])
  const [alerts, setAlerts] = useState([])
  const [error, setError] = useState('')
  const [metrics, setMetrics] = useState({buckets: []})
  const [q, setQ] = useState('')
  const [level, setLevel] = useState('')
  const [source, setSource] = useState('')
  const esRef = useRef(null)

  const fetchData = async () => {
    try {
      setError('')
      const params = new URLSearchParams()
      if (q) params.set('q', q)
      if (level) params.set('level', level)
      if (source) params.set('source', source)
      params.set('since_minutes', '60')
      params.set('limit', '200')
      const res = await fetch(`${API_URL}/logs?${params.toString()}`)
      if (!res.ok) throw new Error(`API /logs ${res.status}`)
      const data = await res.json()
      setLogs(data.items || [])
      const ares = await fetch(`${API_URL}/alerts?limit=50`)
      if (!ares.ok) throw new Error(`API /alerts ${ares.status}`)
      const adata = await ares.json()
      setAlerts(adata.items || [])
      const mres = await fetch(`${API_URL}/metrics?minutes=60`)
      if (!mres.ok) throw new Error(`API /metrics ${mres.status}`)
      const mdata = await mres.json()
      setMetrics(mdata)
    } catch (e) {
      setError('Failed to reach API. Ensure backend is running at ' + API_URL)
    }
  }

  useEffect(() => { fetchData() }, [])

  useEffect(() => {
    if (esRef.current) esRef.current.close()
    const es = new EventSource(`${API_URL}/live`)
    es.onmessage = (evt) => {
      try {
        const ev = JSON.parse(evt.data)
        if (ev.type === 'log') {
          setLogs(prev => [ev.payload, ...prev].slice(0, 300))
        }
        if (ev.type === 'alert') {
          setAlerts(prev => [ev.payload, ...prev].slice(0, 100))
        }
      } catch {}
    }
    es.onerror = () => { /* ignore */ }
    esRef.current = es
    return () => es.close()
  }, [])

  return (
    <main style={{fontFamily:'Inter, system-ui', padding:'20px', maxWidth:1200, margin:'0 auto'}}>
      <h1 style={{fontSize:28, fontWeight:700}}>Cloud Log Monitoring Dashboard (Free-Tier MVP)</h1>
      {error && (
        <div style={{marginTop:12, padding:10, background:'#ffe6e6', border:'1px solid #ffcccc', borderRadius:8, color:'#a00'}}>
          {error}
        </div>
      )}

      <section style={{display:'grid', gridTemplateColumns:'1fr 1fr', gap:16, marginTop:16}}>
        <div style={{border:'1px solid #ddd', borderRadius:8, padding:12, height:260}}>
          <h2 style={{marginTop:0}}>Error Rate (%)</h2>
          <ResponsiveContainer width="100%" height={200}>
            <LineChart data={(metrics.buckets||[]).map(b=>({x:b.t, y:Math.round(b.error_rate*1000)/10}))}>
              <CartesianGrid strokeDasharray="3 3" />
              <XAxis dataKey="x" tick={{fontSize:10}}/>
              <YAxis domain={[0, 100]} tickFormatter={(v)=>`${v}%`} width={40}/>
              <Tooltip formatter={(v)=>`${v}%`}/>
              <Line type="monotone" dataKey="y" stroke="#e11d48" dot={false} strokeWidth={2} />
            </LineChart>
          </ResponsiveContainer>
        </div>
        <div style={{border:'1px solid #ddd', borderRadius:8, padding:12, height:260}}>
          <h2 style={{marginTop:0}}>Latency p95 (ms)</h2>
          <ResponsiveContainer width="100%" height={200}>
            <LineChart data={(metrics.buckets||[]).map(b=>({x:b.t, y:Math.round(b.p95_ms)}))}>
              <CartesianGrid strokeDasharray="3 3" />
              <XAxis dataKey="x" tick={{fontSize:10}}/>
              <YAxis width={40}/>
              <Tooltip/>
              <Line type="monotone" dataKey="y" stroke="#2563eb" dot={false} strokeWidth={2} />
            </LineChart>
          </ResponsiveContainer>
        </div>
      </section>
      <div style={{display:'flex', gap:16, marginTop:12}}>
        <input placeholder="Search text" value={q} onChange={e=>setQ(e.target.value)} style={{padding:8, flex:1}}/>
        <input placeholder="Level (INFO/WARN/ERROR)" value={level} onChange={e=>setLevel(e.target.value)} style={{padding:8}}/>
        <input placeholder="Source" value={source} onChange={e=>setSource(e.target.value)} style={{padding:8}}/>
        <button onClick={fetchData} style={{padding:'8px 12px'}}>Apply</button>
      </div>

      <section style={{display:'grid', gridTemplateColumns:'1fr 1fr', gap:16, marginTop:16}}>
        <div style={{border:'1px solid #ddd', borderRadius:8, padding:12, maxHeight:500, overflow:'auto'}}>
          <h2 style={{marginTop:0}}>Live Logs</h2>
          {logs.map((l, idx) => (
            <div key={idx} style={{borderBottom:'1px solid #eee', padding:'8px 0'}}>
              <div style={{display:'flex', gap:8, fontSize:12, color:'#666'}}>
                <span>{new Date(l.timestamp).toLocaleString()}</span>
                <span>[{l.level}]</span>
                <span>{l.source}</span>
              </div>
              <div style={{whiteSpace:'pre-wrap'}}>{l.message}</div>
            </div>
          ))}
        </div>

        <div style={{border:'1px solid #ddd', borderRadius:8, padding:12, maxHeight:500, overflow:'auto'}}>
          <h2 style={{marginTop:0}}>Alerts</h2>
          {alerts.map((a, idx) => (
            <div key={idx} style={{borderBottom:'1px solid #eee', padding:'8px 0'}}>
              <div style={{display:'flex', gap:8, fontSize:12, color:'#666'}}>
                <span>#{a.id}</span>
                <span>{a.rule_id}</span>
                <span>sev: {a.severity}</span>
                <span>status: {a.status}</span>
                <span>last: {new Date(a.last_seen).toLocaleString()}</span>
              </div>
              <pre style={{margin:0, fontSize:12}}>{JSON.stringify(a.evidence, null, 2)}</pre>
              {a.status !== 'ack' && (
                <button onClick={async()=>{
                  await fetch(`${API_URL}/alerts/${a.id}/ack`, {method:'POST'})
                  fetchData()
                }} style={{marginTop:6}}>Acknowledge</button>
              )}
            </div>
          ))}
        </div>
      </section>

      <section style={{border:'1px solid #ddd', borderRadius:8, padding:12, marginTop:16}}>
        <h2 style={{marginTop:0}}>Import Excel</h2>
        <form onSubmit={async(e)=>{
          e.preventDefault()
          const f = e.target.file.files[0]
          if (!f) return
          const fd = new FormData()
          fd.append('file', f)
          await fetch(`${API_URL}/import/excel`, {method:'POST', body: fd})
          fetchData()
        }}>
          <input type="file" name="file" accept=".xlsx,.xls" />
          <button type="submit" style={{marginLeft:8}}>Upload</button>
        </form>
      </section>
    </main>
  )
}
