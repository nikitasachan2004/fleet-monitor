import { useCallback, useEffect, useRef, useState } from "react";
import { api } from "./api";
import { nextBackoffMs, type Device, type DeviceEvent, type FailuresData, type Incident, type Rule, type RuleEvaluation, type Stats } from "./types";

type Tab = "overview" | "incidents" | "rules" | "failures";

interface ActivityItem {
  id: string;
  ts: string;
  label: string;
}

export function App() {
  const [tab, setTab] = useState<Tab>("overview");
  const [connState, setConnState] = useState<"connected" | "reconnecting">("connected");
  const [retryInSec, setRetryInSec] = useState<number>(0);

  const [stats, setStats] = useState<Stats>({ events_per_min: 0, open_incidents: 0, queue_depth: 0, failed_jobs: 0, notification_failures: 0 });
  const [devices, setDevices] = useState<Device[]>([]);
  const [events, setEvents] = useState<DeviceEvent[]>([]);
  const [incidents, setIncidents] = useState<Incident[]>([]);
  const [incFilter, setIncFilter] = useState<string>("");
  const [selectedInc, setSelectedInc] = useState<{ incident: Incident; events: DeviceEvent[]; evaluations: RuleEvaluation[] } | null>(null);
  const [rules, setRules] = useState<Rule[]>([]);
  const [failures, setFailures] = useState<FailuresData>({ failed_jobs: [], notifications: [] });
  const [activity, setActivity] = useState<ActivityItem[]>([]);

  const [ruleName, setRuleName] = useState("");
  const [ruleType, setRuleType] = useState<Rule["rule_type"]>("threshold");
  const [ruleSeverity, setRuleSeverity] = useState<Rule["severity"]>("warning");
  const [scopeType, setScopeType] = useState<Rule["scope_type"]>("all");
  const [scopeValue, setScopeValue] = useState("");
  const [field, setField] = useState("temp");
  const [op, setOp] = useState(">");
  const [thresholdVal, setThresholdVal] = useState("80");
  const [consecutive, setConsecutive] = useState("1");
  const [silenceSec, setSilenceSec] = useState("45");
  const [eventTypeMatch, setEventTypeMatch] = useState("fault");
  const [formErr, setFormErr] = useState<string | null>(null);
  const [actionErr, setActionErr] = useState<string | null>(null);

  const lastEventIdRef = useRef<string>("0");
  const incFilterRef = useRef<string>(incFilter);
  const selectedIncIdRef = useRef<number | null>(null);
  const metaTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  incFilterRef.current = incFilter;
  selectedIncIdRef.current = selectedInc?.incident.id ?? null;

  const refreshAll = useCallback(async () => {
    try {
      const [s, d, e, inc, r, f] = await Promise.all([
        api.getStats(),
        api.getDevices(),
        api.getEvents(50),
        api.getIncidents(incFilterRef.current || undefined),
        api.getRules(),
        api.getFailures(),
      ]);
      setStats(s);
      setDevices(d);
      setEvents((prev) => {
        const merged = new Map<number, DeviceEvent>();
        for (const ev of prev) merged.set(ev.id, ev);
        for (const ev of e) merged.set(ev.id, ev);
        return Array.from(merged.values()).sort((a, b) => b.id - a.id).slice(0, 60);
      });
      setIncidents(inc);
      setRules(r);
      setFailures(f);
    } catch {
      // Keep showing last-known data on transient fetch failure.
    }
  }, []);

  useEffect(() => {
    refreshAll();
    const timer = setInterval(refreshAll, 10000);
    return () => clearInterval(timer);
  }, [incFilter, refreshAll]);

  useEffect(() => {
    if (connState !== "reconnecting") return;
    const t = setInterval(() => setRetryInSec((s) => (s > 1 ? s - 1 : 0)), 1000);
    return () => clearInterval(t);
  }, [connState]);

  useEffect(() => {
    let es: EventSource | null = null;
    let retryTimer: ReturnType<typeof setTimeout> | null = null;
    let attempt = 0;
    let disposed = false;

    const pushActivity = (label: string) => {
      setActivity((prev) => [{ id: `${Date.now()}-${Math.random()}`, ts: new Date().toLocaleTimeString(), label }, ...prev].slice(0, 30));
    };

    const connect = () => {
      if (disposed) return;
      const url = lastEventIdRef.current !== "0" ? `/api/v1/stream?last_event_id=${lastEventIdRef.current}` : "/api/v1/stream";
      es = new EventSource(url);

      es.onopen = () => {
        const wasReconnecting = attempt > 0;
        attempt = 0;
        setConnState("connected");
        setRetryInSec(0);
        if (wasReconnecting) {
          refreshAll();
        }
      };

      const scheduleMetaRefresh = () => {
        if (metaTimerRef.current) return;
        metaTimerRef.current = setTimeout(() => {
          metaTimerRef.current = null;
          api.getStats().then(setStats).catch(() => {});
          api.getDevices().then(setDevices).catch(() => {});
        }, 1000);
      };

      es.addEventListener("event.ingested", (msg: MessageEvent) => {
        if (msg.lastEventId) lastEventIdRef.current = msg.lastEventId;
        const ev = JSON.parse(msg.data) as DeviceEvent;
        setEvents((prev) => [ev, ...prev.filter((x) => x.id !== ev.id)].slice(0, 60));
        scheduleMetaRefresh();
      });

      for (const et of ["incident.opened", "incident.updated", "incident.acknowledged", "incident.resolved"]) {
        es.addEventListener(et, (msg: MessageEvent) => {
          if (msg.lastEventId) lastEventIdRef.current = msg.lastEventId;
          const data = JSON.parse(msg.data) as { id: number; device_id: string };
          pushActivity(`${et} #${data.id} (${data.device_id})`);
          api.getIncidents(incFilterRef.current || undefined).then(setIncidents).catch(() => {});
          scheduleMetaRefresh();
          if (selectedIncIdRef.current === data.id) {
            api.getIncidentDetail(data.id).then(setSelectedInc).catch(() => {});
          }
        });
      }

      es.onerror = () => {
        es?.close();
        if (disposed) return;
        const delayMs = nextBackoffMs(attempt++);
        setConnState("reconnecting");
        setRetryInSec(Math.round(delayMs / 1000));
        retryTimer = setTimeout(connect, delayMs);
      };
    };

    connect();
    return () => {
      disposed = true;
      es?.close();
      if (retryTimer) clearTimeout(retryTimer);
      if (metaTimerRef.current) clearTimeout(metaTimerRef.current);
    };
  }, [refreshAll]);

  const openDetail = async (id: number) => {
    try {
      setActionErr(null);
      const detail = await api.getIncidentDetail(id);
      setSelectedInc(detail);
    } catch (err) {
      setActionErr(err instanceof Error ? err.message : "Failed to load incident detail");
    }
  };

  const handleAck = async (id: number) => {
    try {
      setActionErr(null);
      await api.ackIncident(id);
      await refreshAll();
      if (selectedInc?.incident.id === id) await openDetail(id);
    } catch (err) {
      setActionErr(err instanceof Error ? err.message : "Failed to acknowledge incident");
    }
  };

  const handleResolve = async (id: number) => {
    try {
      setActionErr(null);
      await api.resolveIncident(id);
      await refreshAll();
      if (selectedInc?.incident.id === id) await openDetail(id);
    } catch (err) {
      setActionErr(err instanceof Error ? err.message : "Failed to resolve incident");
    }
  };

  const handleCreateRule = async (e: React.FormEvent) => {
    e.preventDefault();
    setFormErr(null);
    try {
      const config =
        ruleType === "threshold"
          ? { field, op, value: Number(thresholdVal), consecutive: Number(consecutive) || 1 }
          : ruleType === "silence"
            ? { silence_seconds: Number(silenceSec) || 45, auto_resolve: true }
            : { event_type: eventTypeMatch };

      await api.createRule({
        name: ruleName || `${ruleType} rule`,
        rule_type: ruleType,
        enabled: true,
        severity: ruleSeverity,
        scope_type: scopeType,
        scope_value: scopeType === "all" ? null : scopeValue,
        config,
      });
      setRuleName("");
      await refreshAll();
    } catch (err) {
      setFormErr(err instanceof Error ? err.message : "Failed to create rule");
    }
  };

  return (
    <div className="shell">
      <header className="topbar">
        <div>
          <h1>Device Operations Platform</h1>
          <span className="sub">Real-time fleet monitoring, rules &amp; incident response</span>
        </div>
        <div className={`conn-pill ${connState}`}>
          {connState === "connected" ? "Live SSE Connected" : `Connection lost - retrying in ${retryInSec}s (Last-Event-ID: ${lastEventIdRef.current})`}
        </div>
      </header>

      {connState === "reconnecting" && (
        <div className="banner-warn">
          Stream disconnected. Showing last-known data; auto-reconnecting with Last-Event-ID={lastEventIdRef.current}.
        </div>
      )}
      {actionErr && <div className="banner-warn">{actionErr}</div>}

      <section className="stats-grid">
        <div className="stat-card"><span>Events / min</span><strong>{stats.events_per_min}</strong></div>
        <div className="stat-card"><span>Open Incidents</span><strong>{stats.open_incidents}</strong></div>
        <div className="stat-card"><span>Queue Depth</span><strong>{stats.queue_depth}</strong></div>
        <div className="stat-card"><span>Failed Jobs</span><strong>{stats.failed_jobs}</strong></div>
        <div className="stat-card"><span>Notif Dead-Letters</span><strong>{stats.notification_failures}</strong></div>
      </section>

      <nav className="tabs">
        {(["overview", "incidents", "rules", "failures"] as Tab[]).map((t) => (
          <button key={t} className={tab === t ? "active" : ""} onClick={() => setTab(t)}>
            {t.toUpperCase()}
          </button>
        ))}
      </nav>

      {tab === "overview" && (
        <div className="grid-2">
          <div className="panel">
            <h2>Devices ({devices.length})</h2>
            <table>
              <thead>
                <tr><th>ID</th><th>Location</th><th>Status</th><th>Seq</th><th>Last Seen</th></tr>
              </thead>
              <tbody>
                {devices.map((d) => (
                  <tr key={d.id}>
                    <td><strong>{d.id}</strong><br /><small>{d.name}</small></td>
                    <td>{d.location}</td>
                    <td><span className={`badge ${d.status}`}>{d.status}</span></td>
                    <td>{d.last_seq}</td>
                    <td>{d.last_seen_at ? new Date(d.last_seen_at).toLocaleTimeString() : "never"}</td>
                  </tr>
                ))}
              </tbody>
            </table>

            <h3 style={{ marginTop: 20 }}>Recent Activity</h3>
            <ul className="activity-list">
              {activity.length === 0 && <li className="muted">Waiting for live incident updates...</li>}
              {activity.map((a) => (
                <li key={a.id}><span>{a.ts}</span> {a.label}</li>
              ))}
            </ul>
          </div>

          <div className="panel">
            <h2>Live Event Feed ({events.length})</h2>
            <div className="feed">
              {events.map((ev) => (
                <div key={`${ev.device_id}-${ev.event_id}`} className="feed-row">
                  <div className="feed-head">
                    <strong>{ev.device_id}</strong>
                    <span className="pill">{ev.type}</span>
                    <span>seq #{ev.seq}</span>
                    <span className="muted">{new Date(ev.occurred_at).toLocaleTimeString()}</span>
                  </div>
                  <code>{JSON.stringify(ev.payload)}</code>
                </div>
              ))}
            </div>
          </div>
        </div>
      )}

      {tab === "incidents" && (
        <div className="grid-2">
          <div className="panel">
            <div className="row-between">
              <h2>Incidents ({incidents.length})</h2>
              <select value={incFilter} onChange={(e) => setIncFilter(e.target.value)}>
                <option value="">All States</option>
                <option value="open">Open</option>
                <option value="acknowledged">Acknowledged</option>
                <option value="resolved">Resolved</option>
              </select>
            </div>
            <table>
              <thead>
                <tr><th>ID</th><th>Device</th><th>Rule</th><th>Severity</th><th>State</th><th>Count</th><th>Actions</th></tr>
              </thead>
              <tbody>
                {incidents.map((inc) => (
                  <tr key={inc.id} onClick={() => openDetail(inc.id)} className="clickable">
                    <td>#{inc.id}</td>
                    <td>{inc.device_id}</td>
                    <td>{inc.rule_name || `Rule ${inc.rule_id}`}</td>
                    <td><span className={`badge ${inc.severity}`}>{inc.severity}</span></td>
                    <td><span className={`badge ${inc.state}`}>{inc.state}</span></td>
                    <td>{inc.occurrence_count}</td>
                    <td onClick={(e) => e.stopPropagation()}>
                      {inc.state === "open" && <button onClick={() => handleAck(inc.id)}>Ack</button>}
                      {inc.state !== "resolved" && <button onClick={() => handleResolve(inc.id)}>Resolve</button>}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>

          <div className="panel">
            <h2>Incident Detail &amp; Why</h2>
            {!selectedInc ? (
              <p className="muted">Select an incident to inspect trigger events and rule evaluations.</p>
            ) : (
              <div>
                <p><strong>#{selectedInc.incident.id}</strong> — {selectedInc.incident.summary}</p>
                <p className="muted">
                  Opened: {new Date(selectedInc.incident.opened_at).toLocaleString()} | Last: {new Date(selectedInc.incident.last_occurred_at).toLocaleString()}
                </p>
                <h3>Why (Rule Evaluations)</h3>
                <ul className="activity-list">
                  {selectedInc.evaluations.map((ev) => (
                    <li key={ev.id}>
                      <strong>{ev.outcome}</strong>: {ev.reason}
                    </li>
                  ))}
                </ul>
                <h3>Linked Events ({selectedInc.events.length})</h3>
                <div className="feed">
                  {selectedInc.events.map((ev) => (
                    <div key={ev.id} className="feed-row">
                      <strong>{ev.type}</strong> seq #{ev.seq} — <code>{JSON.stringify(ev.payload)}</code>
                    </div>
                  ))}
                </div>
              </div>
            )}
          </div>
        </div>
      )}

      {tab === "rules" && (
        <div className="grid-2">
          <div className="panel">
            <h2>Rules ({rules.length})</h2>
            <table>
              <thead>
                <tr><th>Name</th><th>Type</th><th>Scope</th><th>Severity</th><th>Config</th><th>Enabled</th><th></th></tr>
              </thead>
              <tbody>
                {rules.map((r) => (
                  <tr key={r.id}>
                    <td>{r.name}</td>
                    <td>{r.rule_type}</td>
                    <td>{r.scope_type}{r.scope_value ? `:${r.scope_value}` : ""}</td>
                    <td><span className={`badge ${r.severity}`}>{r.severity}</span></td>
                    <td><code>{JSON.stringify(r.config)}</code></td>
                    <td>
                      <button onClick={() => api.updateRule(r.id, { enabled: !r.enabled }).then(refreshAll).catch(() => {})}>
                        {r.enabled ? "Disable" : "Enable"}
                      </button>
                    </td>
                    <td>
                      <button className="danger" onClick={() => api.deleteRule(r.id).then(refreshAll).catch(() => {})}>Delete</button>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>

          <div className="panel">
            <h2>Create Rule</h2>
            <form className="form" onSubmit={handleCreateRule}>
              <label>Name <input value={ruleName} onChange={(e) => setRuleName(e.target.value)} placeholder="High Temp Alert" required /></label>
              <label>Type
                <select value={ruleType} onChange={(e) => setRuleType(e.target.value as Rule["rule_type"])}>
                  <option value="threshold">Threshold</option>
                  <option value="silence">Silence</option>
                  <option value="event_type">Event Type</option>
                </select>
              </label>
              <label>Severity
                <select value={ruleSeverity} onChange={(e) => setRuleSeverity(e.target.value as Rule["severity"])}>
                  <option value="info">Info</option>
                  <option value="warning">Warning</option>
                  <option value="critical">Critical</option>
                </select>
              </label>
              <label>Scope
                <select value={scopeType} onChange={(e) => setScopeType(e.target.value as Rule["scope_type"])}>
                  <option value="all">All Devices</option>
                  <option value="location">Location</option>
                  <option value="device">Single Device</option>
                </select>
              </label>
              {scopeType !== "all" && (
                <label>Scope Value <input value={scopeValue} onChange={(e) => setScopeValue(e.target.value)} placeholder="dc-east or dev-01" required /></label>
              )}
              {ruleType === "threshold" && (
                <>
                  <label>Field <input value={field} onChange={(e) => setField(e.target.value)} /></label>
                  <label>Operator
                    <select value={op} onChange={(e) => setOp(e.target.value)}>
                      <option value=">">&gt;</option><option value=">=">&gt;=</option>
                      <option value="<">&lt;</option><option value="<=">&lt;=</option>
                      <option value="==">==</option>
                    </select>
                  </label>
                  <label>Value <input type="number" value={thresholdVal} onChange={(e) => setThresholdVal(e.target.value)} /></label>
                  <label>Consecutive Events <input type="number" min="1" value={consecutive} onChange={(e) => setConsecutive(e.target.value)} /></label>
                </>
              )}
              {ruleType === "silence" && (
                <label>Silence Seconds <input type="number" min="5" value={silenceSec} onChange={(e) => setSilenceSec(e.target.value)} /></label>
              )}
              {ruleType === "event_type" && (
                <label>Event Type <input value={eventTypeMatch} onChange={(e) => setEventTypeMatch(e.target.value)} /></label>
              )}
              {formErr && <p className="err">{formErr}</p>}
              <button type="submit">Create Rule</button>
            </form>
          </div>
        </div>
      )}

      {tab === "failures" && (
        <div className="grid-2">
          <div className="panel">
            <h2>Failed Event Jobs ({failures.failed_jobs.length})</h2>
            <table>
              <thead><tr><th>Job</th><th>Device</th><th>Type</th><th>Attempts</th><th>Error</th></tr></thead>
              <tbody>
                {failures.failed_jobs.map((j) => (
                  <tr key={j.id}>
                    <td>#{j.id}</td><td>{j.device_id}</td><td>{j.type}</td>
                    <td>{j.attempts}/{j.max_attempts}</td><td><code>{j.last_error}</code></td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
          <div className="panel">
            <h2>Notification Outbox &amp; Dead Letters ({failures.notifications.length})</h2>
            <table>
              <thead><tr><th>ID</th><th>Incident</th><th>Channel</th><th>Target</th><th>Status</th><th>Attempts</th><th>Error</th></tr></thead>
              <tbody>
                {failures.notifications.map((n) => (
                  <tr key={n.id}>
                    <td>#{n.id}</td><td>#{n.incident_id}</td><td>{n.channel}</td><td>{n.target}</td>
                    <td><span className={`badge ${n.status}`}>{n.status}</span></td>
                    <td>{n.attempts}/{n.max_attempts}</td><td><code>{n.last_error || "-"}</code></td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>
      )}
    </div>
  );
}
