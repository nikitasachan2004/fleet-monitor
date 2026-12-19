import type { Device, DeviceEvent, FailuresData, Incident, Rule, RuleEvaluation, Stats } from "./types";

async function req<T>(path: string, init?: RequestInit): Promise<T> {
  const res = await fetch(path, {
    headers: { "Content-Type": "application/json", ...(init?.headers || {}) },
    ...init,
  });
  if (!res.ok) {
    throw new Error(`HTTP ${res.status}: ${await res.text()}`);
  }
  if (res.status === 204) return undefined as T;
  return res.json() as Promise<T>;
}

export const api = {
  getStats: () => req<Stats>("/api/v1/stats"),
  getDevices: () => req<Device[]>("/api/v1/devices"),
  getEvents: (limit = 50) => req<DeviceEvent[]>(`/api/v1/events?limit=${limit}`),
  getIncidents: (state?: string) =>
    req<Incident[]>(state ? `/api/v1/incidents?state=${encodeURIComponent(state)}` : "/api/v1/incidents"),
  getIncidentDetail: (id: number) =>
    req<{ incident: Incident; events: DeviceEvent[]; evaluations: RuleEvaluation[] }>(`/api/v1/incidents/${id}`),
  ackIncident: (id: number, actor = "operator") =>
    req<Incident>(`/api/v1/incidents/${id}/acknowledge`, { method: "POST", body: JSON.stringify({ actor }) }),
  resolveIncident: (id: number, actor = "operator") =>
    req<Incident>(`/api/v1/incidents/${id}/resolve`, { method: "POST", body: JSON.stringify({ actor }) }),
  getRules: () => req<Rule[]>("/api/v1/rules"),
  createRule: (body: Omit<Rule, "id" | "created_at">) =>
    req<Rule>("/api/v1/rules", { method: "POST", body: JSON.stringify(body) }),
  updateRule: (id: number, body: Partial<Rule>) =>
    req<Rule>(`/api/v1/rules/${id}`, { method: "PATCH", body: JSON.stringify(body) }),
  deleteRule: (id: number) => req<void>(`/api/v1/rules/${id}`, { method: "DELETE" }),
  getFailures: () => req<FailuresData>("/api/v1/admin/failures"),
};
