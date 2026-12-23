export type JobStatus = "queued" | "running" | "completed" | "failed" | "cancelled";
export type ExecutionStatus = "completed" | "error" | null;
export type Label = "pass" | "reject" | "defer" | "ambiguous" | null;

export interface Health {
  status: string;
  mode: string;
  active_artifact_sha256: string | null;
  loaded_engine: string | null;
  queue_depth: number;
  protocol_version: string;
  problems: string[];
}

export interface Job {
  job_id: string;
  batch_id: string;
  audit_unit_id: string;
  rule_id: string;
  rule_version: string;
  status: JobStatus;
  execution_status: ExecutionStatus;
  label: Label;
  applicability: string | null;
  reason: string | null;
  error_code: string | null;
  latency_ms: number | null;
  prompt_tokens: number | null;
  completion_tokens: number | null;
  total_tokens: number;
  cache_hit: boolean | null;
  attempt_count: number;
  priority?: number;
  generation?: number;
  retry_count?: number;
  dead_lettered?: boolean;
  mode: string | null;
  created_at: string;
  updated_at: string;
}

export interface BatchCounts {
  queued: number;
  running: number;
  completed: number;
  failed: number;
  cancelled: number;
  total: number;
  execution_errors: number;
}

export interface BatchMetrics {
  total_tokens: number;
  prompt_tokens: number;
  completion_tokens: number;
  cache_hits: number;
  cache_hit_rate: number;
  latency_p50_ms: number | null;
  latency_p95_ms: number | null;
  latency_avg_ms: number | null;
}

export interface BatchSummary {
  batch_id: string;
  name: string;
  source_type: string;
  mode: string;
  artifact_sha256: string | null;
  total_jobs: number;
  batch_generation?: number;
  created_at: string;
  counts: BatchCounts;
  metrics: BatchMetrics;
}

export interface BatchDetail extends BatchSummary {
  jobs: Job[];
}

export interface EvidenceItem {
  material_id: string;
  page_index: number;
  fact: string;
  rule_quote: string;
  bbox: [number, number, number, number];
}

export interface WeightCheck {
  weights?: Record<string, number>;
  model_label?: string;
  policy?: string;
  computed_from_facts?: boolean;
  calculation?: string;
}

export interface Prediction {
  audit_unit_id?: string;
  label?: Label;
  applicability?: string | null;
  reason?: string | null;
  evidence?: EvidenceItem[];
  weight_check?: WeightCheck;
  findings?: unknown;
  execution_status?: string;
  latency_ms?: number;
  call_count?: number;
  [key: string]: unknown;
}

export interface Material {
  material_id: string;
  role?: string;
  relative_path?: string;
  media_type?: string;
  sha256?: string;
  url: string;
}

export type OcrRoute = "ocr_fast_path" | "vlm_slow_path";

export interface OcrRouteTrace {
  route?: OcrRoute | string;
  fallback_reason?: string | null;
  retry_count?: number;
  bbox_refined_count?: number;
  ocr_latency_ms?: number | null;
  ocr_cache_hit?: boolean | null;
  ocr_line_count?: number | null;
}

export interface TraceRecord {
  trace_id: string;
  artifact_version: string;
  model: string | null;
  call_count: number;
  steps: TraceStep[];
  trace: Record<string, unknown>;
  created_at: string;
  cache_hit: boolean;
  reused_from_job_id: string | null;
  reused_from_trace_id: string | null;
  event: string | null;
}

export interface TraceStep {
  step?: string;
  name?: string;
  status?: string;
  detail?: string;
  error_code?: string | null;
  [key: string]: unknown;
}

export interface JobDetail {
  job: Job;
  prediction: Prediction | null;
  trace: TraceRecord | null;
  traces: TraceRecord[];
  materials: Material[];
}

export interface RuleSummary {
  rule_id: string;
  rule_version: string;
  title: string;
  rule_text: string;
  execution_path: string;
}

export interface RuleList {
  count: number;
  rules: RuleSummary[];
}

export interface BatchCreated {
  batch_id: string;
  total_jobs: number;
  mode: string;
  source_type: string;
  priority?: number;
}

export interface DlqJob {
  job_id: string;
  batch_id: string;
  audit_unit_id: string;
  rule_id: string;
  rule_version: string;
  status: JobStatus;
  error_code: string | null;
  reason: string | null;
  retry_count: number;
  generation: number;
  priority: number;
  dead_lettered: boolean;
  attempt_count: number;
  created_at: string;
  updated_at: string;
}

export interface OutboxEvent {
  event_id: number;
  message_id: string;
  event_type: string;
  aggregate_id: string;
  job_generation: number;
  retry_attempt: number;
  exchange_name: string;
  routing_key: string;
  priority: number;
  payload: Record<string, unknown>;
  status: string;
  attempts: number;
  last_error: string | null;
  available_at: string | null;
  created_at: string | null;
  published_at: string | null;
}

export interface EvalPluginResult {
  eval_id: string;
  plugin_id: string;
  status: string;
  metrics: Record<string, unknown>;
  diagnostics_count: number;
  report_path: string;
  detail?: unknown;
}

export interface EvalResponse {
  eval_run_id: string;
  batch_id: string;
  total_tasks: number;
  plugins: EvalPluginResult[];
}

export interface EvalDetail {
  eval_id: string;
  batch_id: string;
  plugin_id: string;
  status: string;
  metrics: Record<string, unknown>;
  diagnostics_count: number;
  report_path: string;
  created_at: string;
}

export interface DecisionChange {
  path: string;
  before: unknown;
  after: unknown;
}

export interface Decision {
  packet_id: string | null;
  audit_unit_id: string;
  teacher_proposal: string;
  teacher_source: string;
  rule_id: string;
  rule_version: string;
  rule_citations: string[];
  decision: "accept" | "reject" | "defer";
  reason: string;
  changes: DecisionChange[];
}

export interface FeedbackResponse {
  feedback_id: string;
  base_artifact_sha256: string;
  action: string;
  candidate_id: string;
  candidate_sha256: string;
  candidate_engine: string;
  decisions: Decision[];
}

export interface FeedbackItemInput {
  packet_id?: string;
  audit_unit_id: string;
  teacher_proposal: string | Record<string, unknown>;
  teacher_source: string;
}

export interface ReleaseRecord {
  path: string;
  sha256: string;
  source?: string;
  source_sha256?: string;
}

export interface ReleaseHistoryEntry {
  action: string;
  before: ReleaseRecord;
  after: ReleaseRecord;
  timestamp: number;
}

export interface ReleaseEvent {
  event_id: string;
  action: string;
  baseline_sha256: string;
  candidate_sha256: string | null;
  active_sha256: string;
  loaded_engine: string | null;
  promotion_eligible: boolean;
  gate_report_path: string | null;
  detail: string | null;
  created_at: string;
}

export interface Releases {
  baseline: ReleaseRecord;
  active: ReleaseRecord;
  history: ReleaseHistoryEntry[];
  loaded_engine: string | null;
  events: ReleaseEvent[];
}

export interface ReleaseProbe {
  before?: string | null;
  after?: string | null;
  labels?: Record<string, string>;
  expected?: Record<string, string>;
  match?: boolean;
}

export interface ActivationResult {
  action: string;
  candidate_id: string;
  baseline_sha256: string;
  candidate_sha256: string;
  active: ReleaseRecord;
  loaded_engine: string | null;
  promotion_eligible: boolean;
  gate_report: Record<string, unknown>;
  probe: ReleaseProbe;
}

export interface RollbackResult {
  action: string;
  active: ReleaseRecord;
  loaded_engine: string | null;
  probe: ReleaseProbe;
}

export const API_PREFIX = "/api/v1";

const ADMIN_TOKEN_KEY = "ai-auditor-admin-token";
let adminToken = "";

function readSessionToken(): string {
  try {
    return window.sessionStorage.getItem(ADMIN_TOKEN_KEY) ?? "";
  } catch {
    return "";
  }
}

adminToken = typeof window !== "undefined" ? readSessionToken() : "";

/** Store the management token for this tab session only; never in URLs/logs. */
export function setAdminToken(token: string): void {
  adminToken = token.trim();
  try {
    if (adminToken) window.sessionStorage.setItem(ADMIN_TOKEN_KEY, adminToken);
    else window.sessionStorage.removeItem(ADMIN_TOKEN_KEY);
  } catch {
    // sessionStorage can be unavailable in hardened/private contexts.
  }
}

export function getAdminToken(): string {
  return adminToken;
}

function isAdminPath(path: string): boolean {
  return path.startsWith("/ops/") || /^\/jobs\/[^/]+\/retry$/.test(path);
}

export class ApiError extends Error {
  readonly status: number;
  readonly code: string;
  readonly detail: unknown;

  constructor(status: number, code: string, message: string, detail: unknown = null) {
    super(message);
    this.name = "ApiError";
    this.status = status;
    this.code = code;
    this.detail = detail;
  }
}

async function readError(response: Response): Promise<ApiError> {
  let code = `http_${response.status}`;
  let message = `请求失败（HTTP ${response.status}）`;
  let detail: unknown = null;
  try {
    const body = (await response.json()) as {
      error?: { code?: string; message?: string; detail?: unknown };
    };
    if (body?.error) {
      code = body.error.code ?? code;
      message = body.error.message ?? message;
      detail = body.error.detail ?? null;
    }
  } catch {
    // non-JSON body: keep the HTTP status wording
  }
  return new ApiError(response.status, code, message, detail);
}

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  const headers: Record<string, string> = {
    Accept: "application/json",
    ...(init?.body instanceof FormData ? {} : { "Content-Type": "application/json" }),
  };
  if (adminToken && isAdminPath(path)) {
    headers.Authorization = `Bearer ${adminToken}`;
  }
  const response = await fetch(`${API_PREFIX}${path}`, {
    ...init,
    headers: { ...headers, ...(init?.headers as Record<string, string> | undefined) },
  });
  if (!response.ok) {
    throw await readError(response);
  }
  if (response.status === 204) {
    return undefined as T;
  }
  return (await response.json()) as T;
}

export function getHealth(): Promise<Health> {
  return request<Health>("/health");
}

export function listRules(): Promise<RuleList> {
  return request<RuleList>("/rules");
}

export function listBatches(): Promise<{ count: number; batches: BatchSummary[] }> {
  return request("/batches");
}

export function getBatch(batchId: string): Promise<BatchDetail> {
  return request(`/batches/${encodeURIComponent(batchId)}`);
}

export interface PresetInput {
  preset: string;
  rule_ids?: string[];
  mode?: string;
  use_idempotency?: boolean;
  priority?: number;
  name?: string;
}

export function createPreset(input: PresetInput): Promise<BatchCreated> {
  return request("/batches/preset", {
    method: "POST",
    body: JSON.stringify(input),
  });
}

export function uploadBatch(form: FormData): Promise<BatchCreated> {
  return request("/batches/upload", { method: "POST", body: form });
}

export function getJob(jobId: string): Promise<JobDetail> {
  return request(`/jobs/${encodeURIComponent(jobId)}`);
}

export function cancelJob(jobId: string): Promise<{ job: Job }> {
  return request(`/jobs/${encodeURIComponent(jobId)}/cancel`, { method: "POST" });
}

export function retryJob(jobId: string): Promise<{ job: Job }> {
  return request(`/jobs/${encodeURIComponent(jobId)}/retry`, { method: "POST" });
}

export function listDlq(
  limit = 100,
  offset = 0,
): Promise<{ count: number; limit: number; offset: number; jobs: DlqJob[] }> {
  return request(`/ops/dlq?limit=${limit}&offset=${offset}`);
}

export function listOutbox(
  status = "failed",
  limit = 100,
  offset = 0,
): Promise<{ count: number; status: string; limit: number; offset: number; events: OutboxEvent[] }> {
  return request(
    `/ops/outbox?status=${encodeURIComponent(status)}&limit=${limit}&offset=${offset}`,
  );
}

export function requeueOutboxEvent(
  eventId: number,
): Promise<{ event_id: number; requeued: boolean }> {
  return request(`/ops/outbox/${eventId}/requeue`, { method: "POST" });
}

export function materialUrl(material: Material): string {
  return material.url;
}

export interface StreamStep {
  step: string;
  status: string;
  error_code?: string | null;
}

export type StreamEvent =
  | {
      type: "batch_snapshot";
      batch_id: string;
      total_jobs: number;
      counts: BatchCounts;
      batch_generation?: number;
      watermark_seq?: number;
      at?: string;
    }
  | {
      type: "job_started";
      job_id: string;
      batch_id: string;
      audit_unit_id?: string;
      attempt?: number;
      at?: string;
    }
  | {
      type: "stage_update";
      job_id: string;
      batch_id: string;
      steps: StreamStep[];
      at?: string;
    }
  | {
      type: "job_finished";
      job_id: string;
      batch_id: string;
      status: JobStatus;
      execution_status?: ExecutionStatus;
      label?: Label;
      cache_hit?: boolean;
      error_code?: string | null;
      at?: string;
    }
  | { type: "job_cancelled"; job_id: string; batch_id: string; at?: string }
  | {
      type: "interrupted_recovered";
      job_id: string;
      batch_id: string;
      previous_status?: string;
      at?: string;
    }
  | { type: "batch_done"; batch_id: string; batch_generation?: number; at?: string };

export interface StreamHandlers {
  onEvent: (event: StreamEvent) => void;
  onStatus?: (state: "connecting" | "open" | "closed", detail?: string) => void;
}

/**
 * Subscribe to the batch event stream. Returns a disposer; closing the
 * returned handle is always safe, including before the first event arrives.
 */
export function subscribeBatch(
  batchId: string,
  handlers: StreamHandlers,
  options?: { lastEventId?: number },
): () => void {
  const query =
    options?.lastEventId !== undefined
      ? `?last_event_id=${encodeURIComponent(String(options.lastEventId))}`
      : "";
  const url = `${API_PREFIX}/batches/${encodeURIComponent(batchId)}/events${query}`;
  const source = new EventSource(url);
  let closed = false;

  const close = () => {
    if (closed) return;
    closed = true;
    source.close();
    handlers.onStatus?.("closed");
  };

  source.onopen = () => handlers.onStatus?.("open");
  source.onerror = () => {
    if (closed) return;
    handlers.onStatus?.("connecting", "事件流中断，浏览器将自动重连");
  };
  source.onmessage = (message) => {
    if (!message.data) return;
    try {
      const payload = JSON.parse(message.data) as StreamEvent;
      if (payload && typeof payload.type === "string") {
        handlers.onEvent(payload);
      }
    } catch {
      // heartbeat comments and malformed frames are ignored by design
    }
  };

  handlers.onStatus?.("connecting");
  return close;
}

export function createEvaluation(
  batchId: string,
  plugins: Array<"conclusion" | "evidence"> = ["conclusion", "evidence"],
): Promise<EvalResponse> {
  return request("/evals", {
    method: "POST",
    body: JSON.stringify({ batch_id: batchId, plugins }),
  });
}

export function getEvaluation(evalId: string): Promise<EvalDetail> {
  return request(`/evals/${encodeURIComponent(evalId)}`);
}

export interface FeedbackInput {
  batch_id: string;
  feedback_id?: string;
  items: FeedbackItemInput[];
}

export function submitFeedback(input: FeedbackInput): Promise<FeedbackResponse> {
  return request("/feedback", {
    method: "POST",
    body: JSON.stringify(input),
  });
}

export function getReleases(): Promise<Releases> {
  return request("/releases");
}

export function activateCandidate(candidateId: string): Promise<ActivationResult> {
  return request("/releases/activate", {
    method: "POST",
    body: JSON.stringify({ candidate_id: candidateId }),
  });
}

export function rollbackRelease(): Promise<RollbackResult> {
  return request("/releases/rollback", { method: "POST" });
}

export function describeError(error: unknown): string {
  if (error instanceof ApiError) {
    return error.message;
  }
  if (error instanceof Error) {
    return error.message;
  }
  return String(error);
}
