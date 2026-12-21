<script setup lang="ts">
import { computed, ref, watch } from "vue";
import type { OcrRouteTrace, TraceRecord, TraceStep } from "../api/client";
import { formatDuration, shortId, stageLabel } from "../ui";

interface CallInfo {
  call_count?: number;
  model?: string | null;
  cache_hit?: boolean;
  http_status?: number | null;
  request_ms?: number | null;
  status?: string;
  transport?: { route?: string; stages?: string[] | Record<string, unknown> };
  usage?: { prompt_tokens?: number; completion_tokens?: number; total_tokens?: number };
}

interface WeightCheck {
  weights?: Record<string, number>;
  model_label?: string;
  policy?: string;
  computed_from_facts?: boolean;
  calculation?: string;
}

interface RuntimeEvent {
  seq?: number;
  kind?: string;
  tool?: string | null;
  status?: string | null;
  elapsed_ms?: number;
  reason?: string | null;
  detail?: Record<string, unknown> | null;
}

interface GuardrailBudget {
  used?: number;
  limit?: number;
}

interface Guardrails {
  steps?: GuardrailBudget;
  vlm_calls?: GuardrailBudget;
  tokens?: GuardrailBudget;
  elapsed_s?: number;
  timeout_s?: number;
  tripped?: string | null;
  aborted?: boolean;
}

const props = withDefaults(
  defineProps<{
    traces: TraceRecord[];
    loading?: boolean;
  }>(),
  { loading: false },
);

const selectedIndex = ref(0);

const active = computed<TraceRecord | null>(() => props.traces[selectedIndex.value] ?? null);
const raw = computed<Record<string, unknown>>(() => active.value?.trace ?? {});
const steps = computed<TraceStep[]>(() =>
  (active.value?.steps ?? []).map((item) => ({
    ...item,
    name: item.step || item.name,
    detail:
      item.detail ??
      (typeof item.error_code === "string" && item.error_code ? item.error_code : undefined),
  })),
);

const calls = computed<CallInfo[]>(() => {
  const value = raw.value.calls;
  return Array.isArray(value) ? (value as CallInfo[]) : [];
});

const ocrRoute = computed<OcrRouteTrace | null>(() => {
  const route = raw.value.route;
  return typeof route === "string" && route ? (raw.value as OcrRouteTrace) : null;
});

const weightCheck = computed<WeightCheck | null>(() => {
  const value = raw.value.weight_check;
  return value && typeof value === "object" ? (value as WeightCheck) : null;
});

const observations = computed<unknown[]>(() => {
  const value = raw.value.observations;
  return Array.isArray(value) ? value : [];
});

const runtimeEvents = computed<RuntimeEvent[]>(() => {
  const value = raw.value.runtime_events;
  if (!Array.isArray(value)) return [];
  return value.filter(
    (item): item is RuntimeEvent =>
      !!item && typeof item === "object" && typeof (item as RuntimeEvent).kind === "string",
  );
});

const guardrails = computed<Guardrails | null>(() => {
  const value = raw.value.guardrails;
  if (!value || typeof value !== "object" || Array.isArray(value)) return null;
  const record = value as Guardrails;
  return record.steps || record.vlm_calls || record.tokens ? record : null;
});

const prettyRaw = computed(() => JSON.stringify(raw.value, null, 2));

const selectedCount = computed(() => props.traces.length);

watch(
  () => props.traces.length,
  (length) => {
    selectedIndex.value = Math.max(0, length - 1);
  },
);

function stepTone(status: string | undefined): string {
  if (status === "completed") return "completed";
  if (status === "skipped") return "cancelled";
  if (status === "error" || status === "failed") return "failed";
  if (status === "running") return "running";
  return "queued";
}

function stepStatusLabel(status: string | undefined): string {
  if (!status) return "未知";
  const labels: Record<string, string> = {
    completed: "完成",
    skipped: "跳过",
    error: "错误",
    failed: "失败",
    running: "执行中",
  };
  return labels[status] ?? status;
}

function callUsage(call: CallInfo): string {
  const total = call.usage?.total_tokens;
  if (typeof total === "number") return `${total} tokens`;
  const prompt = call.usage?.prompt_tokens;
  const completion = call.usage?.completion_tokens;
  if (prompt === undefined && completion === undefined) return "—";
  return `${prompt ?? 0} + ${completion ?? 0} tokens`;
}

function routeLabel(call: CallInfo): string {
  return call.transport?.route ?? "—";
}

function stagesLabel(call: CallInfo): string {
  const stages = call.transport?.stages;
  if (Array.isArray(stages)) return stages.map((stage) => stageLabel(stage)).join(" / ");
  if (stages && typeof stages === "object") {
    return Object.keys(stages).map((stage) => stageLabel(stage)).join(" / ");
  }
  return "";
}

const FALLBACK_LABELS: Record<string, string> = {
  not_whitelisted: "非白名单规则",
  ocr_unavailable: "OCR 不可用",
  no_ocr_lines: "未识别到文字",
  undecidable: "无法判定",
  empty_value: "字段值为空",
  low_confidence: "置信度不足",
  missing_field: "字段缺失",
  conflicting_values: "字段值冲突",
  invalid_bbox: "定位非法",
  contract_invalid: "契约校验失败",
  prediction_invalid: "预测不合法",
  router_error: "路由异常",
};

function routeName(route: string): string {
  if (route === "ocr_fast_path") return "OCR Fast Path";
  if (route === "vlm_slow_path") return "VLM Slow Path";
  return route;
}

function fallbackLabel(reason: string | null | undefined): string {
  if (!reason) return "—";
  return FALLBACK_LABELS[reason] ?? reason;
}

const RUNTIME_KIND_LABELS: Record<string, string> = {
  run_started: "运行开始",
  tool_started: "工具开始",
  tool_completed: "工具完成",
  tool_skipped: "工具跳过",
  tool_failed: "工具失败",
  guardrail_tripped: "护栏触发",
  run_aborted: "运行中止",
  run_completed: "运行完成",
};

const TOOL_LABELS: Record<string, string> = {
  metadata_preflight: "元数据预检",
  ocr_extract: "OCR 读取",
  rule_fast_eval: "规则快评",
  vlm_extract: "VLM 抽取",
  ocr_grounding: "OCR 证据精修",
};

const GUARDRAIL_LABELS: Record<string, string> = {
  max_steps: "最大步数",
  max_vlm_calls: "VLM 调用上限",
  max_tokens_per_job: "单任务 Token 上限",
  timeout_s: "任务超时",
  guardrail_tripped: "护栏触发",
  invalid_task: "任务不合法",
  invalid_input_root: "输入目录不可用",
  model_circuit_open: "模型熔断",
  runtime_tool_error: "工具执行异常",
  tool_failed: "工具失败",
};

function runtimeKindLabel(kind: string | undefined): string {
  if (!kind) return "事件";
  return RUNTIME_KIND_LABELS[kind] ?? kind;
}

function toolLabel(tool: string | null | undefined): string {
  if (!tool) return "—";
  return TOOL_LABELS[tool] ?? tool;
}

function guardrailLabel(reason: string | null | undefined): string {
  if (!reason) return "—";
  return GUARDRAIL_LABELS[reason] ?? reason;
}
</script>

<template>
  <section class="trace" aria-label="推演链路">
    <div v-if="loading" aria-busy="true">
      <div class="skeleton skeleton-line" style="width: 38%" />
      <div class="skeleton skeleton-block" style="margin-top: 8px" />
    </div>

    <div v-else-if="!active" class="empty">
      <strong>还没有 Trace</strong>
      <p>任务仍在排队，或尚未开始执行。执行完成后这里会展示四个阶段的判定路径、模型调用与权重核验。</p>
    </div>

    <template v-else>
      <div v-if="selectedCount > 1" class="trace-tabs" role="tablist" aria-label="历史 Trace">
        <button
          v-for="(trace, index) in traces"
          :key="trace.trace_id"
          type="button"
          role="tab"
          class="trace-tab"
          :aria-selected="selectedIndex === index"
          @click="selectedIndex = index"
        >
          第 {{ index + 1 }} 次
          <span class="mono">{{ shortId(trace.trace_id, 8, 4) }}</span>
        </button>
      </div>

      <div v-if="active.cache_hit" class="inline-note reuse">
        <strong>结果为复用</strong>
        <span>
          本次没有重新调用模型；Trace 直接取自
          {{ active.reused_from_trace_id ? ` Trace ${shortId(active.reused_from_trace_id, 8, 4)}` : "既有记录" }}
          {{ active.reused_from_job_id ? `（任务 ${shortId(active.reused_from_job_id, 8, 4)}）` : "" }}。
        </span>
      </div>

      <dl class="trace-meta">
        <div>
          <dt>引擎</dt>
          <dd class="mono">{{ active.artifact_version }}</dd>
        </div>
        <div>
          <dt>模型</dt>
          <dd class="mono">{{ active.model ?? "—" }}</dd>
        </div>
        <div>
          <dt>调用次数</dt>
          <dd class="mono">{{ active.call_count }}</dd>
        </div>
        <div>
          <dt>记录时间</dt>
          <dd class="mono">{{ active.created_at }}</dd>
        </div>
      </dl>

      <div v-if="ocrRoute" class="routing" aria-label="大模型与 OCR 协同状态">
        <span
          class="chip"
          :class="{ 'chip-outline': ocrRoute.route !== 'ocr_fast_path' }"
          :title="String(ocrRoute.route)"
        >
          {{ routeName(String(ocrRoute.route)) }}
        </span>
        <span
          v-if="ocrRoute.fallback_reason"
          class="chip chip-outline"
          :title="ocrRoute.fallback_reason"
        >
          回退：{{ fallbackLabel(ocrRoute.fallback_reason) }}
        </span>
        <span
          v-if="typeof ocrRoute.bbox_refined_count === 'number' && ocrRoute.bbox_refined_count > 0"
          class="chip chip-outline"
        >
          证据精修 {{ ocrRoute.bbox_refined_count }} 框
        </span>
        <span
          v-if="typeof ocrRoute.retry_count === 'number' && ocrRoute.retry_count > 0"
          class="chip chip-outline"
        >
          重试 {{ ocrRoute.retry_count }} 次
        </span>
        <span v-if="typeof ocrRoute.ocr_latency_ms === 'number'" class="chip chip-outline">
          OCR {{ formatDuration(ocrRoute.ocr_latency_ms) }}
        </span>
        <span v-if="typeof ocrRoute.ocr_cache_hit === 'boolean'" class="chip chip-outline">
          {{ ocrRoute.ocr_cache_hit ? "OCR 缓存命中" : "OCR 缓存未命中" }}
        </span>
      </div>

      <p v-if="ocrRoute?.fallback_reason" class="routing-note muted">
        本任务未进入 Fast Path，已完整回退到 VLM 慢路径<template v-if="ocrRoute.retry_count">，并重试 {{ ocrRoute.retry_count }} 次</template>。
      </p>

      <details v-if="runtimeEvents.length || guardrails" class="fold runtime" open>
        <summary>
          Agent Runtime
          <span class="muted">{{ runtimeEvents.length }} 个事件</span>
        </summary>
        <div class="runtime-body">
          <div v-if="guardrails" class="runtime-guardrails">
            <span v-if="guardrails.steps" class="chip chip-outline mono">
              步数 {{ guardrails.steps.used ?? 0 }}/{{ guardrails.steps.limit ?? "—" }}
            </span>
            <span v-if="guardrails.vlm_calls" class="chip chip-outline mono">
              VLM {{ guardrails.vlm_calls.used ?? 0 }}/{{ guardrails.vlm_calls.limit ?? "—" }}
            </span>
            <span v-if="guardrails.tokens" class="chip chip-outline mono">
              Tokens {{ guardrails.tokens.used ?? 0 }}/{{ guardrails.tokens.limit ?? "—" }}
            </span>
            <span v-if="typeof guardrails.elapsed_s === 'number'" class="chip chip-outline mono">
              耗时 {{ guardrails.elapsed_s }}s / {{ guardrails.timeout_s ?? "—" }}s
            </span>
            <span v-if="guardrails.tripped" class="chip runtime-tripped" :title="guardrails.tripped">
              护栏触发：{{ guardrailLabel(guardrails.tripped) }}
            </span>
          </div>
          <ol v-if="runtimeEvents.length" class="runtime-events">
            <li v-for="(event, index) in runtimeEvents" :key="event.seq ?? index" class="runtime-event">
              <span class="mono runtime-seq">#{{ event.seq ?? index + 1 }}</span>
              <span class="runtime-kind">{{ runtimeKindLabel(event.kind) }}</span>
              <span v-if="event.tool" class="mono runtime-tool">{{ toolLabel(event.tool) }}</span>
              <span v-if="event.reason" class="runtime-reason">{{ guardrailLabel(event.reason) }}</span>
              <span v-if="typeof event.elapsed_ms === 'number' && event.elapsed_ms > 0" class="muted mono">
                {{ formatDuration(event.elapsed_ms) }}
              </span>
            </li>
          </ol>
        </div>
      </details>

      <ol class="steps">
        <li v-for="(step, index) in steps" :key="`${step.name ?? index}-${index}`" class="step">
          <span class="step-marker mono">{{ index + 1 }}</span>
          <div class="step-body">
            <div class="step-head">
              <strong>{{ stageLabel(step.name ?? "") }}</strong>
              <span class="status-chip" :data-state="stepTone(step.status)">
                {{ stepStatusLabel(step.status) }}
              </span>
            </div>
            <p v-if="step.detail" class="step-detail">{{ step.detail }}</p>
          </div>
        </li>
      </ol>

      <details v-if="calls.length" class="fold" open>
        <summary>
          模型调用 <span class="muted">{{ calls.length }} 次</span>
        </summary>
        <div class="calls">
          <div v-for="(call, index) in calls" :key="index" class="call">
            <div class="call-head">
              <span class="mono">#{{ call.call_count ?? index + 1 }}</span>
              <span class="mono">{{ routeLabel(call) }}</span>
              <span v-if="call.http_status" class="chip chip-outline mono">HTTP {{ call.http_status }}</span>
              <span class="muted mono">{{ formatDuration(call.request_ms ?? null) }}</span>
            </div>
            <dl class="call-grid">
              <div>
                <dt>阶段</dt>
                <dd>{{ stagesLabel(call) || "—" }}</dd>
              </div>
              <div>
                <dt>用量</dt>
                <dd class="mono">{{ callUsage(call) }}</dd>
              </div>
              <div>
                <dt>模型</dt>
                <dd class="mono">{{ call.model ?? "—" }}</dd>
              </div>
              <div>
                <dt>缓存</dt>
                <dd>{{ call.cache_hit ? "命中" : "未命中" }}</dd>
              </div>
            </dl>
          </div>
        </div>
      </details>

      <div v-if="weightCheck" class="weight">
        <h3>权重核验</h3>
        <dl class="kv">
          <dt>策略</dt>
          <dd class="mono">{{ weightCheck.policy ?? "—" }}</dd>
          <dt>模型结论</dt>
          <dd>{{ weightCheck.model_label ?? "—" }}</dd>
          <dt>复算来源</dt>
          <dd>{{ weightCheck.computed_from_facts ? "由事实权重复算" : "未启用复算" }}</dd>
          <template v-if="weightCheck.calculation">
            <dt>计算</dt>
            <dd class="mono">{{ weightCheck.calculation }}</dd>
          </template>
        </dl>
        <table v-if="weightCheck.weights" class="table weights">
          <thead>
            <tr>
              <th scope="col">事实</th>
              <th scope="col" class="num">权重</th>
            </tr>
          </thead>
          <tbody>
            <tr v-for="(weight, name) in weightCheck.weights" :key="name">
              <td>{{ name }}</td>
              <td class="num mono">{{ weight }}</td>
            </tr>
          </tbody>
        </table>
      </div>

      <p v-if="observations.length" class="observations muted">
        观测记录 {{ observations.length }} 条，可在原始 Trace 中查看。
      </p>

      <details class="fold">
        <summary>原始 Trace</summary>
        <pre class="raw mono">{{ prettyRaw }}</pre>
      </details>
    </template>
  </section>
</template>

<style scoped>
.trace {
  display: flex;
  flex-direction: column;
  gap: 12px;
}

.trace-tabs {
  display: flex;
  flex-wrap: wrap;
  gap: 4px;
}

.trace-tab {
  display: inline-flex;
  align-items: baseline;
  gap: 6px;
  padding: 4px 10px;
  border: 1px solid var(--border);
  border-radius: var(--radius-sm);
  background: var(--surface);
  color: var(--ink-2);
  font-size: var(--text-xs);
}

.trace-tab[aria-selected="true"] {
  border-color: var(--accent);
  background: var(--accent-weak);
  color: var(--accent);
}

.trace-tab .mono {
  font-size: 10px;
  opacity: 0.8;
}

.reuse {
  display: flex;
  flex-wrap: wrap;
  gap: 8px;
  background: var(--accent-weak);
  color: var(--accent);
}

.reuse strong {
  color: var(--accent);
}

.trace-meta {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(140px, 1fr));
  gap: 10px;
  padding: 10px 12px;
  border: 1px solid var(--border);
  border-radius: var(--radius-md);
  background: #fbfdfc;
}

.trace-meta dt {
  color: var(--muted);
  font-size: var(--text-xs);
}

.trace-meta dd {
  margin-top: 1px;
  font-size: var(--text-xs);
  overflow-wrap: anywhere;
}

.routing {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 6px;
}

.routing-note {
  font-size: var(--text-xs);
}

.runtime-body {
  display: flex;
  flex-direction: column;
  gap: 10px;
  padding: 10px 14px;
  border-top: 1px solid var(--border);
}

.runtime-guardrails {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 6px;
}

.runtime-tripped {
  border-color: var(--danger, #b42318);
  color: var(--danger, #b42318);
}

.runtime-events {
  display: flex;
  flex-direction: column;
  gap: 4px;
  margin: 0;
  padding: 0;
  list-style: none;
}

.runtime-event {
  display: flex;
  flex-wrap: wrap;
  align-items: baseline;
  gap: 8px;
  font-size: var(--text-xs);
}

.runtime-seq {
  min-width: 26px;
  color: var(--muted);
  font-size: 10px;
}

.runtime-kind {
  color: var(--ink-2);
  font-weight: 600;
}

.runtime-reason {
  color: var(--muted);
}

.steps {
  display: flex;
  flex-direction: column;
  gap: 0;
  border: 1px solid var(--border);
  border-radius: var(--radius-lg);
  overflow: hidden;
}

.step {
  display: flex;
  gap: 12px;
  padding: 10px 14px;
}

.step + .step {
  border-top: 1px solid var(--border);
}

.step-marker {
  flex: none;
  display: inline-flex;
  align-items: center;
  justify-content: center;
  width: 22px;
  height: 22px;
  margin-top: 1px;
  border: 1px solid var(--border-strong);
  border-radius: 50%;
  color: var(--muted);
  font-size: 10px;
}

.step-body {
  min-width: 0;
  flex: 1;
}

.step-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 10px;
}

.step-head strong {
  font-size: var(--text-sm);
  font-weight: 600;
}

.step-detail {
  margin-top: 2px;
  color: var(--muted);
  font-size: var(--text-xs);
  overflow-wrap: anywhere;
}

.fold {
  border: 1px solid var(--border);
  border-radius: var(--radius-md);
  background: var(--surface);
}

.fold summary {
  padding: 9px 14px;
  cursor: pointer;
  font-size: var(--text-sm);
  font-weight: 600;
  user-select: none;
}

.fold summary:hover {
  color: var(--accent);
}

.calls {
  display: flex;
  flex-direction: column;
  border-top: 1px solid var(--border);
}

.call {
  padding: 10px 14px;
}

.call + .call {
  border-top: 1px solid var(--border);
}

.call-head {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 10px;
  font-size: var(--text-xs);
}

.call-grid {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(120px, 1fr));
  gap: 6px 14px;
  margin-top: 6px;
}

.call-grid dt {
  color: var(--muted);
  font-size: var(--text-xs);
}

.call-grid dd {
  font-size: var(--text-xs);
  overflow-wrap: anywhere;
}

.weight {
  padding: 12px 14px;
  border: 1px solid var(--border);
  border-radius: var(--radius-md);
}

.weight h3 {
  margin-bottom: 8px;
  font-size: var(--text-sm);
  font-weight: 600;
}

.weights {
  margin-top: 10px;
}

.weights th,
.weights td {
  padding: 6px 10px;
}

.observations {
  font-size: var(--text-xs);
}

.raw {
  max-height: 380px;
  margin: 0;
  padding: 12px 14px;
  overflow: auto;
  border-top: 1px solid var(--border);
  background: #f7faf9;
  font-size: 11px;
  line-height: 1.5;
  white-space: pre-wrap;
  overflow-wrap: anywhere;
}
</style>
