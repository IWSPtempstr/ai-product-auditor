import type {
  Decision,
  JobStatus,
  Label,
  ReleaseEvent,
  ReleaseProbe,
  StreamEvent,
  StreamStep,
} from "./api/client";

export const JOB_STATUS_LABELS: Record<JobStatus, string> = {
  queued: "排队中",
  running: "执行中",
  completed: "已完成",
  failed: "失败",
  cancelled: "已取消",
};

export const LABEL_LABELS: Record<Exclude<Label, null>, string> = {
  pass: "通过",
  reject: "驳回",
  defer: "暂缓",
  ambiguous: "证据不足",
};

export const APPLICABILITY_LABELS: Record<string, string> = {
  applicable: "适用",
  not_applicable: "不适用",
  ambiguous: "待确认",
  unknown: "未知",
};

export const STAGE_LABELS: Record<string, string> = {
  applicability: "适用性判断",
  fact_extraction: "事实抽取",
  rule_decision: "规则判定",
  evidence_check: "证据核验",
};

export const DECISION_LABELS: Record<Decision["decision"], string> = {
  accept: "采纳",
  reject: "驳回",
  defer: "保留观察",
};

const EVENT_LABELS: Record<string, string> = {
  activate: "激活候选",
  activate_refused: "激活被拒绝",
  rollback: "回滚基线",
  register: "登记候选",
  init: "初始化基线",
};

const ACTION_LABELS: Record<string, string> = {
  changed: "已生成候选",
  no_change: "无参数变化",
};

export function jobStatusLabel(status: JobStatus | string): string {
  return JOB_STATUS_LABELS[status as JobStatus] ?? status;
}

export function jobStatusTone(status: JobStatus | string): string {
  return status === "completed" ? "completed" : status;
}

export function labelLabel(label: Label | string | null | undefined): string {
  if (!label) return "无结论";
  return LABEL_LABELS[label as Exclude<Label, null>] ?? String(label);
}

export function applicabilityLabel(value: string | null | undefined): string {
  if (!value) return "—";
  return APPLICABILITY_LABELS[value] ?? value;
}

export function stageLabel(stage: string | undefined): string {
  if (!stage) return "未知阶段";
  return STAGE_LABELS[stage] ?? stage;
}

export function decisionLabel(decision: Decision["decision"] | string): string {
  return DECISION_LABELS[decision as Decision["decision"]] ?? decision;
}

export function eventLabel(action: string): string {
  return EVENT_LABELS[action] ?? action;
}

export function actionLabel(action: string | undefined): string {
  if (!action) return "—";
  return ACTION_LABELS[action] ?? action;
}

export function streamStepSummary(steps: StreamStep[] | undefined): string | null {
  if (!steps || steps.length === 0) return null;
  const failed = steps.find((step) => step.status === "error");
  const step = failed ?? steps[steps.length - 1];
  const name = stageLabel(step.step);
  if (failed) {
    return step.error_code ? `${name} 失败（${step.error_code}）` : `${name} 失败`;
  }
  return name;
}

export function streamEventLabel(event: StreamEvent): string {
  switch (event.type) {
    case "batch_snapshot":
      return "批次快照";
    case "job_started":
      return "任务开始";
    case "stage_update":
      return `阶段：${streamStepSummary(event.steps) ?? "更新"}`;
    case "job_finished":
      return `任务结束：${jobStatusLabel(event.status)}`;
    case "job_cancelled":
      return "任务取消";
    case "interrupted_recovered":
      return "任务恢复";
    case "batch_done":
      return "批次完成";
    default:
      return "事件";
  }
}

export function streamEventDetail(event: StreamEvent): string {
  switch (event.type) {
    case "batch_snapshot":
      return `${event.total_jobs} 个任务 · 排队 ${event.counts.queued} · 执行 ${event.counts.running} · 完成 ${event.counts.completed}`;
    case "job_started":
      return [event.audit_unit_id, event.attempt ? `第 ${event.attempt} 次尝试` : null]
        .filter(Boolean)
        .join(" · ");
    case "stage_update":
      return streamStepSummary(event.steps) ?? "";
    case "job_finished":
      return [
        labelLabel(event.label),
        event.execution_status === "error" ? "协议错误" : null,
        event.error_code,
        event.cache_hit ? "缓存命中" : null,
      ]
        .filter(Boolean)
        .join(" · ");
    case "job_cancelled":
      return "任务已取消";
    case "interrupted_recovered":
      return event.previous_status ? `原状态：${jobStatusLabel(event.previous_status)}` : "";
    case "batch_done":
      return event.batch_id;
    default:
      return "";
  }
}

export function formatTime(value: string | number | null | undefined): string {
  if (value === null || value === undefined || value === "") return "—";
  const date = typeof value === "number" ? new Date(value * 1000) : new Date(value);
  if (Number.isNaN(date.getTime())) return String(value);
  const pad = (n: number) => String(n).padStart(2, "0");
  return `${date.getFullYear()}-${pad(date.getMonth() + 1)}-${pad(date.getDate())} ${pad(
    date.getHours(),
  )}:${pad(date.getMinutes())}:${pad(date.getSeconds())}`;
}

export function formatDuration(ms: number | null | undefined): string {
  if (ms === null || ms === undefined) return "—";
  if (ms < 1000) return `${Math.round(ms)} ms`;
  return `${(ms / 1000).toFixed(2)} s`;
}

export function formatTokens(value: number | null | undefined): string {
  if (value === null || value === undefined) return "—";
  return new Intl.NumberFormat("zh-CN").format(value);
}

export function formatPercent(ratio: number | null | undefined): string {
  if (ratio === null || ratio === undefined) return "—";
  return `${(ratio * 100).toFixed(1)}%`;
}

export function shortId(value: string | null | undefined, head = 10, tail = 6): string {
  if (!value) return "—";
  if (value.length <= head + tail + 1) return value;
  return `${value.slice(0, head)}…${value.slice(-tail)}`;
}

export function shortSha(value: string | null | undefined): string {
  if (!value) return "—";
  const raw = value.startsWith("sha256:") ? value.slice(7) : value;
  return `sha256:${shortId(raw, 8, 6)}`;
}

export function probeSummary(probe: ReleaseProbe | null | undefined): string {
  if (!probe) return "未执行探测";
  if (probe.match === true) return "探测与预期一致";
  if (probe.match === false) return "探测与预期不一致";
  if (probe.before && probe.after) return `${probe.before} → ${probe.after}`;
  return "探测已完成";
}

export function countMap(counts: Record<string, number> | undefined): Array<[string, number]> {
  if (!counts) return [];
  return Object.entries(counts).filter(([key]) => key !== "total");
}

export function eventTone(event: ReleaseEvent): string {
  if (event.action === "rollback") return "cancelled";
  if (event.action === "activate" && event.promotion_eligible) return "completed";
  if (event.action === "activate_refused") return "refused";
  return "running";
}
