<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, ref } from "vue";
import {
  describeError,
  getAdminToken,
  getBatch,
  listBatches,
  listDlq,
  retryJob,
  setAdminToken,
  subscribeBatch,
  type BatchDetail,
  type BatchSummary,
  type DlqJob,
  type Job,
  type StreamEvent,
} from "../api/client";
import { focusBatch } from "../store";
import {
  formatDuration,
  formatPercent,
  formatTime,
  formatTokens,
  jobStatusLabel,
  jobStatusTone,
  labelLabel,
  shortId,
  shortSha,
  streamEventDetail,
  streamEventLabel,
} from "../ui";

const emit = defineEmits<{ (event: "open-workbench"): void }>();

type StreamState = "idle" | "connecting" | "open" | "closed";

interface LogEntry {
  key: number;
  at: number;
  event: StreamEvent;
}

const batches = ref<BatchSummary[]>([]);
const listLoading = ref(false);
const listError = ref("");
const selectedId = ref<string | null>(null);
const detail = ref<BatchDetail | null>(null);
const detailLoading = ref(false);
const detailError = ref("");

const streamState = ref<StreamState>("idle");
const events = ref<LogEntry[]>([]);
const expandedJobId = ref<string | null>(null);
const DLQ_PAGE_SIZE = 25;
const dlqJobs = ref<DlqJob[]>([]);
const dlqError = ref("");
const dlqLoading = ref(false);
const dlqOffset = ref(0);
const adminToken = ref(getAdminToken());
const adminTokenSaved = ref(Boolean(getAdminToken()));
const replayingJobId = ref<string | null>(null);

let disposeStream: (() => void) | null = null;
let refreshTimer: number | undefined;
let listTimer: number | undefined;
let eventKey = 0;
let disposed = false;

const selected = computed(
  () => batches.value.find((item) => item.batch_id === selectedId.value) ?? null,
);

const jobs = computed(() => detail.value?.jobs ?? []);

const metrics = computed(() => detail.value?.metrics ?? selected.value?.metrics ?? null);

const counts = computed(() => detail.value?.counts ?? selected.value?.counts ?? null);

const streamLabel = computed(() => {
  switch (streamState.value) {
    case "open":
      return "实时连接";
    case "connecting":
      return "连接中";
    case "closed":
      return "已断开";
    default:
      return "未连接";
  }
});

const streamTone = computed(() => {
  switch (streamState.value) {
    case "open":
      return "running";
    case "connecting":
      return "queued";
    default:
      return "cancelled";
  }
});

const running = computed(() => (counts.value ? counts.value.queued + counts.value.running : 0));

function clock(at: number): string {
  return new Date(at).toLocaleTimeString("zh-CN", { hour12: false });
}

async function loadList(preferred?: string | null): Promise<void> {
  listLoading.value = true;
  try {
    const result = await listBatches();
    if (disposed) return;
    batches.value = result.batches;
    listError.value = "";
    const target =
      preferred ??
      (selectedId.value && result.batches.some((item) => item.batch_id === selectedId.value)
        ? selectedId.value
        : result.batches[0]?.batch_id ?? null);
    if (target) {
      await selectBatch(target);
    } else {
      selectedId.value = null;
      detail.value = null;
    }
  } catch (exc) {
    if (!disposed) listError.value = describeError(exc);
  } finally {
    if (!disposed) listLoading.value = false;
  }
}

async function selectBatch(batchId: string): Promise<void> {
  if (selectedId.value === batchId) {
    if (!detail.value) await loadDetail(batchId);
    return;
  }
  selectedId.value = batchId;
  detail.value = null;
  expandedJobId.value = null;
  detailError.value = "";
  events.value = [];
  connect(batchId);
  await loadDetail(batchId);
}

async function loadDetail(batchId: string): Promise<void> {
  detailLoading.value = true;
  try {
    const result = await getBatch(batchId);
    if (disposed || selectedId.value !== batchId) return;
    detail.value = result;
    detailError.value = "";
  } catch (exc) {
    if (disposed || selectedId.value !== batchId) return;
    detailError.value = describeError(exc);
  } finally {
    if (!disposed) detailLoading.value = false;
  }
}

function scheduleRefresh(batchId: string): void {
  if (refreshTimer !== undefined) window.clearTimeout(refreshTimer);
  refreshTimer = window.setTimeout(() => {
    refreshTimer = undefined;
    if (disposed || selectedId.value !== batchId) return;
    void loadDetail(batchId);
    void listBatches()
      .then((result) => {
        if (!disposed) batches.value = result.batches;
      })
      .catch(() => undefined);
  }, 180);
}

function connect(batchId: string): void {
  disposeStream?.();
  disposeStream = null;
  streamState.value = "connecting";
  disposeStream = subscribeBatch(batchId, {
    onStatus: (state) => {
      if (disposed || selectedId.value !== batchId) return;
      streamState.value = state;
    },
    onEvent: (event) => applyEvent(batchId, event),
  });
}

async function loadDlq(offset = dlqOffset.value): Promise<void> {
  dlqLoading.value = true;
  try {
    const result = await listDlq(DLQ_PAGE_SIZE, offset);
    if (disposed) return;
    dlqOffset.value = offset;
    dlqJobs.value = result.jobs;
    dlqError.value = "";
  } catch (exc) {
    if (!disposed) dlqError.value = describeError(exc);
  } finally {
    if (!disposed) dlqLoading.value = false;
  }
}

function dlqNextPage(): void {
  if (dlqJobs.value.length < DLQ_PAGE_SIZE) return;
  void loadDlq(dlqOffset.value + DLQ_PAGE_SIZE);
}

function dlqPreviousPage(): void {
  if (dlqOffset.value <= 0) return;
  void loadDlq(Math.max(0, dlqOffset.value - DLQ_PAGE_SIZE));
}

function saveAdminToken(): void {
  setAdminToken(adminToken.value);
  adminTokenSaved.value = Boolean(getAdminToken());
  if (selectedId.value === null) return;
  void loadDlq(dlqOffset.value);
}

async function replayJob(job: { job_id: string; batch_id: string }): Promise<void> {
  replayingJobId.value = job.job_id;
  try {
    await retryJob(job.job_id);
    await loadDlq(dlqOffset.value);
    await listBatches()
      .then((result) => {
        if (!disposed) batches.value = result.batches;
      })
      .catch(() => undefined);
    if (selectedId.value === job.batch_id) {
      // A completed batch gets a new generation after replay; re-open SSE
      // because the previous stream was closed on its batch_done event.
      connect(job.batch_id);
      await loadDetail(job.batch_id);
    }
  } catch (exc) {
    if (!disposed) dlqError.value = describeError(exc);
  } finally {
    if (!disposed) replayingJobId.value = null;
  }
}

function applyEvent(batchId: string, event: StreamEvent): void {
  if (disposed || selectedId.value !== batchId) return;
  events.value = [{ key: ++eventKey, at: Date.now(), event }, ...events.value].slice(0, 80);

  if (event.type === "batch_snapshot") {
    if (detail.value?.batch_id === batchId) {
      detail.value = { ...detail.value, counts: event.counts };
    }
    batches.value = batches.value.map((item) =>
      item.batch_id === batchId ? { ...item, counts: event.counts } : item,
    );
    return;
  }

  if (event.type === "job_finished") {
    if (detail.value) {
      const updated = detail.value.jobs.map((job) =>
        job.job_id === event.job_id
          ? {
              ...job,
              status: event.status,
              execution_status: event.execution_status ?? job.execution_status,
              label: event.label ?? null,
              error_code: event.error_code ?? job.error_code,
              updated_at: new Date().toISOString(),
            }
          : job,
      );
      detail.value = { ...detail.value, jobs: updated };
    }
    scheduleRefresh(batchId);
    return;
  }

  if (event.type === "job_cancelled") {
    if (detail.value) {
      const updated = detail.value.jobs.map((job) =>
        job.job_id === event.job_id
          ? { ...job, status: "cancelled" as const, updated_at: new Date().toISOString() }
          : job,
      );
      detail.value = { ...detail.value, jobs: updated };
    }
    scheduleRefresh(batchId);
    return;
  }

  if (event.type === "interrupted_recovered") {
    scheduleRefresh(batchId);
    return;
  }

  if (event.type === "batch_done") {
    const currentGeneration =
      detail.value?.batch_generation ?? selected.value?.batch_generation;
    if (
      event.batch_generation !== undefined &&
      currentGeneration !== undefined &&
      event.batch_generation !== currentGeneration
    ) {
      // A stale generation's terminal notification must not close the stream.
      return;
    }
    // Close the real EventSource so the browser cannot auto-reconnect.
    disposeStream?.();
    disposeStream = null;
    if (streamState.value !== "closed") streamState.value = "closed";
    scheduleRefresh(batchId);
  }
}

function openInWorkbench(): void {
  if (!selected.value) return;
  focusBatch(selected.value);
  emit("open-workbench");
}

function toggleJob(job: Job): void {
  expandedJobId.value = expandedJobId.value === job.job_id ? null : job.job_id;
}

function refresh(): void {
  void loadList(selectedId.value);
  if (selectedId.value) void loadDetail(selectedId.value);
}

onMounted(() => {
  void loadList();
  void loadDlq(0);
  listTimer = window.setInterval(() => {
    if (!selectedId.value) return;
    void listBatches()
      .then((result) => {
        if (!disposed) batches.value = result.batches;
      })
      .catch(() => undefined);
  }, 10000);
});

onBeforeUnmount(() => {
  disposed = true;
  disposeStream?.();
  disposeStream = null;
  if (refreshTimer !== undefined) window.clearTimeout(refreshTimer);
  if (listTimer !== undefined) window.clearInterval(listTimer);
});
</script>

<template>
  <div class="queue">
    <div class="queue-head">
      <div>
        <h2>批次队列</h2>
        <p class="muted">实时观察任务调度、Token 消耗与失败分布。选择批次查看事件流。</p>
      </div>
      <div class="queue-actions">
        <label class="field-inline admin-token-field">
          <span class="muted tiny">管理员令牌</span>
          <input
            v-model="adminToken"
            type="password"
            class="input input-sm"
            autocomplete="off"
            aria-label="管理员 Bearer 令牌"
            placeholder="AUDIT_ADMIN_TOKEN"
          />
          <button type="button" class="btn btn-sm" @click="saveAdminToken">
            {{ adminTokenSaved ? "已保存" : "保存令牌" }}
          </button>
        </label>
        <button type="button" class="btn btn-sm" :disabled="listLoading" @click="refresh">刷新</button>
        <button type="button" class="btn btn-sm" :disabled="dlqLoading" @click="loadDlq(dlqOffset)">刷新 DLQ</button>
        <button type="button" class="btn btn-sm btn-primary" :disabled="!selected" @click="openInWorkbench">
          在工作台打开
        </button>
      </div>
    </div>

    <p v-if="listError" class="form-error" role="alert">{{ listError }}</p>

    <div v-if="listLoading && !batches.length" class="skeleton skeleton-block" style="height: 300px" aria-busy="true" />

    <section v-else-if="!batches.length" class="empty">
      <strong>队列是空的</strong>
      <p>在审核工作台新建批次或载入演示数据后，批次会出现在这里。</p>
      <button type="button" class="btn btn-primary" @click="emit('open-workbench')">前往审核工作台</button>
    </section>

    <div v-else class="queue-layout">
      <aside class="batch-rail" aria-label="批次列表">
        <button
          v-for="item in batches"
          :key="item.batch_id"
          type="button"
          class="batch-card"
          :class="{ selected: item.batch_id === selectedId }"
          :aria-current="item.batch_id === selectedId ? 'true' : undefined"
          @click="selectBatch(item.batch_id)"
        >
          <span class="batch-card-top">
            <span class="batch-name truncate">{{ item.name }}</span>
            <span class="chip chip-outline mode-chip">{{ item.mode }}</span>
          </span>
          <span class="batch-meta muted">
            <span class="mono">{{ formatTime(item.created_at) }}</span>
            <span>{{ item.total_jobs }} 个任务</span>
          </span>
          <span class="batch-counts">
            <span v-if="item.counts.queued" class="tally queued">排队 {{ item.counts.queued }}</span>
            <span v-if="item.counts.running" class="tally running">执行 {{ item.counts.running }}</span>
            <span v-if="item.counts.completed" class="tally completed">完成 {{ item.counts.completed }}</span>
            <span v-if="item.counts.failed" class="tally failed">失败 {{ item.counts.failed }}</span>
            <span v-if="item.counts.cancelled" class="tally cancelled">取消 {{ item.counts.cancelled }}</span>
            <span v-if="!item.counts.queued && !item.counts.running && !item.counts.completed && !item.counts.failed && !item.counts.cancelled" class="tally">
              尚无进展
            </span>
          </span>
        </button>
      </aside>

      <section class="queue-main" aria-label="批次详情">
        <header class="batch-head">
          <div>
            <h3>{{ selected?.name ?? "选择一个批次" }}</h3>
            <p class="muted mono batch-sub">
              {{ selected?.batch_id }}
              <span v-if="selected?.artifact_sha256"> · {{ shortSha(selected.artifact_sha256) }}</span>
            </p>
          </div>
          <span class="status-chip" :data-state="streamTone">
            <span class="dot" aria-hidden="true" />
            {{ streamLabel }}
          </span>
        </header>

        <div v-if="counts" class="metric-strip">
          <dl class="metric">
            <dt>排队</dt>
            <dd class="mono">{{ counts.queued }}</dd>
          </dl>
          <dl class="metric">
            <dt>执行中</dt>
            <dd class="mono">{{ counts.running }}</dd>
          </dl>
          <dl class="metric">
            <dt>完成</dt>
            <dd class="mono">{{ counts.completed }}</dd>
          </dl>
          <dl class="metric">
            <dt>失败</dt>
            <dd class="mono">{{ counts.failed }}</dd>
          </dl>
          <dl class="metric">
            <dt>协议错误</dt>
            <dd class="mono">{{ counts.execution_errors }}</dd>
          </dl>
          <dl v-if="metrics" class="metric">
            <dt>Tokens</dt>
            <dd class="mono">{{ formatTokens(metrics.total_tokens) }}</dd>
          </dl>
          <dl v-if="metrics" class="metric">
            <dt>缓存命中</dt>
            <dd class="mono">{{ formatPercent(metrics.cache_hit_rate) }}</dd>
          </dl>
          <dl v-if="metrics" class="metric">
            <dt>P50 / P95</dt>
            <dd class="mono">
              {{ formatDuration(metrics.latency_p50_ms) }} / {{ formatDuration(metrics.latency_p95_ms) }}
            </dd>
          </dl>
        </div>

        <p v-if="detailError" class="form-error" role="alert">{{ detailError }}</p>

        <section class="panel dlq-panel" aria-label="死信队列">
          <div class="panel-head">
            <h3>死信队列 (DLQ)</h3>
            <span class="muted tiny">{{ dlqJobs.length }} 条 · 偏移 {{ dlqOffset }}</span>
            <span class="dlq-pager">
              <button type="button" class="btn btn-sm" :disabled="dlqLoading || dlqOffset === 0" @click="dlqPreviousPage">上一页</button>
              <button type="button" class="btn btn-sm" :disabled="dlqLoading || dlqJobs.length < DLQ_PAGE_SIZE" @click="dlqNextPage">下一页</button>
            </span>
          </div>
          <p v-if="dlqError" class="form-error" role="alert">{{ dlqError }}</p>
          <div class="table-wrap">
            <table class="table">
              <thead>
                <tr>
                  <th scope="col">任务</th>
                  <th scope="col">错误码</th>
                  <th scope="col" class="num">代次 / 重试</th>
                  <th scope="col">操作</th>
                </tr>
              </thead>
              <tbody>
                <tr v-for="dlq in dlqJobs" :key="dlq.job_id">
                  <td class="mono">{{ shortId(dlq.job_id, 16, 8) }}</td>
                  <td class="mono">{{ dlq.error_code ?? "—" }}</td>
                  <td class="num mono">{{ dlq.generation }} / {{ dlq.retry_count }}</td>
                  <td>
                    <button
                      type="button"
                      class="btn btn-sm"
                      :disabled="replayingJobId === dlq.job_id"
                      @click="replayJob(dlq)"
                    >
                      {{ replayingJobId === dlq.job_id ? "重放中…" : "重放" }}
                    </button>
                  </td>
                </tr>
                <tr v-if="!dlqJobs.length">
                  <td colspan="4" class="no-rows">暂无死信任务。</td>
                </tr>
              </tbody>
            </table>
          </div>
        </section>

        <div v-if="detailLoading && !detail" class="skeleton skeleton-block" style="height: 200px" aria-busy="true" />

        <div v-else class="queue-grid">
          <section class="panel events-panel" aria-label="实时事件">
            <div class="panel-head">
              <h3>实时事件</h3>
              <span class="muted tiny">最近 {{ events.length }} 条</span>
            </div>
            <ol class="event-log" role="log" aria-label="批次事件流">
              <li v-for="entry in events" :key="entry.key" class="event-row">
                <span class="event-time mono">{{ clock(entry.at) }}</span>
                <span class="event-body">
                  <span class="event-label">{{ streamEventLabel(entry.event) }}</span>
                  <span v-if="streamEventDetail(entry.event)" class="event-detail muted truncate">
                    {{ streamEventDetail(entry.event) }}
                  </span>
                </span>
              </li>
              <li v-if="!events.length" class="event-empty muted">
                {{ running ? "正在等待任务事件…" : "暂无事件。新批次开始执行后会实时出现在这里。" }}
              </li>
            </ol>
          </section>

          <section class="panel jobs-panel" aria-label="批次任务">
            <div class="panel-head">
              <h3>任务</h3>
              <span class="muted tiny">{{ jobs.length }} 条</span>
            </div>
            <div class="table-wrap">
              <table class="table">
                <thead>
                  <tr>
                    <th scope="col">审核单元</th>
                    <th scope="col">状态</th>
                    <th scope="col">结论</th>
                    <th scope="col" class="num">优先级</th>
                    <th scope="col" class="num">耗时</th>
                    <th scope="col" class="num">Tokens</th>
                  </tr>
                </thead>
                <tbody>
                  <template v-for="job in jobs" :key="job.job_id">
                    <tr class="job-row" @click="toggleJob(job)">
                      <td>
                        <button
                          type="button"
                          class="job-toggle mono truncate"
                          :aria-expanded="expandedJobId === job.job_id"
                          @click.stop="toggleJob(job)"
                        >
                          {{ shortId(job.audit_unit_id, 12, 6) }}
                        </button>
                      </td>
                      <td>
                        <span class="status-chip" :data-state="jobStatusTone(job.status)">
                          {{ jobStatusLabel(job.status) }}
                        </span>
                      </td>
                      <td>{{ labelLabel(job.label) }}</td>
                      <td class="num mono">{{ job.priority ?? 5 }}</td>
                      <td class="num mono">{{ formatDuration(job.latency_ms) }}</td>
                      <td class="num mono">{{ formatTokens(job.total_tokens) }}</td>
                    </tr>
                    <tr v-if="expandedJobId === job.job_id" class="job-detail-row">
                      <td colspan="6">
                        <dl class="kv">
                          <dt>规则</dt>
                          <dd class="mono">{{ job.rule_id }} · {{ job.rule_version }}</dd>
                          <dt>执行态</dt>
                          <dd>
                            {{ job.execution_status === "error" ? "协议错误" : job.execution_status ?? "—" }}
                          </dd>
                          <dt>适用性</dt>
                          <dd>{{ job.applicability ?? "—" }}</dd>
                          <dt>尝试次数</dt>
                          <dd class="mono">{{ job.attempt_count }}</dd>
                          <dt>优先级 / 代次 / 重试</dt>
                          <dd class="mono">{{ job.priority ?? 5 }} / {{ job.generation ?? 1 }} / {{ job.retry_count ?? 0 }}</dd>
                          <dt v-if="job.dead_lettered">死信</dt>
                          <dd v-if="job.dead_lettered">
                            <button
                              type="button"
                              class="btn btn-sm"
                              :disabled="replayingJobId === job.job_id"
                              @click.stop="replayJob(job)"
                            >
                              重放任务
                            </button>
                          </dd>
                          <dt>Trace 复用</dt>
                          <dd>{{ job.cache_hit ? "是" : "否" }}</dd>
                          <dt>更新时间</dt>
                          <dd class="mono">{{ formatTime(job.updated_at) }}</dd>
                          <dt>任务 ID</dt>
                          <dd class="mono">{{ job.job_id }}</dd>
                          <dt v-if="job.error_code">错误码</dt>
                          <dd v-if="job.error_code" class="mono">{{ job.error_code }}</dd>
                        </dl>
                      </td>
                    </tr>
                  </template>
                  <tr v-if="!jobs.length">
                    <td colspan="6" class="no-rows">批次暂无任务。</td>
                  </tr>
                </tbody>
              </table>
            </div>
          </section>
        </div>
      </section>
    </div>
  </div>
</template>

<style scoped>
.queue {
  display: flex;
  flex-direction: column;
  gap: 16px;
}

.queue-head {
  display: flex;
  flex-wrap: wrap;
  align-items: flex-end;
  justify-content: space-between;
  gap: 12px;
}

.queue-head h2 {
  font-size: var(--text-lg);
  font-weight: 650;
}

.queue-head p {
  margin-top: 2px;
  font-size: var(--text-sm);
}

.queue-actions {
  display: flex;
  gap: 8px;
}

.queue-layout {
  display: grid;
  grid-template-columns: 300px minmax(0, 1fr);
  gap: 16px;
  align-items: start;
}

.batch-rail {
  display: flex;
  flex-direction: column;
  gap: 8px;
  max-height: 720px;
  overflow-y: auto;
  padding-right: 2px;
}

.batch-card {
  display: flex;
  flex-direction: column;
  gap: 6px;
  width: 100%;
  padding: 12px;
  border: 1px solid var(--border);
  border-radius: var(--radius-md);
  background: var(--surface);
  text-align: left;
  cursor: pointer;
  transition: border-color var(--motion-fast) ease, background var(--motion-fast) ease;
}

.batch-card:hover {
  border-color: var(--border-strong);
  background: var(--sunken);
}

.batch-card.selected {
  border-color: var(--accent);
  background: var(--accent-weak);
}

.batch-card-top {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 8px;
}

.batch-name {
  font-size: var(--text-sm);
  font-weight: 600;
}

.mode-chip {
  flex: none;
  font-size: 10px;
}

.batch-meta {
  display: flex;
  justify-content: space-between;
  gap: 8px;
  font-size: var(--text-xs);
}

.batch-counts {
  display: flex;
  flex-wrap: wrap;
  gap: 4px 8px;
  font-size: 11px;
}

.tally {
  color: var(--muted);
}

.tally.queued {
  color: var(--status-queued-ink);
}

.tally.running {
  color: var(--status-running-ink);
}

.tally.completed {
  color: var(--status-completed-ink);
}

.tally.failed {
  color: var(--status-failed-ink);
}

.tally.cancelled {
  color: var(--status-cancelled-ink);
}

.queue-main {
  display: flex;
  flex-direction: column;
  gap: 14px;
  min-width: 0;
}

.batch-head {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 10px;
}

.batch-head h3 {
  font-size: var(--text-md);
  font-weight: 650;
}

.batch-sub {
  margin-top: 2px;
  font-size: 11px;
}

.queue-grid {
  display: grid;
  grid-template-columns: minmax(0, 0.9fr) minmax(0, 1.1fr);
  gap: 16px;
  align-items: start;
}

.events-panel,
.jobs-panel {
  min-width: 0;
}

.tiny {
  font-size: 11px;
}

.event-log {
  display: flex;
  flex-direction: column;
  max-height: 520px;
  overflow-y: auto;
  padding: 4px 0;
  list-style: none;
}

.event-row {
  display: flex;
  gap: 10px;
  padding: 6px 14px;
  border-bottom: 1px solid var(--border);
  font-size: var(--text-xs);
}

.event-row:last-child {
  border-bottom: 0;
}

.event-time {
  flex: none;
  color: var(--muted);
  font-size: 11px;
}

.event-body {
  display: flex;
  flex-direction: column;
  gap: 1px;
  min-width: 0;
}

.event-label {
  font-weight: 600;
}

.event-detail {
  font-size: 11px;
}

.event-empty {
  padding: 18px 14px;
  font-size: var(--text-xs);
}

.jobs-panel .table-wrap {
  max-height: 520px;
}

.job-row {
  cursor: pointer;
}

.job-row:hover {
  background: var(--sunken);
}

.job-toggle {
  padding: 0;
  border: 0;
  background: none;
  color: var(--ink);
  font-size: var(--text-xs);
  text-align: left;
  cursor: pointer;
}

.job-toggle:hover {
  color: var(--accent);
}

.job-detail-row td {
  padding: 10px 14px 14px;
  background: #fbfdfc;
}

.job-detail-row .kv {
  grid-template-columns: 90px minmax(0, 1fr);
}

.no-rows {
  padding: 22px 12px;
  color: var(--muted);
  text-align: center;
}

@media (max-width: 1180px) {
  .queue-layout {
    grid-template-columns: minmax(0, 1fr);
  }

  .batch-rail {
    flex-direction: row;
    max-height: none;
    overflow-x: auto;
  }

  .batch-card {
    flex: 0 0 260px;
  }

  .queue-grid {
    grid-template-columns: minmax(0, 1fr);
  }
}
</style>
