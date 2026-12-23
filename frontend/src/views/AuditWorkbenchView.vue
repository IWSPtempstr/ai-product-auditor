<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, ref } from "vue";
import EvidenceViewer from "../components/EvidenceViewer.vue";
import TraceTimeline from "../components/TraceTimeline.vue";
import UploadBatchDrawer from "../components/UploadBatchDrawer.vue";
import {
  cancelJob,
  createPreset,
  describeError,
  getBatch,
  getJob,
  listBatches,
  retryJob,
  type BatchCreated,
  type BatchDetail,
  type BatchSummary,
  type Job,
  type JobDetail,
} from "../api/client";
import { focusedBatchId, notify } from "../store";
import {
  applicabilityLabel,
  formatDuration,
  formatTime,
  formatTokens,
  jobStatusLabel,
  jobStatusTone,
  labelLabel,
  shortId,
} from "../ui";

type StatusFilter = "all" | Job["status"];

const STATUS_FILTERS: Array<{ key: StatusFilter; label: string }> = [
  { key: "all", label: "全部" },
  { key: "queued", label: "排队中" },
  { key: "running", label: "执行中" },
  { key: "completed", label: "已完成" },
  { key: "failed", label: "失败" },
  { key: "cancelled", label: "已取消" },
];

const batches = ref<BatchSummary[]>([]);
const batchesLoading = ref(false);
const batchesError = ref("");
const selectedBatchId = ref<string | null>(null);
const batch = ref<BatchDetail | null>(null);
const batchLoading = ref(false);
const batchError = ref("");

const selectedJobId = ref<string | null>(null);
const detail = ref<JobDetail | null>(null);
const detailLoading = ref(false);
const detailError = ref("");

const statusFilter = ref<StatusFilter>("all");
const query = ref("");
const drawerOpen = ref(false);
const pendingAction = ref<"cancel" | "retry" | null>(null);
const actionBusy = ref(false);
const demoBusy = ref(false);
const demoPriority = ref<number | string>(5);

let pollTimer: number | undefined;
let tick = 0;
let jobRequest = 0;
let disposed = false;

const jobs = computed(() => batch.value?.jobs ?? []);

const filteredJobs = computed(() => {
  const needle = query.value.trim().toLowerCase();
  return jobs.value.filter((job) => {
    if (statusFilter.value !== "all" && job.status !== statusFilter.value) return false;
    if (!needle) return true;
    return (
      job.audit_unit_id.toLowerCase().includes(needle) ||
      job.rule_id.toLowerCase().includes(needle) ||
      job.job_id.toLowerCase().includes(needle)
    );
  });
});

const counts = computed(() => batch.value?.counts ?? null);

const activeJobs = computed(
  () => (counts.value ? counts.value.queued + counts.value.running : 0),
);

const selectedJob = computed<Job | null>(
  () => jobs.value.find((job) => job.job_id === selectedJobId.value) ?? null,
);

const selectedPrediction = computed(() => detail.value?.prediction ?? null);

const selectedMaterials = computed(() => detail.value?.materials ?? []);

const selectedEvidence = computed(() => {
  const evidence = selectedPrediction.value?.evidence;
  return Array.isArray(evidence) ? evidence : [];
});

const selectedTraces = computed(() => {
  if (!detail.value) return [];
  if (detail.value.traces?.length) return detail.value.traces;
  return detail.value.trace ? [detail.value.trace] : [];
});

const protocolError = computed(
  () => selectedJob.value?.execution_status === "error",
);

const canCancel = computed(
  () => selectedJob.value?.status === "queued" || selectedJob.value?.status === "running",
);

const canRetry = computed(
  () => selectedJob.value?.status === "failed" || selectedJob.value?.status === "cancelled",
);

const filterCounts = computed<Record<string, number>>(() => {
  const result: Record<string, number> = { all: jobs.value.length };
  for (const job of jobs.value) {
    result[job.status] = (result[job.status] ?? 0) + 1;
  }
  return result;
});

async function loadBatches(preferred?: string | null): Promise<void> {
  batchesLoading.value = true;
  try {
    const result = await listBatches();
    if (disposed) return;
    batches.value = result.batches;
    batchesError.value = "";
    const target =
      preferred ??
      selectedBatchId.value ??
      focusedBatchId.value ??
      result.batches[0]?.batch_id ??
      null;
    if (target === focusedBatchId.value) focusedBatchId.value = null;
    if (target) {
      await selectBatch(target);
    } else {
      selectedBatchId.value = null;
      batch.value = null;
    }
  } catch (exc) {
    if (!disposed) batchesError.value = describeError(exc);
  } finally {
    if (!disposed) batchesLoading.value = false;
  }
}

async function selectBatch(batchId: string): Promise<void> {
  if (selectedBatchId.value !== batchId) {
    selectedBatchId.value = batchId;
    batch.value = null;
    selectedJobId.value = null;
    detail.value = null;
    detailError.value = "";
  }
  await loadBatch();
}

async function loadBatch(): Promise<void> {
  const batchId = selectedBatchId.value;
  if (!batchId) return;
  if (!batch.value) batchLoading.value = true;
  try {
    const result = await getBatch(batchId);
    if (disposed || selectedBatchId.value !== batchId) return;
    batch.value = result;
    batchError.value = "";
    ensureJobSelection(result.jobs);
  } catch (exc) {
    if (disposed) return;
    batchError.value = describeError(exc);
  } finally {
    if (!disposed) batchLoading.value = false;
  }
}

function ensureJobSelection(list: Job[]): void {
  if (!list.length) {
    selectedJobId.value = null;
    detail.value = null;
    return;
  }
  const current = list.find((job) => job.job_id === selectedJobId.value);
  if (current) {
    if (!detail.value && !detailLoading.value) {
      void loadDetail(current.job_id);
    }
    return;
  }
  selectedJobId.value = list[0].job_id;
  void loadDetail(list[0].job_id);
}

async function loadDetail(jobId: string): Promise<void> {
  const request = ++jobRequest;
  detailLoading.value = true;
  detailError.value = "";
  try {
    const result = await getJob(jobId);
    if (disposed || request !== jobRequest) return;
    detail.value = result;
  } catch (exc) {
    if (disposed || request !== jobRequest) return;
    detail.value = null;
    detailError.value = describeError(exc);
  } finally {
    if (!disposed && request === jobRequest) detailLoading.value = false;
  }
}

function selectJob(jobId: string): void {
  if (selectedJobId.value === jobId) return;
  pendingAction.value = null;
  selectedJobId.value = jobId;
  detail.value = null;
  void loadDetail(jobId);
}

function selectStatus(key: StatusFilter): void {
  statusFilter.value = key;
}

function refresh(): void {
  void loadBatches(selectedBatchId.value);
  if (selectedJobId.value) void loadDetail(selectedJobId.value);
}

async function act(): Promise<void> {
  const job = selectedJob.value;
  const action = pendingAction.value;
  if (!job || !action) return;
  actionBusy.value = true;
  try {
    const response = action === "cancel" ? await cancelJob(job.job_id) : await retryJob(job.job_id);
    notify("success", action === "cancel" ? "已请求取消任务。" : "任务已重新入队。");
    pendingAction.value = null;
    await loadBatch();
    void loadDetail(response.job.job_id || job.job_id);
  } catch (exc) {
    notify("error", describeError(exc));
  } finally {
    actionBusy.value = false;
  }
}

async function loadDemo(): Promise<void> {
  if (demoBusy.value) return;
  const raw = typeof demoPriority.value === "number" ? String(demoPriority.value) : demoPriority.value.trim();
  if (!/^\d{1,2}$/.test(raw) || Number(raw) < 0 || Number(raw) > 10) {
    notify("error", "优先级必须是 0 到 10 的整数。");
    return;
  }
  demoBusy.value = true;
  try {
    const created = await createPreset({ preset: "demo", priority: Number(raw) });
    notify("success", `演示批次已创建，共 ${created.total_jobs} 个任务。`);
    await loadBatches(created.batch_id);
  } catch (exc) {
    notify("error", describeError(exc));
  } finally {
    demoBusy.value = false;
  }
}

function onCreated(created: BatchCreated): void {
  void loadBatches(created.batch_id);
}

function onDrawerClose(): void {
  drawerOpen.value = false;
}

async function poll(): Promise<void> {
  if (disposed) return;
  tick += 1;
  if (tick % 4 === 0) {
    try {
      const result = await listBatches();
      if (!disposed) batches.value = result.batches;
    } catch {
      // transient list errors are surfaced by the explicit refresh path
    }
  }
  if (activeJobs.value > 0) {
    await loadBatch();
    if (selectedJobId.value && !detailLoading.value) {
      await loadDetail(selectedJobId.value);
    }
  }
}

onMounted(() => {
  void loadBatches();
  pollTimer = window.setInterval(() => void poll(), 2500);
});

onBeforeUnmount(() => {
  disposed = true;
  jobRequest += 1;
  if (pollTimer !== undefined) window.clearInterval(pollTimer);
});
</script>

<template>
  <div class="workbench">
    <section class="toolbar" aria-label="批次工具">
      <div class="toolbar-main">
        <div class="field batch-field">
          <label class="field-label" for="batch-select">当前批次</label>
          <select
            id="batch-select"
            class="select"
            :value="selectedBatchId ?? ''"
            :disabled="batchesLoading || !batches.length"
            @change="selectBatch(($event.target as HTMLSelectElement).value)"
          >
            <option v-if="!batches.length" value="">暂无批次</option>
            <option v-for="item in batches" :key="item.batch_id" :value="item.batch_id">
              {{ item.name }} · {{ item.total_jobs }} 个任务 · {{ formatTime(item.created_at) }}
            </option>
          </select>
        </div>
        <div class="toolbar-actions">
          <label class="field-inline priority-inline">
            <span class="muted tiny">优先级</span>
            <input
              v-model="demoPriority"
              class="input input-sm mono"
              type="number"
              min="0"
              max="10"
              step="1"
              inputmode="numeric"
              aria-label="演示批次优先级"
            />
          </label>
          <button type="button" class="btn btn-primary" @click="drawerOpen = true">新建批次</button>
          <button type="button" class="btn" :disabled="demoBusy" @click="loadDemo">
            <span v-if="demoBusy" class="spinner" aria-hidden="true" />
            载入演示
          </button>
          <button type="button" class="btn btn-ghost" @click="refresh">刷新</button>
        </div>
      </div>
      <p v-if="batchesError" class="form-error" role="alert">{{ batchesError }}</p>
    </section>

    <div v-if="batchesLoading && !batches.length" class="stack" aria-busy="true">
      <div class="skeleton skeleton-line" style="width: 260px" />
      <div class="skeleton skeleton-block" style="height: 220px" />
    </div>

    <section v-else-if="!batches.length" class="empty">
      <strong>还没有审核批次</strong>
      <p>
        上传包含 <span class="mono">tasks.jsonl</span> 的资料包，或录入一条带图材料。想先看看效果，可以直接载入内置演示数据。
      </p>
      <div class="empty-actions">
        <button type="button" class="btn btn-primary" @click="drawerOpen = true">新建批次</button>
        <button type="button" class="btn" :disabled="demoBusy" @click="loadDemo">载入演示数据</button>
      </div>
    </section>

    <template v-else>
      <div v-if="batch" class="metric-strip" aria-label="批次状态统计">
        <dl class="metric">
          <dt>任务总数</dt>
          <dd class="mono">{{ batch.total_jobs }}</dd>
        </dl>
        <dl class="metric">
          <dt>排队</dt>
          <dd class="mono">{{ counts?.queued ?? 0 }}</dd>
        </dl>
        <dl class="metric">
          <dt>执行中</dt>
          <dd class="mono">{{ counts?.running ?? 0 }}</dd>
        </dl>
        <dl class="metric">
          <dt>已完成</dt>
          <dd class="mono">{{ counts?.completed ?? 0 }}</dd>
        </dl>
        <dl class="metric">
          <dt>失败</dt>
          <dd class="mono">{{ counts?.failed ?? 0 }}</dd>
        </dl>
        <dl class="metric">
          <dt>已取消</dt>
          <dd class="mono">{{ counts?.cancelled ?? 0 }}</dd>
        </dl>
        <dl class="metric">
          <dt>协议错误</dt>
          <dd class="mono">{{ counts?.execution_errors ?? 0 }}</dd>
        </dl>
      </div>

      <p v-if="batchError" class="form-error" role="alert">{{ batchError }}</p>

      <div v-if="batchLoading && !batch" class="stack" aria-busy="true">
        <div class="skeleton skeleton-block" style="height: 260px" />
      </div>

      <div v-else-if="batch" class="layout">
        <section class="panel jobs" aria-label="任务列表">
          <div class="panel-head">
            <div>
              <h2>任务</h2>
              <p>{{ filteredJobs.length }} / {{ jobs.length }} 个任务</p>
            </div>
            <div class="filters">
              <button
                v-for="filter in STATUS_FILTERS"
                :key="filter.key"
                type="button"
                class="chip filter-chip"
                :class="{ active: statusFilter === filter.key }"
                :aria-pressed="statusFilter === filter.key"
                @click="selectStatus(filter.key)"
              >
                {{ filter.label }}
                <span class="filter-count mono">{{ filterCounts[filter.key] ?? 0 }}</span>
              </button>
            </div>
          </div>
          <div class="search-row">
            <input
              v-model="query"
              class="input search"
              type="search"
              placeholder="搜索审核单元、规则或任务 ID"
              aria-label="搜索任务"
            />
          </div>
          <div class="table-wrap job-table-wrap">
            <table class="table job-table">
              <thead>
                <tr>
                  <th scope="col">审核单元</th>
                  <th scope="col">规则</th>
                  <th scope="col">状态</th>
                  <th scope="col">结论</th>
                  <th scope="col" class="num">耗时</th>
                  <th scope="col" class="num">Tokens</th>
                </tr>
              </thead>
              <tbody>
                <tr
                  v-for="job in filteredJobs"
                  :key="job.job_id"
                  :class="{ selected: job.job_id === selectedJobId }"
                  :aria-current="job.job_id === selectedJobId ? 'true' : undefined"
                >
                  <td>
                    <button type="button" class="job-link mono truncate" @click="selectJob(job.job_id)">
                      {{ shortId(job.audit_unit_id, 12, 6) }}
                    </button>
                  </td>
                  <td>
                    <span class="mono">{{ job.rule_id }}</span>
                    <span class="muted mono rule-version">{{ job.rule_version }}</span>
                  </td>
                  <td>
                    <span class="status-chip" :data-state="jobStatusTone(job.status)">
                      {{ jobStatusLabel(job.status) }}
                    </span>
                    <span
                      v-if="job.execution_status === 'error'"
                      class="err-mark"
                      title="协议执行失败"
                    >
                      !
                    </span>
                  </td>
                  <td>
                    <span v-if="job.status === 'completed'" class="label-text">{{ labelLabel(job.label) }}</span>
                    <span v-else class="muted">—</span>
                  </td>
                  <td class="num mono">{{ formatDuration(job.latency_ms) }}</td>
                  <td class="num mono">{{ formatTokens(job.total_tokens) }}</td>
                </tr>
                <tr v-if="!filteredJobs.length">
                  <td colspan="6" class="no-rows">
                    当前筛选条件下没有任务。
                    <button type="button" class="link-like" @click="statusFilter = 'all'; query = ''">
                      清除筛选
                    </button>
                  </td>
                </tr>
              </tbody>
            </table>
          </div>
        </section>

        <section v-if="selectedJob" class="panel detail" aria-label="任务详情">
          <div class="panel-head">
            <div class="detail-title">
              <h2 class="mono truncate">{{ selectedJob.audit_unit_id }}</h2>
              <p>
                <span class="mono">{{ selectedJob.rule_id }} · {{ selectedJob.rule_version }}</span>
                <span class="muted"> · {{ shortId(selectedJob.job_id, 10, 6) }}</span>
              </p>
            </div>
            <div class="panel-actions">
              <span class="status-chip" :data-state="jobStatusTone(selectedJob.status)">
                {{ jobStatusLabel(selectedJob.status) }}
              </span>
              <template v-if="pendingAction">
                <button type="button" class="btn btn-sm btn-danger" :disabled="actionBusy" @click="act">
                  <span v-if="actionBusy" class="spinner" aria-hidden="true" />
                  确认{{ pendingAction === "cancel" ? "取消" : "重试" }}
                </button>
                <button type="button" class="btn btn-sm btn-ghost" :disabled="actionBusy" @click="pendingAction = null">
                  返回
                </button>
              </template>
              <template v-else>
                <button
                  v-if="canCancel"
                  type="button"
                  class="btn btn-sm"
                  @click="pendingAction = 'cancel'"
                >
                  取消任务
                </button>
                <button
                  v-if="canRetry"
                  type="button"
                  class="btn btn-sm"
                  @click="pendingAction = 'retry'"
                >
                  重试任务
                </button>
              </template>
            </div>
          </div>

          <div class="panel-body detail-body">
            <dl class="kv meta">
              <dt>适用性</dt>
              <dd>{{ applicabilityLabel(selectedJob.applicability) }}</dd>
              <dt>执行态</dt>
              <dd>
                {{ selectedJob.execution_status === "error" ? "协议错误" : selectedJob.execution_status ?? "—" }}
              </dd>
              <dt>尝试次数</dt>
              <dd class="mono">{{ selectedJob.attempt_count }}</dd>
              <dt>耗时</dt>
              <dd class="mono">{{ formatDuration(selectedJob.latency_ms) }}</dd>
              <dt>Tokens</dt>
              <dd class="mono">
                {{ formatTokens(selectedJob.total_tokens) }}
                <span class="muted">（{{ formatTokens(selectedJob.prompt_tokens) }} + {{ formatTokens(selectedJob.completion_tokens) }}）</span>
              </dd>
              <dt>Trace 复用</dt>
              <dd>{{ selectedJob.cache_hit ? "复用既有结果" : "本次新调用" }}</dd>
              <dt>更新时间</dt>
              <dd class="mono">{{ formatTime(selectedJob.updated_at) }}</dd>
            </dl>

            <div v-if="protocolError" class="inline-note error-note" role="status">
              <strong>协议执行失败</strong>
              <span>
                错误码 <span class="mono">{{ selectedJob.error_code ?? "unknown" }}</span>。任务会保留为「已完成 + 协议错误」，
                与调度失败区分；可查看 Trace 排查后重试。
              </span>
            </div>

            <p v-if="detailError" class="form-error" role="alert">{{ detailError }}</p>

            <div v-if="detailLoading && !detail" class="stack" aria-busy="true">
              <div class="skeleton skeleton-line" style="width: 200px" />
              <div class="skeleton skeleton-block" style="height: 220px" />
            </div>

            <template v-else>
              <div class="verdict">
                <div>
                  <span class="verdict-label">审核结论</span>
                  <span
                    v-if="selectedJob.status === 'completed'"
                    class="status-chip verdict-chip"
                    :data-state="selectedJob.label === 'reject' ? 'failed' : selectedJob.label === 'pass' ? 'completed' : 'cancelled'"
                  >
                    {{ labelLabel(selectedJob.label) }}
                  </span>
                  <span v-else class="muted">等待任务结束</span>
                </div>
                <p v-if="selectedPrediction?.reason ?? selectedJob.reason" class="reason">
                  {{ selectedPrediction?.reason ?? selectedJob.reason }}
                </p>
                <p v-else class="muted reason">暂无判定理由。</p>
              </div>

              <EvidenceViewer
                :materials="selectedMaterials"
                :evidence="selectedEvidence"
                :loading="detailLoading"
              />

              <section class="trace-block" aria-label="推演链路">
                <h3>推演链路</h3>
                <TraceTimeline :traces="selectedTraces" :loading="detailLoading" />
              </section>
            </template>
          </div>
        </section>

        <section v-else-if="batch && !jobs.length" class="empty">
          <strong>批次里还没有任务</strong>
          <p>上传资料包或创建单条任务后，任务会出现在这里。</p>
        </section>

        <section v-else class="empty detail-empty">
          <strong>选择一个任务</strong>
          <p>从左侧任务列表选择一条，查看结论、证据与推演链路。</p>
        </section>
      </div>
    </template>

    <UploadBatchDrawer :open="drawerOpen" @close="onDrawerClose" @created="onCreated" />
  </div>
</template>

<style scoped>
.workbench {
  display: flex;
  flex-direction: column;
  gap: 16px;
}

.stack {
  display: flex;
  flex-direction: column;
  gap: 10px;
}

.toolbar {
  display: flex;
  flex-direction: column;
  gap: 8px;
}

.toolbar-main {
  display: flex;
  flex-wrap: wrap;
  align-items: flex-end;
  justify-content: space-between;
  gap: 12px 20px;
}

.batch-field {
  flex: 1 1 360px;
  max-width: 620px;
}

.toolbar-actions {
  display: flex;
  flex-wrap: wrap;
  gap: 8px;
}

.empty-actions {
  display: flex;
  gap: 8px;
  margin-top: 4px;
}

.layout {
  display: grid;
  grid-template-columns: minmax(0, 1fr) minmax(0, 1.15fr);
  gap: 16px;
  align-items: start;
}

.jobs {
  min-width: 0;
}

.filters {
  display: flex;
  flex-wrap: wrap;
  gap: 4px;
}

.filter-chip {
  padding: 2px 8px;
  border: 1px solid transparent;
  background: transparent;
  color: var(--muted);
  font-size: var(--text-xs);
  font-weight: 600;
  cursor: pointer;
}

.filter-chip:hover {
  background: var(--sunken);
  color: var(--ink);
}

.filter-chip.active {
  border-color: var(--border-strong);
  background: var(--surface);
  color: var(--ink);
}

.filter-count {
  font-size: 10px;
  opacity: 0.7;
}

.search-row {
  padding: 0 14px 10px;
}

.search {
  max-width: 360px;
}

.job-table-wrap {
  max-height: 620px;
}

.job-table td {
  padding: 7px 12px;
  vertical-align: middle;
}

.job-table tr.selected {
  background: var(--accent-weak);
}

.job-table tbody tr:hover {
  background: var(--sunken);
}

.job-table tr.selected:hover {
  background: var(--accent-weak);
}

.job-link {
  max-width: 220px;
  padding: 0;
  border: 0;
  background: none;
  color: var(--ink);
  font-size: var(--text-xs);
  text-decoration: underline;
  text-decoration-color: transparent;
  text-underline-offset: 2px;
  cursor: pointer;
}

.job-link:hover,
.job-link:focus-visible {
  color: var(--accent);
  text-decoration-color: currentColor;
}

.rule-version {
  margin-left: 4px;
  font-size: 10px;
}

.err-mark {
  display: inline-flex;
  align-items: center;
  justify-content: center;
  width: 15px;
  height: 15px;
  margin-left: 4px;
  border-radius: 50%;
  background: var(--status-failed-ink);
  color: #fff;
  font-size: 10px;
  font-weight: 700;
  vertical-align: middle;
}

.label-text {
  font-size: var(--text-xs);
  font-weight: 600;
}

.no-rows {
  padding: 24px 12px;
  color: var(--muted);
  text-align: center;
}

.link-like {
  padding: 0;
  border: 0;
  background: none;
  color: var(--accent);
  font-size: inherit;
  text-decoration: underline;
  text-underline-offset: 2px;
  cursor: pointer;
}

.detail {
  min-width: 0;
}

.detail-title h2 {
  font-size: var(--text-sm);
  font-weight: 650;
  max-width: 420px;
}

.detail-title p {
  margin-top: 2px;
  display: flex;
  flex-wrap: wrap;
  gap: 2px;
  font-size: var(--text-xs);
}

.detail-body {
  display: flex;
  flex-direction: column;
  gap: 18px;
}

.meta {
  padding: 10px 12px;
  border: 1px solid var(--border);
  border-radius: var(--radius-md);
  background: #fbfdfc;
}

.error-note {
  background: var(--status-failed-bg);
  color: var(--status-failed-ink);
}

.verdict {
  display: flex;
  flex-direction: column;
  gap: 8px;
}

.verdict > div {
  display: flex;
  align-items: center;
  gap: 10px;
}

.verdict-label {
  color: var(--muted);
  font-size: var(--text-xs);
}

.verdict-chip {
  font-size: var(--text-sm);
}

.reason {
  font-size: var(--text-sm);
  line-height: 1.6;
  max-width: 70ch;
}

.trace-block h3 {
  margin-bottom: 8px;
  font-size: var(--text-sm);
  font-weight: 600;
}

.detail-empty {
  grid-column: 2;
}

@media (max-width: 1180px) {
  .layout {
    grid-template-columns: minmax(0, 1fr);
  }

  .detail-empty {
    grid-column: auto;
  }

  .job-table-wrap {
    max-height: 420px;
  }
}
</style>
