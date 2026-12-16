<script setup lang="ts">
import { computed, onMounted, ref, watch } from "vue";
import {
  activateCandidate,
  createEvaluation,
  describeError,
  getBatch,
  getEvaluation,
  getReleases,
  listBatches,
  rollbackRelease,
  submitFeedback,
  type ActivationResult,
  type BatchSummary,
  type Decision,
  type EvalDetail,
  type EvalResponse,
  type FeedbackItemInput,
  type FeedbackResponse,
  type Job,
  type ReleaseEvent,
  type Releases,
  type RollbackResult,
} from "../api/client";
import { notify } from "../store";
import {
  actionLabel,
  decisionLabel,
  eventLabel,
  eventTone,
  formatTime,
  probeSummary,
  shortSha,
} from "../ui";

interface FeedbackRow {
  key: number;
  packet_id: string;
  audit_unit_id: string;
  teacher_source: string;
  teacher_proposal: string;
}

const releases = ref<Releases | null>(null);
const releasesLoading = ref(false);
const releasesError = ref("");

const batches = ref<BatchSummary[]>([]);
const batchesError = ref("");
const selectedBatchId = ref<string>("");
const batchJobs = ref<Job[]>([]);
const batchJobsLoading = ref(false);

const evalResponse = ref<EvalResponse | null>(null);
const evalBusy = ref(false);
const evalError = ref("");
const evalDetails = ref<Record<string, EvalDetail>>({});
const evalDetailBusy = ref<string | null>(null);

const feedbackRows = ref<FeedbackRow[]>([]);
const feedbackId = ref("");
const feedbackBusy = ref(false);
const feedbackError = ref("");
const feedbackResult = ref<FeedbackResponse | null>(null);

const candidateId = ref("");
const confirmActivate = ref(false);
const confirmRollback = ref(false);
const activateBusy = ref(false);
const rollbackBusy = ref(false);
const actionError = ref("");
const activation = ref<ActivationResult | null>(null);
const rollback = ref<RollbackResult | null>(null);

let rowKey = 0;

const completedJobs = computed(() => batchJobs.value.filter((job) => job.status === "completed"));

const events = computed(() => (releases.value ? [...releases.value.events].reverse() : []));

const history = computed(() => (releases.value ? [...releases.value.history].reverse() : []));

function newRow(patch: Partial<FeedbackRow> = {}): FeedbackRow {
  return {
    key: ++rowKey,
    packet_id: "",
    audit_unit_id: "",
    teacher_source: "",
    teacher_proposal: "",
    ...patch,
  };
}

function pluginTitle(pluginId: string): string {
  if (pluginId === "conclusion") return "结论插件";
  if (pluginId === "evidence") return "证据插件";
  return pluginId;
}

function renderValue(value: unknown): string {
  if (value === null || value === undefined) return "—";
  if (typeof value === "number") {
    return Number.isInteger(value) ? String(value) : value.toFixed(4);
  }
  if (typeof value === "string" || typeof value === "boolean") return String(value);
  return JSON.stringify(value);
}

function metricRows(metrics: Record<string, unknown>): Array<{ key: string; value: string }> {
  return Object.entries(metrics).map(([key, value]) => ({ key, value: renderValue(value) }));
}

async function loadReleases(): Promise<void> {
  releasesLoading.value = true;
  try {
    releases.value = await getReleases();
    releasesError.value = "";
  } catch (exc) {
    releasesError.value = describeError(exc);
  } finally {
    releasesLoading.value = false;
  }
}

async function loadBatches(): Promise<void> {
  try {
    const result = await listBatches();
    batches.value = result.batches;
    batchesError.value = "";
    if (!selectedBatchId.value && result.batches.length) {
      selectedBatchId.value = result.batches[0].batch_id;
    }
  } catch (exc) {
    batchesError.value = describeError(exc);
  }
}

async function loadBatchJobs(batchId: string): Promise<void> {
  if (!batchId) {
    batchJobs.value = [];
    return;
  }
  batchJobsLoading.value = true;
  try {
    const detail = await getBatch(batchId);
    if (selectedBatchId.value === batchId) batchJobs.value = detail.jobs;
  } catch (exc) {
    if (selectedBatchId.value === batchId) {
      batchJobs.value = [];
      notify("error", describeError(exc));
    }
  } finally {
    if (selectedBatchId.value === batchId) batchJobsLoading.value = false;
  }
}

watch(selectedBatchId, (value) => {
  evalResponse.value = null;
  evalError.value = "";
  feedbackResult.value = null;
  evalDetails.value = {};
  void loadBatchJobs(value);
});

async function runEvaluation(): Promise<void> {
  if (!selectedBatchId.value) return;
  evalBusy.value = true;
  evalError.value = "";
  evalDetails.value = {};
  try {
    evalResponse.value = await createEvaluation(selectedBatchId.value, ["conclusion", "evidence"]);
    notify("success", `评估完成：${evalResponse.value.plugins.length} 个插件。`);
  } catch (exc) {
    evalResponse.value = null;
    evalError.value = describeError(exc);
  } finally {
    evalBusy.value = false;
  }
}

async function toggleEvalDetail(evalId: string): Promise<void> {
  if (evalDetails.value[evalId]) {
    const next = { ...evalDetails.value };
    delete next[evalId];
    evalDetails.value = next;
    return;
  }
  evalDetailBusy.value = evalId;
  try {
    const detail = await getEvaluation(evalId);
    evalDetails.value = { ...evalDetails.value, [evalId]: detail };
  } catch (exc) {
    notify("error", describeError(exc));
  } finally {
    evalDetailBusy.value = null;
  }
}

function prefillFeedback(): void {
  const jobs = completedJobs.value;
  if (!jobs.length) {
    notify("info", "当前批次没有已完成任务，无法自动填充。");
    return;
  }
  feedbackRows.value = jobs.map((job) =>
    newRow({
      audit_unit_id: job.audit_unit_id,
      packet_id: job.job_id.slice(0, 12),
      teacher_source: "本地人工复核",
    }),
  );
}

function addFeedbackRow(): void {
  feedbackRows.value = [...feedbackRows.value, newRow()];
}

function removeFeedbackRow(key: number): void {
  feedbackRows.value = feedbackRows.value.filter((row) => row.key !== key);
}

function parseProposal(raw: string): string | Record<string, unknown> {
  const text = raw.trim();
  if (text.startsWith("{")) {
    try {
      const parsed = JSON.parse(text) as unknown;
      if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) {
        return parsed as Record<string, unknown>;
      }
    } catch {
      throw new Error("提案 JSON 无法解析，请检查括号与引号。");
    }
  }
  return text;
}

async function submitFeedbackForm(): Promise<void> {
  if (!selectedBatchId.value) return;
  feedbackError.value = "";
  const rows = feedbackRows.value.filter(
    (row) => row.audit_unit_id.trim() || row.teacher_source.trim() || row.teacher_proposal.trim(),
  );
  if (!rows.length) {
    feedbackError.value = "至少填写一条反馈。";
    return;
  }
  const items: FeedbackItemInput[] = [];
  try {
    for (const row of rows) {
      if (!row.audit_unit_id.trim()) throw new Error("每条反馈都需要审核单元 ID。");
      if (!row.teacher_source.trim()) throw new Error("每条反馈都需要反馈来源。");
      if (!row.teacher_proposal.trim()) throw new Error("每条反馈都需要提案内容。");
      items.push({
        packet_id: row.packet_id.trim() || undefined,
        audit_unit_id: row.audit_unit_id.trim(),
        teacher_source: row.teacher_source.trim(),
        teacher_proposal: parseProposal(row.teacher_proposal),
      });
    }
  } catch (exc) {
    feedbackError.value = exc instanceof Error ? exc.message : String(exc);
    return;
  }

  feedbackBusy.value = true;
  try {
    const result = await submitFeedback({
      batch_id: selectedBatchId.value,
      feedback_id: feedbackId.value.trim() || undefined,
      items,
    });
    feedbackResult.value = result;
    if (result.candidate_id) candidateId.value = result.candidate_id;
    notify(
      "success",
      result.action === "changed" ? `已生成候选 ${result.candidate_id}。` : "反馈未产生参数变化。",
    );
    await loadReleases();
  } catch (exc) {
    feedbackError.value = describeError(exc);
  } finally {
    feedbackBusy.value = false;
  }
}

async function doActivate(): Promise<void> {
  const id = candidateId.value.trim();
  if (!id) return;
  activateBusy.value = true;
  actionError.value = "";
  try {
    const result = await activateCandidate(id);
    activation.value = result;
    rollback.value = null;
    confirmActivate.value = false;
    notify("success", "候选已激活。" + probeSummary(result.probe));
    await loadReleases();
  } catch (exc) {
    actionError.value = describeError(exc);
  } finally {
    activateBusy.value = false;
  }
}

async function doRollback(): Promise<void> {
  rollbackBusy.value = true;
  actionError.value = "";
  try {
    const result = await rollbackRelease();
    rollback.value = result;
    activation.value = null;
    confirmRollback.value = false;
    notify("success", "已回滚到基线。" + probeSummary(result.probe));
    await loadReleases();
  } catch (exc) {
    actionError.value = describeError(exc);
  } finally {
    rollbackBusy.value = false;
  }
}

function decisionTone(decision: Decision["decision"]): string {
  if (decision === "accept") return "completed";
  if (decision === "reject") return "failed";
  return "queued";
}

function eventListTone(event: ReleaseEvent): string {
  return eventTone(event);
}

onMounted(() => {
  void loadReleases();
  void loadBatches();
});
</script>

<template>
  <div class="governance">
    <section class="panel release-panel" aria-label="发布状态">
      <div class="panel-head">
        <div>
          <h2>发布与门禁</h2>
          <p>治理操作限定在服务数据目录内。激活前会校验候选哈希并运行门禁探测。</p>
        </div>
        <button type="button" class="btn btn-sm" :disabled="releasesLoading" @click="loadReleases">刷新状态</button>
      </div>

      <p v-if="releasesError" class="form-error" role="alert">{{ releasesError }}</p>

      <div v-if="releasesLoading && !releases" class="skeleton skeleton-block" style="height: 160px" aria-busy="true" />

      <div v-else-if="releases" class="panel-body release-body">
        <div class="release-grid">
          <div class="release-card">
            <span class="release-label">基线</span>
            <span class="mono release-sha">{{ shortSha(releases.baseline.sha256) }}</span>
            <span class="muted release-note">{{ releases.baseline.source ?? releases.baseline.path }}</span>
          </div>
          <div class="release-card active-card">
            <span class="release-label">当前生效</span>
            <span class="mono release-sha">{{ shortSha(releases.active.sha256) }}</span>
            <span class="muted release-note">{{ releases.active.source ?? releases.active.path }}</span>
          </div>
          <div class="release-card">
            <span class="release-label">运行时引擎</span>
            <span class="mono release-sha">{{ releases.loaded_engine ?? "未加载" }}</span>
            <span class="muted release-note">服务重启或切换后与生效版本对齐</span>
          </div>
        </div>

        <div class="release-actions">
          <div class="field candidate-field">
            <label class="field-label" for="candidate-id">候选 ID</label>
            <input
              id="candidate-id"
              v-model="candidateId"
              class="input mono"
              placeholder="反馈生成候选后自动填入"
              autocomplete="off"
            />
          </div>
          <div class="action-buttons">
            <button
              type="button"
              class="btn btn-primary"
              :disabled="!candidateId.trim() || activateBusy"
              @click="confirmActivate = true"
            >
              激活候选
            </button>
            <button
              type="button"
              class="btn"
              :disabled="rollbackBusy"
              @click="confirmRollback = true"
            >
              回滚基线
            </button>
          </div>
        </div>

        <div v-if="confirmActivate" class="confirm-box" role="group" aria-label="确认激活候选">
          <p>
            将把 <span class="mono">{{ candidateId.trim() }}</span> 激活为生产版本。门禁不通过会被服务拒绝，
            探测失败会自动恢复原版本。
          </p>
          <div class="confirm-actions">
            <button type="button" class="btn btn-sm btn-primary" :disabled="activateBusy" @click="doActivate">
              <span v-if="activateBusy" class="spinner" aria-hidden="true" />
              确认激活
            </button>
            <button type="button" class="btn btn-sm btn-ghost" :disabled="activateBusy" @click="confirmActivate = false">
              取消
            </button>
          </div>
        </div>

        <div v-if="confirmRollback" class="confirm-box" role="group" aria-label="确认回滚基线">
          <p>回滚会把当前生效版本切回基线，并重新加载运行时引擎。正在执行的任务会被拒绝切换。</p>
          <div class="confirm-actions">
            <button type="button" class="btn btn-sm btn-danger" :disabled="rollbackBusy" @click="doRollback">
              <span v-if="rollbackBusy" class="spinner" aria-hidden="true" />
              确认回滚
            </button>
            <button type="button" class="btn btn-sm btn-ghost" :disabled="rollbackBusy" @click="confirmRollback = false">
              取消
            </button>
          </div>
        </div>

        <p v-if="actionError" class="form-error" role="alert">{{ actionError }}</p>

        <div v-if="activation" class="result-box">
          <div class="result-head">
            <strong>激活结果</strong>
            <span class="status-chip" :data-state="activation.promotion_eligible ? 'completed' : 'failed'">
              {{ activation.promotion_eligible ? "门禁通过" : "门禁拒绝" }}
            </span>
          </div>
          <dl class="kv">
            <dt>候选 SHA</dt>
            <dd class="mono">{{ shortSha(activation.candidate_sha256) }}</dd>
            <dt>当前生效</dt>
            <dd class="mono">{{ shortSha(activation.active.sha256) }}</dd>
            <dt>引擎</dt>
            <dd class="mono">{{ activation.loaded_engine ?? "未加载" }}</dd>
            <dt>探测</dt>
            <dd>{{ probeSummary(activation.probe) }}</dd>
            <template v-if="activation.probe.labels">
              <dt>探测标签</dt>
              <dd class="mono probe-labels">
                <span v-for="(value, key) in activation.probe.labels" :key="key">{{ key }}={{ value }}</span>
              </dd>
            </template>
          </dl>
          <details class="gate-details">
            <summary>门禁报告</summary>
            <pre>{{ JSON.stringify(activation.gate_report, null, 2) }}</pre>
          </details>
        </div>

        <div v-if="rollback" class="result-box">
          <div class="result-head">
            <strong>回滚结果</strong>
            <span class="status-chip" data-state="cancelled">已回滚</span>
          </div>
          <dl class="kv">
            <dt>当前生效</dt>
            <dd class="mono">{{ shortSha(rollback.active.sha256) }}</dd>
            <dt>引擎</dt>
            <dd class="mono">{{ rollback.loaded_engine ?? "未加载" }}</dd>
            <dt>探测</dt>
            <dd>{{ probeSummary(rollback.probe) }}</dd>
          </dl>
        </div>

        <div class="release-lists">
          <div class="release-list">
            <h3>发布事件</h3>
            <ol class="event-list">
              <li v-for="event in events" :key="event.event_id" class="event-item">
                <div class="event-line">
                  <span class="status-chip" :data-state="eventListTone(event)">{{ eventLabel(event.action) }}</span>
                  <span class="mono muted">{{ formatTime(event.created_at) }}</span>
                  <span class="status-chip" :data-state="event.promotion_eligible ? 'completed' : 'failed'">
                    {{ event.promotion_eligible ? "可晋升" : "未过门禁" }}
                  </span>
                </div>
                <p v-if="event.detail" class="event-detail">{{ event.detail }}</p>
                <p class="muted event-meta mono">
                  候选 {{ event.candidate_sha256 ? shortSha(event.candidate_sha256) : "—" }}
                  <span v-if="event.gate_report_path"> · {{ event.gate_report_path }}</span>
                </p>
              </li>
              <li v-if="!events.length" class="muted">暂无发布事件。</li>
            </ol>
          </div>
          <div class="release-list">
            <h3>切换历史</h3>
            <ol class="event-list">
              <li v-for="(entry, index) in history" :key="`${entry.timestamp}-${index}`" class="event-item">
                <div class="event-line">
                  <span class="status-chip" data-state="running">{{ actionLabel(entry.action) }}</span>
                  <span class="mono muted">{{ formatTime(entry.timestamp) }}</span>
                </div>
                <p class="muted event-meta mono">
                  {{ shortSha(entry.before.sha256) }} → {{ shortSha(entry.after.sha256) }}
                </p>
              </li>
              <li v-if="!history.length" class="muted">暂无切换历史。</li>
            </ol>
          </div>
        </div>
      </div>
    </section>

    <section class="panel" aria-label="批次评估">
      <div class="panel-head">
        <div>
          <h2>批次评估</h2>
          <p>在隔离子进程中运行结论与证据两个插件，结果为观测指标，不参与调度状态。</p>
        </div>
        <button type="button" class="btn btn-sm btn-primary" :disabled="!selectedBatchId || evalBusy" @click="runEvaluation">
          <span v-if="evalBusy" class="spinner" aria-hidden="true" />
          运行评估
        </button>
      </div>
      <div class="panel-body eval-body">
        <div class="field">
          <label class="field-label" for="eval-batch">评估批次</label>
          <select id="eval-batch" v-model="selectedBatchId" class="select">
            <option v-if="!batches.length" value="">暂无批次</option>
            <option v-for="item in batches" :key="item.batch_id" :value="item.batch_id">
              {{ item.name }} · {{ item.total_jobs }} 个任务 · {{ formatTime(item.created_at) }}
            </option>
          </select>
        </div>
        <p v-if="batchesError" class="form-error" role="alert">{{ batchesError }}</p>
        <p v-if="evalError" class="form-error" role="alert">{{ evalError }}</p>

        <div v-if="evalResponse" class="eval-grid">
          <article v-for="plugin in evalResponse.plugins" :key="plugin.eval_id" class="plugin-card">
            <header class="plugin-head">
              <div>
                <h3>{{ pluginTitle(plugin.plugin_id) }}</h3>
                <p class="muted mono eval-id">{{ plugin.eval_id }}</p>
              </div>
              <span class="status-chip" :data-state="plugin.status === 'completed' ? 'completed' : 'failed'">
                {{ plugin.status }}
              </span>
            </header>
            <dl class="metric-list">
              <div v-for="row in metricRows(plugin.metrics)" :key="row.key" class="metric-row">
                <dt class="mono">{{ row.key }}</dt>
                <dd class="mono">{{ row.value }}</dd>
              </div>
            </dl>
            <footer class="plugin-foot">
              <span class="muted">诊断 {{ plugin.diagnostics_count }} 条</span>
              <button
                type="button"
                class="btn btn-sm btn-ghost"
                :disabled="evalDetailBusy === plugin.eval_id"
                @click="toggleEvalDetail(plugin.eval_id)"
              >
                {{ evalDetails[plugin.eval_id] ? "收起详情" : "读取详情" }}
              </button>
            </footer>
            <div v-if="evalDetails[plugin.eval_id]" class="eval-detail">
              <dl class="kv">
                <dt>状态</dt>
                <dd>{{ evalDetails[plugin.eval_id].status }}</dd>
                <dt>诊断</dt>
                <dd class="mono">{{ evalDetails[plugin.eval_id].diagnostics_count }}</dd>
                <dt>报告</dt>
                <dd class="mono truncate">{{ evalDetails[plugin.eval_id].report_path }}</dd>
                <dt>创建</dt>
                <dd class="mono">{{ formatTime(evalDetails[plugin.eval_id].created_at) }}</dd>
              </dl>
            </div>
          </article>
        </div>
        <p v-else-if="!evalBusy" class="muted empty-hint">选择批次后运行评估，查看两个插件的指标与诊断。</p>
      </div>
    </section>

    <section class="panel" aria-label="教师反馈">
      <div class="panel-head">
        <div>
          <h2>教师反馈</h2>
          <p>逐条记录修正意图。服务会按规则引用与保护边界决定采纳、驳回或保留观察，并生成候选。</p>
        </div>
        <div class="feedback-actions">
          <button type="button" class="btn btn-sm" :disabled="batchJobsLoading" @click="prefillFeedback">
            从已完成任务填充
          </button>
          <button type="button" class="btn btn-sm" @click="addFeedbackRow">添加一条</button>
        </div>
      </div>
      <div class="panel-body feedback-body">
        <div class="field feedback-id">
          <label class="field-label" for="feedback-id">反馈包 ID（可选）</label>
          <input id="feedback-id" v-model="feedbackId" class="input mono" autocomplete="off" placeholder="例如 review-2026-04" />
        </div>

        <p class="muted empty-hint">
          提案可填纯文本，也可填 <span class="mono">{ "text": "...", "intent": { ... } }</span> JSON。
          只有带可识别 intent 的提案才会生成参数变更。
        </p>

        <div v-if="feedbackRows.length" class="feedback-rows">
          <div v-for="row in feedbackRows" :key="row.key" class="feedback-row">
            <div class="row-top">
              <div class="field">
                <label class="field-label" :for="`unit-${row.key}`">审核单元</label>
                <input :id="`unit-${row.key}`" v-model="row.audit_unit_id" class="input mono" autocomplete="off" />
              </div>
              <div class="field">
                <label class="field-label" :for="`packet-${row.key}`">反馈包 ID（可选）</label>
                <input :id="`packet-${row.key}`" v-model="row.packet_id" class="input mono" autocomplete="off" />
              </div>
              <div class="field">
                <label class="field-label" :for="`source-${row.key}`">反馈来源</label>
                <input :id="`source-${row.key}`" v-model="row.teacher_source" class="input" autocomplete="off" />
              </div>
              <button type="button" class="btn btn-sm btn-ghost remove-row" @click="removeFeedbackRow(row.key)">
                删除
              </button>
            </div>
            <div class="field">
              <label class="field-label" :for="`proposal-${row.key}`">提案内容</label>
              <textarea
                :id="`proposal-${row.key}`"
                v-model="row.teacher_proposal"
                class="textarea proposal"
                rows="3"
                spellcheck="false"
              />
            </div>
          </div>
        </div>
        <p v-else class="muted empty-hint">还没有反馈条目。可点击「从已完成任务填充」或手动添加。</p>

        <p v-if="feedbackError" class="form-error" role="alert">{{ feedbackError }}</p>

        <div class="feedback-submit">
          <button
            type="button"
            class="btn btn-primary"
            :disabled="!selectedBatchId || feedbackBusy || !feedbackRows.length"
            @click="submitFeedbackForm"
          >
            <span v-if="feedbackBusy" class="spinner" aria-hidden="true" />
            提交反馈
          </button>
        </div>

        <div v-if="feedbackResult" class="result-box">
          <div class="result-head">
            <strong>反馈结果：{{ actionLabel(feedbackResult.action) }}</strong>
            <span class="status-chip" :data-state="feedbackResult.action === 'changed' ? 'completed' : 'queued'">
              候选 {{ shortSha(feedbackResult.candidate_sha256) }}
            </span>
          </div>
          <p class="mono muted candidate-line">
            candidate_id = {{ feedbackResult.candidate_id }} · engine = {{ feedbackResult.candidate_engine }}
          </p>
          <div class="decisions">
            <div v-for="decision in feedbackResult.decisions" :key="`${decision.audit_unit_id}-${decision.packet_id}`" class="decision">
              <div class="decision-head">
                <span class="status-chip" :data-state="decisionTone(decision.decision)">
                  {{ decisionLabel(decision.decision) }}
                </span>
                <span class="mono">{{ decision.audit_unit_id }}</span>
                <span class="muted mono">{{ decision.rule_id }} · {{ decision.rule_version }}</span>
              </div>
              <p class="decision-reason">{{ decision.reason }}</p>
              <ul v-if="decision.changes.length" class="change-list">
                <li v-for="change in decision.changes" :key="change.path" class="mono">
                  <span class="change-path">{{ change.path }}</span>
                  {{ renderValue(change.before) }} → {{ renderValue(change.after) }}
                </li>
              </ul>
            </div>
          </div>
        </div>
      </div>
    </section>
  </div>
</template>

<style scoped>
.governance {
  display: flex;
  flex-direction: column;
  gap: 16px;
}

.panel-head p {
  margin-top: 2px;
  font-size: var(--text-xs);
  max-width: 68ch;
}

.release-body,
.eval-body,
.feedback-body {
  display: flex;
  flex-direction: column;
  gap: 14px;
}

.release-grid {
  display: grid;
  grid-template-columns: repeat(3, minmax(0, 1fr));
  gap: 10px;
}

.release-card {
  display: flex;
  flex-direction: column;
  gap: 3px;
  padding: 10px 12px;
  border: 1px solid var(--border);
  border-radius: var(--radius-md);
  background: #fbfdfc;
}

.active-card {
  border-color: var(--accent);
  background: var(--accent-weak);
}

.release-label {
  color: var(--muted);
  font-size: 11px;
  font-weight: 600;
}

.release-sha {
  font-size: var(--text-xs);
}

.release-note {
  font-size: 11px;
  overflow-wrap: anywhere;
}

.release-actions {
  display: flex;
  flex-wrap: wrap;
  align-items: flex-end;
  gap: 10px;
}

.candidate-field {
  flex: 1 1 320px;
  max-width: 520px;
}

.action-buttons {
  display: flex;
  gap: 8px;
}

.confirm-box {
  display: flex;
  flex-direction: column;
  gap: 8px;
  padding: 12px;
  border: 1px solid var(--border-strong);
  border-radius: var(--radius-md);
  background: var(--sunken);
  font-size: var(--text-sm);
}

.confirm-actions {
  display: flex;
  gap: 8px;
}

.result-box {
  display: flex;
  flex-direction: column;
  gap: 10px;
  padding: 12px;
  border: 1px solid var(--border);
  border-radius: var(--radius-md);
  background: #fbfdfc;
}

.result-head {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 10px;
}

.result-head strong {
  font-size: var(--text-sm);
}

.probe-labels {
  display: flex;
  flex-wrap: wrap;
  gap: 4px 12px;
}

.gate-details summary {
  font-size: var(--text-xs);
  font-weight: 600;
  cursor: pointer;
}

.gate-details pre {
  margin-top: 8px;
  max-height: 260px;
  overflow: auto;
  padding: 10px;
  border: 1px solid var(--border);
  border-radius: var(--radius-sm);
  background: var(--sunken);
  font-family: var(--font-mono);
  font-size: 11px;
  line-height: 1.5;
}

.release-lists {
  display: grid;
  grid-template-columns: repeat(2, minmax(0, 1fr));
  gap: 16px;
}

.release-list h3 {
  margin-bottom: 8px;
  font-size: var(--text-sm);
  font-weight: 600;
}

.event-list {
  display: flex;
  flex-direction: column;
  gap: 8px;
  max-height: 300px;
  overflow-y: auto;
  list-style: none;
}

.event-item {
  display: flex;
  flex-direction: column;
  gap: 3px;
  padding: 8px 10px;
  border: 1px solid var(--border);
  border-radius: var(--radius-sm);
  font-size: var(--text-xs);
}

.event-line {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 8px;
}

.event-detail {
  font-size: var(--text-xs);
}

.event-meta {
  font-size: 11px;
  overflow-wrap: anywhere;
}

.eval-grid {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(260px, 1fr));
  gap: 12px;
}

.plugin-card {
  display: flex;
  flex-direction: column;
  gap: 10px;
  padding: 12px;
  border: 1px solid var(--border);
  border-radius: var(--radius-md);
  background: #fbfdfc;
}

.plugin-head {
  display: flex;
  align-items: flex-start;
  justify-content: space-between;
  gap: 8px;
}

.plugin-head h3 {
  font-size: var(--text-sm);
  font-weight: 650;
}

.eval-id {
  margin-top: 2px;
  font-size: 10px;
}

.metric-list {
  display: flex;
  flex-direction: column;
  gap: 4px;
}

.metric-row {
  display: flex;
  align-items: baseline;
  justify-content: space-between;
  gap: 12px;
  padding-bottom: 4px;
  border-bottom: 1px solid var(--border);
  font-size: var(--text-xs);
}

.metric-row:last-child {
  border-bottom: 0;
}

.metric-row dt {
  color: var(--muted);
}

.plugin-foot {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 8px;
  font-size: var(--text-xs);
}

.eval-detail {
  padding-top: 8px;
  border-top: 1px solid var(--border);
}

.empty-hint {
  font-size: var(--text-xs);
}

.feedback-actions {
  display: flex;
  gap: 8px;
}

.feedback-id {
  max-width: 360px;
}

.feedback-rows {
  display: flex;
  flex-direction: column;
  gap: 12px;
}

.feedback-row {
  display: flex;
  flex-direction: column;
  gap: 8px;
  padding: 12px;
  border: 1px solid var(--border);
  border-radius: var(--radius-md);
  background: #fbfdfc;
}

.row-top {
  display: flex;
  flex-wrap: wrap;
  align-items: flex-end;
  gap: 8px;
}

.row-top .field {
  flex: 1 1 180px;
}

.remove-row {
  margin-bottom: 2px;
}

.proposal {
  font-family: var(--font-mono);
  font-size: var(--text-xs);
}

.feedback-submit {
  display: flex;
  justify-content: flex-end;
}

.candidate-line {
  font-size: 11px;
  overflow-wrap: anywhere;
}

.decisions {
  display: flex;
  flex-direction: column;
  gap: 10px;
}

.decision {
  display: flex;
  flex-direction: column;
  gap: 4px;
  padding: 10px;
  border: 1px solid var(--border);
  border-radius: var(--radius-sm);
}

.decision-head {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 8px;
  font-size: var(--text-xs);
}

.decision-reason {
  font-size: var(--text-xs);
  line-height: 1.55;
}

.change-list {
  display: flex;
  flex-direction: column;
  gap: 2px;
  padding-left: 16px;
  font-size: 11px;
}

.change-path {
  color: var(--muted);
}

@media (max-width: 1080px) {
  .release-grid {
    grid-template-columns: minmax(0, 1fr);
  }

  .release-lists {
    grid-template-columns: minmax(0, 1fr);
  }
}
</style>
