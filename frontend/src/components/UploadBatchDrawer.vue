<script setup lang="ts">
import { computed, nextTick, onBeforeUnmount, ref, watch } from "vue";
import type { BatchCreated, RuleSummary } from "../api/client";
import { createPreset, describeError, listRules, uploadBatch } from "../api/client";
import { notify } from "../store";

type Mode = "zip" | "single";

interface MaterialDraft {
  file: File;
  role: string;
}

const ROLES = [
  { value: "product", label: "商品图" },
  { value: "page", label: "页面截图" },
  { value: "label", label: "标签图" },
  { value: "packaging", label: "包装图" },
];

const props = defineProps<{ open: boolean }>();
const emit = defineEmits<{
  close: [];
  created: [batch: BatchCreated];
}>();

const mode = ref<Mode>("zip");
const archive = ref<File | null>(null);
const dragging = ref(false);

const rules = ref<RuleSummary[]>([]);
const rulesLoaded = ref(false);
const rulesError = ref("");
const ruleKey = ref("");
const auditUnitId = ref("");
const sampleId = ref("");
const reviewDate = ref("");
const metadataText = ref("{}");
const priority = ref<number | string>(5);
const materials = ref<MaterialDraft[]>([]);

const submitting = ref(false);
const error = ref("");
const materialInput = ref<HTMLInputElement | null>(null);
const panel = ref<HTMLElement | null>(null);
let restoreFocus: HTMLElement | null = null;

const selectedRule = computed<RuleSummary | null>(
  () => rules.value.find((rule) => `${rule.rule_id}@${rule.rule_version}` === ruleKey.value) ?? null,
);

const canSubmit = computed(() => {
  if (submitting.value) return false;
  if (mode.value === "zip") return archive.value !== null;
  return selectedRule.value !== null && materials.value.length > 0;
});

watch(
  () => props.open,
  async (open) => {
    if (open) {
      restoreFocus = document.activeElement as HTMLElement | null;
      error.value = "";
      await nextTick();
      panel.value?.querySelector<HTMLElement>("button, input, select, textarea")?.focus();
      void ensureRules();
    } else if (restoreFocus) {
      restoreFocus.focus();
      restoreFocus = null;
    }
  },
);

async function ensureRules(): Promise<void> {
  if (rulesLoaded.value) return;
  try {
    const result = await listRules();
    rules.value = result.rules;
    rulesLoaded.value = true;
    if (!ruleKey.value && result.rules.length) {
      const first = result.rules[0];
      ruleKey.value = `${first.rule_id}@${first.rule_version}`;
    }
  } catch (exc) {
    rulesError.value = describeError(exc);
  }
}

function onArchiveInput(event: Event): void {
  const input = event.target as HTMLInputElement;
  setArchive(input.files?.[0] ?? null);
}

function setArchive(file: File | null): void {
  error.value = "";
  if (file && !file.name.toLowerCase().endsWith(".zip")) {
    error.value = "资料包必须是 .zip，且压缩包根目录包含 tasks.jsonl。";
    archive.value = null;
    return;
  }
  archive.value = file;
}

function onDrop(event: DragEvent): void {
  dragging.value = false;
  const files = Array.from(event.dataTransfer?.files ?? []);
  if (!files.length) return;
  if (mode.value === "zip") {
    setArchive(files[0]);
  } else {
    addMaterials(files);
  }
}

function addMaterials(files: File[]): void {
  error.value = "";
  const images = files.filter((file) => file.type.startsWith("image/"));
  if (!images.length) {
    error.value = "请选择图片文件（PNG / JPEG / WebP）。";
    return;
  }
  const start = materials.value.length;
  materials.value = materials.value.concat(
    images.map((file, index) => ({
      file,
      role: start === 0 && index === 0 ? "product" : "page",
    })),
  );
}

function onMaterialsInput(event: Event): void {
  const input = event.target as HTMLInputElement;
  addMaterials(Array.from(input.files ?? []));
  input.value = "";
}

function removeMaterial(index: number): void {
  materials.value = materials.value.filter((_, position) => position !== index);
}

function formatSize(bytes: number): string {
  if (bytes < 1024) return `${bytes} B`;
  if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KB`;
  return `${(bytes / 1024 / 1024).toFixed(1)} MB`;
}

function parsePriority(): number | null {
  const raw = typeof priority.value === "number" ? String(priority.value) : priority.value.trim();
  if (!/^\d{1,2}$/.test(raw)) return null;
  const value = Number(raw);
  return Number.isInteger(value) && value >= 0 && value <= 10 ? value : null;
}

async function submit(): Promise<void> {
  if (!canSubmit.value) return;
  error.value = "";
  const parsedPriority = parsePriority();
  if (parsedPriority === null) {
    error.value = "优先级必须是 0 到 10 的整数。";
    return;
  }

  const form = new FormData();
  form.append("priority", String(parsedPriority));
  if (mode.value === "zip") {
    form.append("archive", archive.value as File);
  } else {
    const rule = selectedRule.value as RuleSummary;
    let metadata: unknown;
    try {
      metadata = JSON.parse(metadataText.value || "{}");
    } catch {
      error.value = "metadata 必须是合法 JSON。";
      return;
    }
    if (!metadata || typeof metadata !== "object" || Array.isArray(metadata)) {
      error.value = "metadata 必须是 JSON 对象。";
      return;
    }
    form.append("rule_id", rule.rule_id);
    form.append("rule_version", rule.rule_version);
    form.append("metadata", JSON.stringify(metadata));
    form.append("roles", JSON.stringify(materials.value.map((item) => item.role)));
    if (auditUnitId.value.trim()) form.append("audit_unit_id", auditUnitId.value.trim());
    if (sampleId.value.trim()) form.append("sample_id", sampleId.value.trim());
    if (reviewDate.value) form.append("review_date", reviewDate.value);
    for (const item of materials.value) form.append("materials", item.file);
  }

  submitting.value = true;
  try {
    const created = await uploadBatch(form);
    notify("success", `已创建批次 ${created.batch_id.slice(0, 8)}，共 ${created.total_jobs} 个任务。`);
    resetForm();
    emit("created", created);
    emit("close");
  } catch (exc) {
    error.value = describeError(exc);
  } finally {
    submitting.value = false;
  }
}

async function loadDemo(): Promise<void> {
  if (submitting.value) return;
  error.value = "";
  const parsedPriority = parsePriority();
  if (parsedPriority === null) {
    error.value = "优先级必须是 0 到 10 的整数。";
    return;
  }
  submitting.value = true;
  try {
    const created = await createPreset({ preset: "demo", priority: parsedPriority });
    notify("success", `演示批次已创建，共 ${created.total_jobs} 个任务。`);
    emit("created", created);
    emit("close");
  } catch (exc) {
    error.value = describeError(exc);
  } finally {
    submitting.value = false;
  }
}

function resetForm(): void {
  archive.value = null;
  materials.value = [];
  metadataText.value = "{}";
  auditUnitId.value = "";
  sampleId.value = "";
  reviewDate.value = "";
  priority.value = 5;
  error.value = "";
}

function onKeydown(event: KeyboardEvent): void {
  if (event.key === "Escape" && !submitting.value) {
    emit("close");
  }
}

onBeforeUnmount(() => {
  if (restoreFocus) restoreFocus.focus();
});
</script>

<template>
  <Teleport to="body">
    <div v-if="open" class="scrim" @keydown="onKeydown" @click.self="submitting || emit('close')">
      <div
        ref="panel"
        class="drawer"
        role="dialog"
        aria-modal="true"
        aria-labelledby="upload-title"
        @click.stop
      >
        <header class="drawer-head">
          <div>
            <h2 id="upload-title">新建审核批次</h2>
            <p class="muted">上传资料包，或录入一条带图材料生成任务。</p>
          </div>
          <button type="button" class="btn btn-ghost btn-sm" :disabled="submitting" @click="emit('close')">
            关闭
          </button>
        </header>

        <div class="drawer-body">
          <div class="mode-tabs" role="tablist" aria-label="新建方式">
            <button
              type="button"
              role="tab"
              class="mode-tab"
              :aria-selected="mode === 'zip'"
              @click="mode = 'zip'"
            >
              资料包 ZIP
            </button>
            <button
              type="button"
              role="tab"
              class="mode-tab"
              :aria-selected="mode === 'single'"
              @click="mode = 'single'"
            >
              单条任务
            </button>
          </div>

          <div
            class="dropzone"
            :class="{ dragging }"
            @dragover.prevent="dragging = true"
            @dragleave.prevent="dragging = false"
            @drop.prevent="onDrop"
          >
            <template v-if="mode === 'zip'">
              <p class="drop-title">把资料包拖到这里</p>
              <p class="muted drop-hint">
                或
                <label class="link-label">
                  选择文件
                  <input type="file" accept=".zip,application/zip" @change="onArchiveInput" />
                </label>
              </p>
              <p class="muted drop-note">压缩包根目录必须包含 tasks.jsonl，材料路径与文件一一对应。</p>
              <div v-if="archive" class="picked">
                <span class="mono truncate">{{ archive.name }}</span>
                <span class="muted mono">{{ formatSize(archive.size) }}</span>
                <button type="button" class="btn btn-ghost btn-sm" @click="setArchive(null)">移除</button>
              </div>
            </template>

            <template v-else>
              <p class="drop-title">添加材料图片</p>
              <p class="muted drop-hint">
                拖入图片，或
                <button type="button" class="link-label" @click="materialInput?.click()">选择文件</button>
              </p>
              <input
                ref="materialInput"
                class="sr-only"
                type="file"
                accept="image/*"
                multiple
                @change="onMaterialsInput"
              />
              <p class="muted drop-note">至少一张，顺序与角色会写入任务材料清单。</p>
            </template>
          </div>

          <ul v-if="mode === 'single' && materials.length" class="materials">
            <li v-for="(item, index) in materials" :key="`${item.file.name}-${index}`" class="material">
              <span class="mono truncate">{{ item.file.name }}</span>
              <select v-model="item.role" class="select role-select" aria-label="材料角色">
                <option v-for="role in ROLES" :key="role.value" :value="role.value">{{ role.label }}</option>
              </select>
              <span class="muted mono">{{ formatSize(item.file.size) }}</span>
              <button type="button" class="btn btn-ghost btn-sm" @click="removeMaterial(index)">移除</button>
            </li>
          </ul>

          <div v-if="mode === 'single'" class="form-grid">
            <div class="field span-2">
              <label class="field-label" for="rule-select">审核规则</label>
              <select id="rule-select" v-model="ruleKey" class="select" :disabled="!rulesLoaded">
                <option v-if="rulesError" value="">{{ rulesError }}</option>
                <option v-for="rule in rules" :key="`${rule.rule_id}@${rule.rule_version}`" :value="`${rule.rule_id}@${rule.rule_version}`">
                  {{ rule.rule_id }} · {{ rule.rule_version }} — {{ rule.title }}
                </option>
              </select>
              <p v-if="selectedRule" class="field-hint muted">{{ selectedRule.rule_text }}</p>
            </div>
            <div class="field">
              <label class="field-label" for="audit-unit">审核单元 ID <span class="muted">（可选）</span></label>
              <input id="audit-unit" v-model="auditUnitId" class="input mono" placeholder="自动生成" />
            </div>
            <div class="field">
              <label class="field-label" for="sample-id">样本 ID <span class="muted">（可选）</span></label>
              <input id="sample-id" v-model="sampleId" class="input mono" placeholder="如 sample-001" />
            </div>
            <div class="field">
              <label class="field-label" for="review-date">审核日期 <span class="muted">（可选）</span></label>
              <input id="review-date" v-model="reviewDate" class="input mono" type="date" />
            </div>
            <div class="field span-2">
              <label class="field-label" for="metadata">Metadata JSON</label>
              <textarea id="metadata" v-model="metadataText" class="textarea mono" rows="4" spellcheck="false" />
            </div>
          </div>

          <div class="field priority-field">
            <label class="field-label" for="batch-priority">优先级（0–10，数值越高越先调度）</label>
            <input
              id="batch-priority"
              v-model="priority"
              class="input mono"
              type="number"
              min="0"
              max="10"
              step="1"
              inputmode="numeric"
            />
          </div>

          <p v-if="error" class="form-error" role="alert">{{ error }}</p>
        </div>

        <footer class="drawer-foot">
          <button type="button" class="btn btn-ghost" :disabled="submitting" @click="loadDemo">
            载入演示数据
          </button>
          <div class="foot-actions">
            <button type="button" class="btn" :disabled="submitting" @click="emit('close')">取消</button>
            <button type="button" class="btn btn-primary" :disabled="!canSubmit" @click="submit">
              <span v-if="submitting" class="spinner" aria-hidden="true" />
              {{ submitting ? "提交中…" : "创建批次" }}
            </button>
          </div>
        </footer>
      </div>
    </div>
  </Teleport>
</template>

<style scoped>
.scrim {
  position: fixed;
  inset: 0;
  z-index: 40;
  display: flex;
  justify-content: flex-end;
  background: rgba(16, 47, 43, 0.32);
}

.drawer {
  display: flex;
  flex-direction: column;
  width: min(520px, 100vw);
  height: 100%;
  background: var(--bg);
  border-left: 1px solid var(--border-strong);
  box-shadow: -4px 0 8px rgba(16, 47, 43, 0.08);
  animation: slide-in 200ms ease-out;
}

@keyframes slide-in {
  from {
    transform: translateX(16px);
    opacity: 0;
  }
  to {
    transform: translateX(0);
    opacity: 1;
  }
}

@media (prefers-reduced-motion: reduce) {
  .drawer {
    animation: none;
  }
}

.drawer-head {
  display: flex;
  align-items: flex-start;
  justify-content: space-between;
  gap: 16px;
  padding: 18px 20px;
  border-bottom: 1px solid var(--border);
  background: var(--surface);
}

.drawer-head h2 {
  font-size: var(--text-md);
  font-weight: 600;
}

.drawer-head p {
  margin-top: 2px;
  font-size: var(--text-xs);
}

.drawer-body {
  display: flex;
  flex-direction: column;
  gap: 16px;
  flex: 1;
  padding: 18px 20px;
  overflow: auto;
}

.mode-tabs {
  display: inline-flex;
  align-self: flex-start;
  padding: 2px;
  border: 1px solid var(--border);
  border-radius: var(--radius-md);
  background: var(--surface);
}

.mode-tab {
  padding: 5px 14px;
  border: 0;
  border-radius: calc(var(--radius-md) - 2px);
  background: transparent;
  color: var(--muted);
  font-size: var(--text-xs);
  font-weight: 600;
}

.mode-tab[aria-selected="true"] {
  background: var(--ink);
  color: #fff;
}

.dropzone {
  display: flex;
  flex-direction: column;
  align-items: center;
  gap: 6px;
  padding: 26px 20px;
  border: 1.5px dashed var(--border-strong);
  border-radius: var(--radius-lg);
  background: var(--surface);
  text-align: center;
  transition: border-color var(--motion) ease, background var(--motion) ease;
}

.dropzone.dragging {
  border-color: var(--accent);
  background: var(--accent-weak);
}

.drop-title {
  font-size: var(--text-sm);
  font-weight: 600;
}

.drop-hint,
.drop-note {
  font-size: var(--text-xs);
}

.drop-note {
  max-width: 360px;
}

.link-label {
  padding: 0;
  border: 0;
  background: none;
  color: var(--accent);
  font-size: inherit;
  font-weight: 600;
  text-decoration: underline;
  text-underline-offset: 2px;
  cursor: pointer;
}

.link-label input {
  display: none;
}

.picked {
  display: flex;
  align-items: center;
  gap: 10px;
  width: 100%;
  margin-top: 8px;
  padding: 6px 10px;
  border: 1px solid var(--border);
  border-radius: var(--radius-sm);
  background: var(--bg);
  text-align: left;
  font-size: var(--text-xs);
}

.materials {
  display: flex;
  flex-direction: column;
  gap: 4px;
}

.material {
  display: flex;
  align-items: center;
  gap: 8px;
  padding: 6px 8px 6px 10px;
  border: 1px solid var(--border);
  border-radius: var(--radius-sm);
  background: var(--surface);
  font-size: var(--text-xs);
}

.material > .mono:first-child {
  flex: 1;
  min-width: 0;
}

.role-select {
  width: auto;
  padding: 3px 6px;
  font-size: var(--text-xs);
}

.form-grid {
  grid-template-columns: 1fr 1fr;
}

.span-2 {
  grid-column: 1 / -1;
}

.field-hint {
  margin-top: 4px;
  font-size: var(--text-xs);
  line-height: 1.5;
}

@media (max-width: 520px) {
  .form-grid {
    grid-template-columns: 1fr;
  }
}

.drawer-foot {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
  padding: 14px 20px;
  border-top: 1px solid var(--border);
  background: var(--surface);
}

.foot-actions {
  display: flex;
  gap: 8px;
}

@media (max-width: 560px) {
  .drawer {
    width: 100vw;
  }
}
</style>
