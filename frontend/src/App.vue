<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, ref } from "vue";
import AuditWorkbenchView from "./views/AuditWorkbenchView.vue";
import BatchQueueView from "./views/BatchQueueView.vue";
import GovernanceView from "./views/GovernanceView.vue";
import { describeError, getHealth, type Health } from "./api/client";
import { dismissToast, toasts } from "./store";
import { shortSha } from "./ui";

type TabKey = "workbench" | "queue" | "governance";

const tabs: Array<{ key: TabKey; label: string; hint: string }> = [
  { key: "workbench", label: "审核工作台", hint: "查看任务、证据与推演链路" },
  { key: "queue", label: "批次队列", hint: "实时观察排队、执行与重试" },
  { key: "governance", label: "治理台", hint: "评估、反馈与发布门禁" },
];

const active = ref<TabKey>("workbench");
const health = ref<Health | null>(null);
const healthError = ref("");
let timer: number | undefined;
let disposed = false;

const modeLabel = computed(() => {
  const mode = health.value?.mode;
  if (!mode) return "在线状态未知";
  const labels: Record<string, string> = {
    mock: "模拟网关",
    recorded: "归档回放",
    live: "实时模型",
    demo: "演示回放",
    standalone: "独立演示",
  };
  return labels[mode] ?? mode;
});

const engineLabel = computed(() => {
  const version = health.value?.loaded_engine;
  if (!version) return "引擎未加载";
  return shortSha(version);
});

async function refreshHealth(): Promise<void> {
  try {
    const payload = await getHealth();
    if (disposed) return;
    health.value = payload;
    healthError.value = "";
  } catch (error) {
    if (disposed) return;
    health.value = null;
    healthError.value = describeError(error);
  }
}

onMounted(() => {
  void refreshHealth();
  timer = window.setInterval(() => void refreshHealth(), 10_000);
});

onBeforeUnmount(() => {
  disposed = true;
  if (timer !== undefined) window.clearInterval(timer);
});
</script>

<template>
  <a class="skip-link" href="#main">跳到主内容</a>
  <div class="shell">
    <header class="topbar">
      <div class="brand">
        <span class="brand-mark" aria-hidden="true">
          <svg viewBox="0 0 24 24" width="20" height="20" fill="none">
            <path
              d="M5 4.5h9.5L19 9v10.5H5z"
              stroke="currentColor"
              stroke-width="1.6"
              stroke-linejoin="round"
            />
            <path d="M14 4.5V9h4.5" stroke="currentColor" stroke-width="1.6" stroke-linejoin="round" />
            <path d="M8.2 13.2l2 2 4-4.2" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" />
          </svg>
        </span>
        <div class="brand-text">
          <strong>商品审核工作台</strong>
          <span>证据可追溯的规则审核</span>
        </div>
      </div>

      <nav class="tabs" role="tablist" aria-label="工作区">
        <button
          v-for="tab in tabs"
          :key="tab.key"
          type="button"
          role="tab"
          class="tab"
          :aria-selected="active === tab.key"
          :tabindex="active === tab.key ? 0 : -1"
          @click="active = tab.key"
        >
          {{ tab.label }}
        </button>
      </nav>

      <div class="health" aria-live="polite">
        <span v-if="health" class="chip" :title="`协议版本 ${health.protocol_version}`">
          <span class="dot" />
          {{ modeLabel }}
        </span>
        <span v-if="health" class="health-meta mono" :title="health.active_artifact_sha256 ?? '无归档'">
          {{ engineLabel }}
        </span>
        <span v-if="health" class="health-meta">队列 {{ health.queue_depth }}</span>
        <span v-else-if="healthError" class="health-bad">服务不可达</span>
        <span v-else class="health-meta">连接中…</span>
      </div>
    </header>

    <div v-if="health && health.problems.length" class="health-problems" role="status">
      <strong>运行提示</strong>
      <span>{{ health.problems.join("；") }}</span>
    </div>

    <main id="main" class="main" role="tabpanel" :aria-label="tabs.find((t) => t.key === active)?.hint">
      <AuditWorkbenchView v-if="active === 'workbench'" />
      <BatchQueueView v-else-if="active === 'queue'" @open-workbench="active = 'workbench'" />
      <GovernanceView v-else />
    </main>

    <div class="toasts" aria-live="polite" aria-atomic="false">
      <div v-for="toast in toasts" :key="toast.id" class="toast" :data-kind="toast.kind">
        <span>{{ toast.message }}</span>
        <button type="button" class="toast-close" aria-label="关闭提示" @click="dismissToast(toast.id)">
          ×
        </button>
      </div>
    </div>
  </div>
</template>

<style scoped>
.shell {
  display: flex;
  flex-direction: column;
  min-height: 100vh;
}

.skip-link {
  position: absolute;
  top: -100px;
  left: 16px;
  z-index: 100;
  padding: 8px 14px;
  border-radius: var(--radius-md);
  background: var(--ink);
  color: #fff;
}

.skip-link:focus {
  top: 12px;
}

.topbar {
  position: sticky;
  top: 0;
  z-index: 30;
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 16px 24px;
  padding: 12px 24px;
  border-bottom: 1px solid var(--border);
  background: var(--surface);
}

.brand {
  display: flex;
  align-items: center;
  gap: 10px;
  min-width: 220px;
}

.brand-mark {
  display: inline-flex;
  align-items: center;
  justify-content: center;
  width: 34px;
  height: 34px;
  border: 1px solid var(--border-strong);
  border-radius: 10px;
  background: var(--accent-weak);
  color: var(--accent);
}

.brand-text {
  display: flex;
  flex-direction: column;
  line-height: 1.25;
}

.brand-text strong {
  font-size: var(--text-md);
  font-weight: 650;
}

.brand-text span {
  color: var(--muted);
  font-size: var(--text-xs);
}

.tabs {
  display: flex;
  gap: 4px;
  padding: 3px;
  border: 1px solid var(--border);
  border-radius: var(--radius-md);
  background: var(--sunken);
}

.tab {
  padding: 6px 14px;
  border: 0;
  border-radius: 6px;
  background: transparent;
  color: var(--ink-2);
  font-size: var(--text-sm);
  font-weight: 600;
  transition: background-color var(--motion) ease, color var(--motion) ease;
}

.tab:hover {
  background: rgba(255, 255, 255, 0.6);
  color: var(--ink);
}

.tab[aria-selected="true"] {
  background: var(--surface);
  color: var(--ink);
  box-shadow: 0 1px 2px rgba(16, 47, 43, 0.08);
}

.health {
  display: flex;
  align-items: center;
  gap: 10px;
  margin-left: auto;
  font-size: var(--text-xs);
  color: var(--muted);
}

.chip {
  background: var(--accent-weak);
  color: var(--accent);
}

.health-meta {
  white-space: nowrap;
}

.health-bad {
  color: var(--status-failed-ink);
  font-weight: 600;
}

.health-problems {
  display: flex;
  gap: 10px;
  align-items: baseline;
  padding: 8px 24px;
  border-bottom: 1px solid var(--border);
  background: var(--status-cancelled-bg);
  color: var(--status-cancelled-ink);
  font-size: var(--text-sm);
}

.main {
  flex: 1;
  width: 100%;
  max-width: 1440px;
  min-width: 0;
  margin: 0 auto;
  padding: 20px 24px 48px;
}

.toast {
  display: flex;
  align-items: flex-start;
  gap: 10px;
  justify-content: space-between;
}

.toast-close {
  flex: none;
  padding: 0 2px;
  border: 0;
  background: none;
  color: inherit;
  font-size: 15px;
  line-height: 1.3;
  opacity: 0.7;
}

.toast-close:hover {
  opacity: 1;
}

@media (max-width: 1120px) {
  .health {
    margin-left: 0;
  }
}
</style>
