<script setup lang="ts">
import { computed, onBeforeUnmount, ref, watch } from "vue";
import type { EvidenceItem, Material } from "../api/client";

const props = withDefaults(
  defineProps<{
    materials: Material[];
    evidence: EvidenceItem[];
    loading?: boolean;
  }>(),
  { loading: false },
);

const selectedMaterialId = ref<string | null>(null);
const selectedEvidence = ref<number | null>(null);
const zoom = ref(1);
const imageSize = ref<{ width: number; height: number } | null>(null);
const imageFailed = ref(false);
const image = ref<HTMLImageElement | null>(null);

const activeMaterial = computed<Material | null>(() => {
  const materials = props.materials ?? [];
  return materials.find((item) => item.material_id === selectedMaterialId.value) ?? materials[0] ?? null;
});

const materialEvidence = computed<EvidenceItem[]>(() => {
  if (!activeMaterial.value) return [];
  return (props.evidence ?? []).filter((item) => item.material_id === activeMaterial.value?.material_id);
});

const activeEvidence = computed<EvidenceItem | null>(() => {
  if (selectedEvidence.value === null) return null;
  return materialEvidence.value[selectedEvidence.value] ?? null;
});

const displayWidth = computed(() => {
  if (!imageSize.value) return null;
  return Math.round(imageSize.value.width * zoom.value);
});

const cropStyle = computed(() => {
  const item = activeEvidence.value;
  const material = activeMaterial.value;
  if (!item || !material || !imageSize.value) return null;
  const [x0, y0, x1, y1] = item.bbox;
  const width = Math.min(1, Math.max(0.02, x1 - x0));
  const height = Math.min(1, Math.max(0.02, y1 - y0));
  const posX = width >= 1 ? 0 : (x0 / (1 - width)) * 100;
  const posY = height >= 1 ? 0 : (y0 / (1 - height)) * 100;
  return {
    backgroundImage: `url("${material.url}")`,
    backgroundSize: `${100 / width}% ${100 / height}%`,
    backgroundPosition: `${posX}% ${posY}%`,
  };
});

const zoomLabel = computed(() => `${Math.round(zoom.value * 100)}%`);

function selectMaterial(materialId: string): void {
  selectedMaterialId.value = materialId;
  selectedEvidence.value = null;
  imageFailed.value = false;
}

function selectEvidence(index: number): void {
  selectedEvidence.value = selectedEvidence.value === index ? null : index;
}

function onImageLoad(): void {
  if (!image.value) return;
  imageSize.value = {
    width: image.value.naturalWidth || 1,
    height: image.value.naturalHeight || 1,
  };
  imageFailed.value = false;
}

function zoomIn(): void {
  zoom.value = Math.min(3, Math.round((zoom.value + 0.25) * 100) / 100);
}

function zoomOut(): void {
  zoom.value = Math.max(0.5, Math.round((zoom.value - 0.25) * 100) / 100);
}

function resetZoom(): void {
  zoom.value = 1;
}

function roleLabel(role: string | undefined): string {
  if (!role) return "材料";
  const labels: Record<string, string> = {
    product: "商品图",
    page: "页面截图",
    label: "标签图",
    packaging: "包装图",
  };
  return labels[role] ?? role;
}

watch(
  () => props.materials,
  (materials) => {
    if (!materials?.length) {
      selectedMaterialId.value = null;
      selectedEvidence.value = null;
      imageSize.value = null;
      return;
    }
    if (!materials.some((item) => item.material_id === selectedMaterialId.value)) {
      selectedMaterialId.value = materials[0].material_id;
      selectedEvidence.value = null;
    }
  },
  { immediate: true },
);

watch(activeMaterial, () => {
  selectedEvidence.value = null;
  imageSize.value = null;
  imageFailed.value = false;
});

onBeforeUnmount(() => {
  imageSize.value = null;
});
</script>

<template>
  <section class="evidence" aria-label="视觉证据">
    <div v-if="loading" class="evidence-loading" aria-busy="true">
      <div class="skeleton skeleton-block" />
      <div class="skeleton skeleton-line" style="width: 64%" />
      <div class="skeleton skeleton-line" style="width: 42%" />
    </div>

    <div v-else-if="!materials.length" class="empty">
      <strong>这条任务没有可查看的材料</strong>
      <p>部分批量任务只包含结构化字段，没有图片。证据框仍会记录在 Trace 中，可切换到有材料的任务查看原图。</p>
    </div>

    <template v-else>
      <div class="material-bar">
        <div class="material-tabs" role="tablist" aria-label="材料">
          <button
            v-for="(material, index) in materials"
            :key="material.material_id"
            type="button"
            role="tab"
            class="material-tab"
            :aria-selected="activeMaterial?.material_id === material.material_id"
            @click="selectMaterial(material.material_id)"
          >
            <span class="material-index mono">{{ index + 1 }}</span>
            <span>{{ roleLabel(material.role) }}</span>
          </button>
        </div>
        <div class="zoom-controls">
          <button type="button" class="btn btn-sm" :disabled="zoom <= 0.5" aria-label="缩小" @click="zoomOut">
            −
          </button>
          <button type="button" class="zoom-value mono" :title="'恢复 100%'" @click="resetZoom">
            {{ zoomLabel }}
          </button>
          <button type="button" class="btn btn-sm" :disabled="zoom >= 3" aria-label="放大" @click="zoomIn">
            +
          </button>
        </div>
      </div>

      <div class="viewport" role="group" :aria-label="`原图，缩放 ${zoomLabel}`">
        <div v-if="imageFailed" class="image-fallback">
          <strong>材料加载失败</strong>
          <p class="mono">{{ activeMaterial?.relative_path ?? activeMaterial?.material_id }}</p>
          <button type="button" class="btn btn-sm" @click="imageFailed = false">重试</button>
        </div>
        <div
          v-else
          class="image-stage"
          :style="displayWidth ? { width: `${displayWidth}px` } : undefined"
        >
          <img
            ref="image"
            :src="activeMaterial?.url"
            :alt="`${roleLabel(activeMaterial?.role)} 原图`"
            :style="displayWidth ? { width: `${displayWidth}px` } : undefined"
            @load="onImageLoad"
            @error="imageFailed = true"
          />
          <div class="bbox-layer" aria-hidden="true">
            <span
              v-for="(item, index) in materialEvidence"
              :key="`${item.material_id}-${index}`"
              class="bbox"
              :class="{ 'is-active': selectedEvidence === index }"
              :style="{
                left: `${item.bbox[0] * 100}%`,
                top: `${item.bbox[1] * 100}%`,
                width: `${Math.max(0.5, (item.bbox[2] - item.bbox[0]) * 100)}%`,
                height: `${Math.max(0.5, (item.bbox[3] - item.bbox[1]) * 100)}%`,
              }"
              @click="selectEvidence(index)"
            >
              <span class="bbox-label mono">{{ index + 1 }}</span>
            </span>
          </div>
        </div>
      </div>

      <div v-if="!materialEvidence.length" class="inline-note">
        当前材料没有定位到证据框。结论可能来自文字字段或规则适用性判断；可以查看下方 Trace 了解判定路径。
      </div>

      <div v-else class="evidence-list">
        <div class="evidence-list-head">
          <h3>证据事实</h3>
          <span class="muted">{{ materialEvidence.length }} 条</span>
        </div>
        <ul>
          <li v-for="(item, index) in materialEvidence" :key="`${item.fact}-${index}`">
            <button
              type="button"
              class="evidence-row"
              :aria-pressed="selectedEvidence === index"
              @click="selectEvidence(index)"
            >
              <span class="evidence-num mono">{{ index + 1 }}</span>
              <span class="evidence-text">
                <strong>{{ item.fact }}</strong>
                <q>{{ item.rule_quote }}</q>
              </span>
              <span class="evidence-loc mono">
                p.{{ item.page_index }}
                <span class="bbox-coords">
                  {{ item.bbox.map((n) => n.toFixed(2)).join(", ") }}
                </span>
              </span>
            </button>
            <figure v-if="selectedEvidence === index && cropStyle" class="crop">
              <div class="crop-image" :style="cropStyle" role="img" :aria-label="`证据 ${index + 1} 裁图`" />
              <figcaption class="muted">裁图 · 归一化框 {{ item.bbox.join(", ") }}</figcaption>
            </figure>
          </li>
        </ul>
      </div>
    </template>
  </section>
</template>

<style scoped>
.evidence {
  display: flex;
  flex-direction: column;
  gap: 12px;
}

.evidence-loading {
  display: flex;
  flex-direction: column;
  gap: 8px;
}

.material-bar {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
  flex-wrap: wrap;
}

.material-tabs {
  display: flex;
  flex-wrap: wrap;
  gap: 4px;
  padding: 3px;
  border: 1px solid var(--border);
  border-radius: var(--radius-md);
  background: var(--sunken);
}

.material-tab {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  padding: 4px 10px;
  border: 0;
  border-radius: 6px;
  background: transparent;
  color: var(--ink-2);
  font-size: var(--text-sm);
}

.material-tab[aria-selected="true"] {
  background: var(--surface);
  color: var(--ink);
  font-weight: 600;
}

.material-index {
  color: var(--muted);
  font-size: var(--text-xs);
}

.zoom-controls {
  display: flex;
  align-items: center;
  gap: 4px;
}

.zoom-value {
  min-width: 58px;
  padding: 4px 6px;
  border: 1px solid var(--border);
  border-radius: var(--radius-sm);
  background: var(--surface);
  font-size: var(--text-xs);
  text-align: center;
}

.viewport {
  max-height: 460px;
  overflow: auto;
  border: 1px solid var(--border);
  border-radius: var(--radius-lg);
  background: var(--sunken);
}

.image-stage {
  position: relative;
  margin: 0 auto;
  min-width: 120px;
}

.image-stage img {
  display: block;
  width: 100%;
  height: auto;
  max-width: none;
}

.bbox-layer {
  position: absolute;
  inset: 0;
}

.bbox {
  position: absolute;
  padding: 0;
  border: 1.5px solid var(--evidence);
  border-radius: 3px;
  background: rgba(189, 68, 11, 0.1);
  transition: background-color var(--motion) ease, box-shadow var(--motion) ease;
}

.bbox:hover {
  background: rgba(189, 68, 11, 0.2);
}

.bbox.is-active {
  background: rgba(189, 68, 11, 0.24);
  box-shadow: 0 0 0 2px rgba(189, 68, 11, 0.35);
}

.bbox-label {
  position: absolute;
  top: -1.55em;
  left: -1.5px;
  padding: 0 5px;
  border-radius: 3px;
  background: var(--evidence);
  color: #fff;
  font-size: 10px;
  line-height: 1.5;
}

.image-fallback {
  display: flex;
  flex-direction: column;
  align-items: flex-start;
  gap: 6px;
  padding: 40px 24px;
  color: var(--muted);
}

.image-fallback strong {
  color: var(--ink);
}

.image-fallback p {
  font-size: var(--text-xs);
  overflow-wrap: anywhere;
}

.evidence-list {
  border: 1px solid var(--border);
  border-radius: var(--radius-lg);
  overflow: hidden;
}

.evidence-list-head {
  display: flex;
  align-items: baseline;
  justify-content: space-between;
  padding: 9px 14px;
  border-bottom: 1px solid var(--border);
  background: #fbfdfc;
}

.evidence-list-head h3 {
  font-size: var(--text-sm);
  font-weight: 600;
}

.evidence-list-head span {
  font-size: var(--text-xs);
}

.evidence-list li + li {
  border-top: 1px solid var(--border);
}

.evidence-row {
  display: flex;
  align-items: flex-start;
  gap: 10px;
  width: 100%;
  padding: 10px 14px;
  border: 0;
  background: transparent;
  text-align: left;
  transition: background-color var(--motion) ease;
}

.evidence-row:hover {
  background: #f7faf9;
}

.evidence-row[aria-pressed="true"] {
  background: var(--evidence-weak);
}

.evidence-num {
  flex: none;
  display: inline-flex;
  align-items: center;
  justify-content: center;
  width: 20px;
  height: 20px;
  border-radius: 4px;
  background: var(--evidence);
  color: #fff;
  font-size: 10px;
}

.evidence-text {
  display: flex;
  flex-direction: column;
  gap: 2px;
  min-width: 0;
  flex: 1;
}

.evidence-text strong {
  font-size: var(--text-sm);
  font-weight: 600;
  overflow-wrap: anywhere;
}

.evidence-text q {
  color: var(--muted);
  font-size: var(--text-xs);
  overflow-wrap: anywhere;
}

.evidence-loc {
  flex: none;
  display: flex;
  flex-direction: column;
  align-items: flex-end;
  gap: 2px;
  color: var(--muted);
  font-size: var(--text-xs);
}

.bbox-coords {
  font-size: 10px;
  opacity: 0.8;
}

.crop {
  margin: 0;
  padding: 0 14px 14px;
  background: var(--evidence-weak);
}

.crop-image {
  width: 100%;
  max-height: 260px;
  aspect-ratio: 16 / 9;
  border: 1px solid rgba(189, 68, 11, 0.3);
  border-radius: var(--radius-md);
  background-color: var(--surface);
  background-repeat: no-repeat;
}

.crop figcaption {
  margin-top: 6px;
  font-size: var(--text-xs);
}
</style>
