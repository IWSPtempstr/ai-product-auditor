import { ref } from "vue";
import type { BatchSummary } from "./api/client";

export interface Toast {
  id: number;
  kind: "info" | "success" | "error";
  message: string;
}

let nextToastId = 1;

export const toasts = ref<Toast[]>([]);

export function notify(kind: Toast["kind"], message: string): void {
  const id = nextToastId++;
  toasts.value = [...toasts.value, { id, kind, message }];
  window.setTimeout(() => dismissToast(id), kind === "error" ? 7000 : 4000);
}

export function dismissToast(id: number): void {
  toasts.value = toasts.value.filter((toast) => toast.id !== id);
}

/** The batch the workbench should open when another view sends the user there. */
export const focusedBatchId = ref<string | null>(null);
export const focusedBatch = ref<BatchSummary | null>(null);

export function focusBatch(batch: BatchSummary): void {
  focusedBatch.value = batch;
  focusedBatchId.value = batch.batch_id;
}
