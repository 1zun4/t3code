import { pastedTextDisposition } from "@t3tools/client-runtime/text-paste";
import { type LinkedPrompt, sanitizeLinkedPrompt } from "@t3tools/shared/promptLinks";
import { getMessages, msg } from "gt-react";

import { warnAboutHiddenCharacters } from "../components/promptLinks/linkedPrompt";
import { toastManager } from "../components/ui/toast";
import { type DraftId, useComposerDraftStore } from "../composerDraftStore";
import { useSidebarPendingFileDropStore } from "../sidebarPendingFileDropStore";

export function readSharedContent(shared: FormData): {
  readonly prompt: LinkedPrompt;
  readonly files: File[];
} {
  const texts = ["title", "text", "url"].map((name) => String(shared.get(name) ?? "").trim());
  const prompt = sanitizeLinkedPrompt(
    [...new Set(texts)]
      .filter((text, _index, all) => !all.some((other) => other !== text && other.includes(text)))
      .join("\n\n"),
  );
  const files = shared.getAll("images").filter((value) => value instanceof File);
  if (pastedTextDisposition({ text: prompt.text, canAttach: true }) === "inline") {
    return { prompt, files };
  }
  files.push(new File([prompt.text], "shared-text.txt", { type: "text/plain;charset=utf-8" }));
  return { prompt: { ...prompt, text: "" }, files };
}

export async function placeSharedContent(draftId: DraftId): Promise<void> {
  if (!navigator.serviceWorker?.controller) return;
  const shared = await fetch("/share")
    .then((response) => response.formData())
    .catch(() => null);
  if (shared === null) return;

  const { prompt, files } = readSharedContent(shared);
  useComposerDraftStore.getState().setPrompt(draftId, prompt.text);
  if (files.length > 0) {
    useSidebarPendingFileDropStore.getState().queuePendingFileDrop({ target: draftId, files });
  }
  const m = await getMessages();
  warnAboutHiddenCharacters(prompt, m);
  if (prompt.hiddenCharacters === 0) {
    toastManager.add({ type: "info", title: m(msg("Read it before you send.")) });
  }
}
