import { createHash } from "node:crypto";
import path from "node:path";
import { extractErrorCode } from "openclaw/plugin-sdk/error-runtime";
import {
  readSessionIngestionState,
  writeSessionIngestionState,
} from "./dreaming-ingestion-state.js";
import {
  deleteMemoryCoreWorkspaceEntry,
  readMemoryCoreWorkspaceEntries,
  SESSION_BACKFILL_REWIND_NAMESPACE,
  writeMemoryCoreWorkspaceEntry,
} from "./dreaming-state.js";
import { readWorkspaceText } from "./memory-workspace-files.js";
import {
  renderSessionCorpusLine,
  SESSION_CORPUS_RELATIVE_DIR,
  type SessionIngestionCandidate,
} from "./session-ingestion.js";

// Baselines have their own prefix alongside corpus slots and the release-era batch digests.
const SESSION_BACKFILL_BASELINE_KEY_PREFIX = "complete-baseline:";

type SessionBackfillRewindCandidate = {
  contentIndex: number;
  /** Present on the physical citation emitted for a logical message. */
  sourceLine?: number;
  hash: string;
  scope: string;
  stateKey: string;
};

type SessionBackfillRewindBatch = {
  version: 1;
  candidates: SessionBackfillRewindCandidate[];
  corpus?: { day: string; firstLine: number };
  applied?: true;
};

type SessionBackfillBaseline = {
  version: 1;
  complete: true;
  agentId: string;
};

export async function markSessionBackfillRewindBaseline(params: {
  workspaceDir: string;
  agentId: string;
}): Promise<void> {
  await writeMemoryCoreWorkspaceEntry<SessionBackfillBaseline>({
    namespace: SESSION_BACKFILL_REWIND_NAMESPACE,
    workspaceDir: params.workspaceDir,
    key: `${SESSION_BACKFILL_BASELINE_KEY_PREFIX}${params.agentId}`,
    value: { version: 1, complete: true, agentId: params.agentId },
  });
}

function isSessionBackfillRewindCandidate(value: unknown): value is SessionBackfillRewindCandidate {
  if (value === null || typeof value !== "object" || Array.isArray(value)) {
    return false;
  }
  const candidate = value as Record<string, unknown>;
  return (
    Number.isInteger(candidate.contentIndex) &&
    (candidate.contentIndex as number) >= 0 &&
    typeof candidate.hash === "string" &&
    candidate.hash.length > 0 &&
    typeof candidate.scope === "string" &&
    candidate.scope.length > 0 &&
    typeof candidate.stateKey === "string" &&
    candidate.stateKey.length > 0
  );
}

function isSessionBackfillRewindBatch(
  value: SessionBackfillRewindBatch | SessionBackfillBaseline,
): value is SessionBackfillRewindBatch {
  return value.version === 1 && "candidates" in value && Array.isArray(value.candidates);
}

function positionKey(candidate: SessionBackfillRewindCandidate, hash = candidate.hash) {
  return JSON.stringify([candidate.stateKey, candidate.contentIndex, hash]);
}

type PendingCorpusLine = { day: string; line: number; source: string; sourceLine: number };
export type SessionBackfillJournal = ReturnType<typeof openSessionBackfillJournal>;

/** Backfill shares these reads within one batch. Its workspace lock protects reservations and writes. */
export function openSessionBackfillJournal(workspaceDir: string) {
  const days = new Map<string, string[]>();
  const legacyLines = new Map<string, Set<string>>();
  const corpusDay = async (day: string) => {
    let lines = days.get(day);
    if (!lines) {
      const raw = await readWorkspaceText(
        workspaceDir,
        path.join(workspaceDir, SESSION_CORPUS_RELATIVE_DIR, day + ".txt"),
      ).catch((error: unknown) => {
        if (extractErrorCode(error) === "ENOENT") {
          return "";
        }
        throw error;
      });
      lines = raw ? raw.replace(/\r\n/g, "\n").replace(/\n$/, "").split("\n") : [];
      days.set(day, lines);
    }
    return lines;
  };

  const read = async () => {
    const applied = new Set<string>();
    const legacyPositions = new Set<string>();
    const rewindFrom = new Map<string, number>();
    const pending = new Map<string, PendingCorpusLine>();
    const entries = await readMemoryCoreWorkspaceEntries<
      SessionBackfillRewindBatch | SessionBackfillBaseline
    >({
      namespace: SESSION_BACKFILL_REWIND_NAMESPACE,
      workspaceDir,
    });
    for (const { value } of entries) {
      if (!isSessionBackfillRewindBatch(value)) {
        continue;
      }
      const corpus = value.corpus;
      let line =
        corpus &&
        Number.isSafeInteger(corpus.firstLine) &&
        corpus.firstLine > 0 &&
        /^\d{4}-\d{2}-\d{2}$/u.test(corpus.day)
          ? corpus.firstLine
          : 0;
      for (const item of value.candidates.filter(isSessionBackfillRewindCandidate)) {
        rewindFrom.set(
          item.stateKey,
          Math.min(rewindFrom.get(item.stateKey) ?? Infinity, item.contentIndex),
        );
        if (value.applied === true) {
          applied.add(item.hash);
        } else if (!corpus) {
          legacyPositions.add(positionKey(item));
        } else if (line && item.sourceLine !== undefined) {
          pending.set(item.hash, {
            day: corpus.day,
            line: line++,
            source: item.stateKey.replace(":", "/"),
            sourceLine: item.sourceLine,
          });
        }
      }
    }
    return { applied, rewindFrom, legacyPositions, pending };
  };

  const location = ({
    contentIndex,
    hash,
    scope,
    stateKey,
  }: SessionIngestionCandidate): SessionBackfillRewindCandidate => ({
    contentIndex,
    hash,
    scope,
    stateKey,
  });
  const write = (value: SessionBackfillRewindBatch) => {
    // Reusing an empty output slot supersedes a reservation that never appended.
    const key = value.corpus
      ? `corpus:${value.corpus.day}:${value.corpus.firstLine}`
      : createHash("sha256").update(JSON.stringify(value.candidates)).digest("hex");
    return writeMemoryCoreWorkspaceEntry({
      namespace: SESSION_BACKFILL_REWIND_NAMESPACE,
      workspaceDir,
      key,
      value,
    });
  };
  let index: ReturnType<typeof read> | undefined;
  const history = () => (index ??= read());
  return {
    async inspect(candidate: SessionIngestionCandidate, checkLegacyPosition: boolean) {
      const { applied, rewindFrom, legacyPositions, pending } = await history();
      if (applied.has(candidate.hash)) {
        return (rewindFrom.get(candidate.stateKey) ?? Infinity) <= candidate.contentIndex
          ? ("applied" as const)
          : ("copy" as const);
      }
      if (candidate.alreadySeen) {
        return "applied" as const;
      }
      const output = pending.get(candidate.hash);
      if (
        output &&
        (await corpusDay(output.day))[output.line - 1] ===
          renderSessionCorpusLine(output.source, output.sourceLine, candidate.snippet)
      ) {
        return output;
      }
      if (
        checkLegacyPosition &&
        legacyPositions.has(positionKey(candidate, candidate.physicalHash))
      ) {
        let lines = legacyLines.get(candidate.day);
        if (!lines) {
          lines = new Set(await corpusDay(candidate.day));
          legacyLines.set(candidate.day, lines);
        }
        if (lines.has(candidate.rendered)) {
          return "legacy" as const;
        }
      }
      return undefined;
    },
    async recordCopies(copies: SessionIngestionCandidate[]) {
      if (copies.length) {
        await write({ version: 1, candidates: copies.map(location), applied: true });
      }
    },
    async reserve(
      day: string,
      appends: SessionIngestionCandidate[],
      positions: SessionIngestionCandidate[],
    ) {
      const emitted = new Set(appends);
      // Output representatives are in corpus order; the remaining locations own rollback only.
      const candidates = [
        ...appends.map((candidate) => ({
          ...location(candidate),
          sourceLine: candidate.lineNumber,
        })),
        ...positions.filter((candidate) => !emitted.has(candidate)).map(location),
      ];
      const corpus = appends.length
        ? { day, firstLine: (await corpusDay(day)).length + 1 }
        : undefined;
      const value: SessionBackfillRewindBatch = {
        version: 1,
        candidates,
        ...(corpus ? { corpus } : {}),
      };
      await write(value);
      return () => write({ ...value, applied: true });
    },
  };
}

export async function rewindSessionBackfillIngestionState(params: {
  workspaceDir: string;
  agentId: string;
}): Promise<{
  completeCoverage: boolean;
  rewoundCandidates: number;
}> {
  const entries = await readMemoryCoreWorkspaceEntries<
    SessionBackfillRewindBatch | SessionBackfillBaseline
  >({
    namespace: SESSION_BACKFILL_REWIND_NAMESPACE,
    workspaceDir: params.workspaceDir,
  });
  const completeCoverage = entries.some(
    (entry) =>
      entry.key === `${SESSION_BACKFILL_BASELINE_KEY_PREFIX}${params.agentId}` &&
      "complete" in entry.value &&
      entry.value.agentId === params.agentId,
  );
  const batchEntries = entries.filter((entry) => isSessionBackfillRewindBatch(entry.value));
  const candidates = batchEntries.flatMap((entry) =>
    isSessionBackfillRewindBatch(entry.value)
      ? entry.value.candidates.filter(isSessionBackfillRewindCandidate)
      : [],
  );
  if (candidates.length === 0) {
    await deleteSessionBackfillRewindBatches(params.workspaceDir, batchEntries);
    return { completeCoverage, rewoundCandidates: 0 };
  }

  const state = await readSessionIngestionState(params.workspaceDir);
  const removedHashesByScope = new Map<string, Set<string>>();
  const rewindLineByStateKey = new Map<string, number>();
  for (const candidate of candidates) {
    const hashes = removedHashesByScope.get(candidate.scope) ?? new Set<string>();
    hashes.add(candidate.hash);
    removedHashesByScope.set(candidate.scope, hashes);
    rewindLineByStateKey.set(
      candidate.stateKey,
      Math.min(
        rewindLineByStateKey.get(candidate.stateKey) ?? candidate.contentIndex,
        candidate.contentIndex,
      ),
    );
  }

  const seenMessages = { ...state.seenMessages };
  for (const [scope, removedHashes] of removedHashesByScope) {
    const remaining = (seenMessages[scope] ?? []).filter((hash) => !removedHashes.has(hash));
    if (remaining.length > 0) {
      seenMessages[scope] = remaining;
    } else {
      delete seenMessages[scope];
    }
  }
  const files = { ...state.files };
  // Rollback intentionally reopens only the journaled backfill range. Every
  // non-backfill hash stays tracked, so later live-ingestion work remains skipped.
  for (const [stateKey, lastContentLine] of rewindLineByStateKey) {
    const current = files[stateKey];
    if (current) {
      files[stateKey] = {
        ...current,
        lastContentLine: Math.min(current.lastContentLine, lastContentLine),
      };
    }
  }
  await writeSessionIngestionState(params.workspaceDir, { ...state, files, seenMessages });
  await deleteSessionBackfillRewindBatches(params.workspaceDir, batchEntries);
  return { completeCoverage, rewoundCandidates: candidates.length };
}

async function deleteSessionBackfillRewindBatches(
  workspaceDir: string,
  entries: Array<{ key: string }>,
): Promise<void> {
  const deletions = entries.map((entry) =>
    deleteMemoryCoreWorkspaceEntry({
      namespace: SESSION_BACKFILL_REWIND_NAMESPACE,
      workspaceDir,
      key: entry.key,
    }),
  );
  try {
    await Promise.all(deletions);
  } finally {
    // A failed deletion cannot leave journal mutations running after rollback returns.
    await Promise.allSettled(deletions);
  }
}

function belongsToAgentSeenState(key: string, agentId: string): boolean {
  const archivePrefix = "archive:";
  if (!key.startsWith(archivePrefix)) {
    return key.startsWith(`${agentId}:`);
  }
  const archiveAgentEnd = key.indexOf(":", archivePrefix.length);
  if (archiveAgentEnd === -1) {
    return agentId === "archive";
  }
  return key.slice(archivePrefix.length, archiveAgentEnd) === agentId;
}

export async function resetSessionBackfillIngestionState(params: {
  workspaceDir: string;
  agentId: string;
}): Promise<void> {
  const state = await readSessionIngestionState(params.workspaceDir);
  await writeSessionIngestionState(params.workspaceDir, {
    ...state,
    files: Object.fromEntries(
      Object.entries(state.files).filter(([key]) => !key.startsWith(`${params.agentId}:`)),
    ),
    seenMessages: Object.fromEntries(
      Object.entries(state.seenMessages).filter(
        ([key]) => !belongsToAgentSeenState(key, params.agentId),
      ),
    ),
  });
}
