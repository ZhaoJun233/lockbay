import {
  clampRatio,
  DEFAULT_REPO_LAYOUT_PREFS,
  type RepoLayoutPrefs,
  type TerminalSplitDirection,
  type ThreePaneLayout,
} from "./layoutPrefsSchema";
import { SLOT_IDS } from "./useWorkbenchLayout";

const SPLIT_RATIO_MIN = 0.2;
const SPLIT_RATIO_MAX = 0.8;
export const SPLIT_RATIO_DEFAULT = 0.5;
export const MIN_PANE_WIDTH_PX = 200;
export const MIN_PANE_HEIGHT_PX = 140;
const SASH_PX = 1;

type TerminalSplitMode =
  "single" | "split-2-h" | "split-2-v" | "split-3-left" | "split-3-top" | "split-4";

interface PaneGridPlacement {
  readonly slotId: string;
  readonly gridColumn: string;
  readonly gridRow: string;
}

interface SplitSashPlacement {
  readonly kind: "col" | "row";
  readonly gridColumn: string;
  readonly gridRow: string;
  readonly ratio: number;
  readonly minRatio: number;
  readonly maxRatio: number;
}

export interface TerminalGridGeometry {
  readonly mode: TerminalSplitMode;
  readonly gridTemplateColumns: string;
  readonly gridTemplateRows: string;
  readonly placements: Readonly<Record<string, PaneGridPlacement>>;
  readonly sashes: readonly SplitSashPlacement[];
  readonly colRatio: number;
  readonly rowRatio: number;
}

type Bounds = { readonly min: number; readonly max: number };
const MODE_SPECS: Readonly<Record<TerminalSplitMode, string>> = {
  single: "1 / 2|1 / 2;",
  "split-2-h": "1 / 2|1 / 2,3 / 4|1 / 2;col|2 / 3|1 / 2",
  "split-2-v": "1 / 2|1 / 2,1 / 2|3 / 4;row|1 / 2|2 / 3",
  "split-3-left": "1 / 2|1 / 4,3 / 4|1 / 2,3 / 4|3 / 4;col|2 / 3|1 / 4,row|3 / 4|2 / 3",
  "split-3-top": "1 / 2|1 / 2,3 / 4|1 / 2,1 / 4|3 / 4;col|2 / 3|1 / 2,row|1 / 4|2 / 3",
  "split-4": "1 / 2|1 / 2,3 / 4|1 / 2,1 / 2|3 / 4,3 / 4|3 / 4;col|2 / 3|1 / 4,row|1 / 4|2 / 3",
};

export function computeSplitRatioBounds(containerPx: number, minPanePx: number): Bounds {
  if (!Number.isFinite(containerPx) || containerPx <= 0)
    return { min: SPLIT_RATIO_MIN, max: SPLIT_RATIO_MAX };
  if (containerPx <= minPanePx * 2) return { min: SPLIT_RATIO_DEFAULT, max: SPLIT_RATIO_DEFAULT };
  const min = Math.round(Math.max(SPLIT_RATIO_MIN, minPanePx / containerPx) * 10000) / 10000;
  const max = Math.round(Math.min(SPLIT_RATIO_MAX, 1 - minPanePx / containerPx) * 10000) / 10000;
  return min >= max ? { min: SPLIT_RATIO_DEFAULT, max: SPLIT_RATIO_DEFAULT } : { min, max };
}

export function clampSplitRatioForContainer(ratio: number, px: number, minPx: number): number {
  const b = computeSplitRatioBounds(px, minPx);
  return clampRatio(ratio, b.min, b.max, SPLIT_RATIO_DEFAULT);
}

const track = (r: number): string =>
  `minmax(0, ${r}fr) ${SASH_PX}px minmax(0, ${Math.round((1 - r) * 10000) / 10000}fr)`;

function resolveMode(
  n: number,
  dir: TerminalSplitDirection,
  three: ThreePaneLayout,
): TerminalSplitMode {
  if (n <= 1) return "single";
  if (n === 2) return dir === "vertical" ? "split-2-v" : "split-2-h";
  if (n === 3) return three === "top-main" ? "split-3-top" : "split-3-left";
  return "split-4";
}

export function computeTerminalGridGeometry(opts: {
  readonly visibleSlotIds: readonly string[];
  readonly splitDirection: TerminalSplitDirection;
  readonly threePaneLayout: ThreePaneLayout;
  readonly colRatio: number;
  readonly rowRatio: number;
  readonly containerWidth?: number;
  readonly containerHeight?: number;
}): TerminalGridGeometry {
  const slots = opts.visibleSlotIds.slice(0, 4);
  const cb = computeSplitRatioBounds(opts.containerWidth ?? 0, MIN_PANE_WIDTH_PX);
  const rb = computeSplitRatioBounds(opts.containerHeight ?? 0, MIN_PANE_HEIGHT_PX);
  const colRatio = clampRatio(opts.colRatio, cb.min, cb.max, SPLIT_RATIO_DEFAULT);
  const rowRatio = clampRatio(opts.rowRatio, rb.min, rb.max, SPLIT_RATIO_DEFAULT);
  const mode = resolveMode(slots.length, opts.splitDirection, opts.threePaneLayout);
  const [coordsRaw = "", sashesRaw = ""] = MODE_SPECS[mode].split(";");
  const coordSpecs = coordsRaw ? coordsRaw.split(",") : [];
  const placements: Record<string, PaneGridPlacement> = {};
  slots.forEach((slotId, i) => {
    const [gridColumn, gridRow] = (coordSpecs[i] ?? "").split("|");
    if (gridColumn && gridRow) placements[slotId] = { slotId, gridColumn, gridRow };
  });
  const sashes = (sashesRaw ? sashesRaw.split(",") : []).map((raw) => {
    const [kindRaw, gridColumn = "", gridRow = ""] = raw.split("|");
    const kind: "col" | "row" = kindRaw === "row" ? "row" : "col";
    const b = kind === "col" ? cb : rb;
    const ratio = kind === "col" ? colRatio : rowRatio;
    return { kind, gridColumn, gridRow, ratio, minRatio: b.min, maxRatio: b.max };
  });
  return {
    mode,
    gridTemplateColumns: mode === "single" || mode === "split-2-v" ? "1fr" : track(colRatio),
    gridTemplateRows: mode === "single" || mode === "split-2-h" ? "1fr" : track(rowRatio),
    placements,
    sashes,
    colRatio,
    rowRatio,
  };
}

export function resolveRepoLayoutPrefs(
  byRepo: Readonly<Record<string, RepoLayoutPrefs>>,
  repoRoot: string | null,
  fallbackPaneCount = 2,
): RepoLayoutPrefs {
  if (repoRoot && Object.hasOwn(byRepo, repoRoot) && byRepo[repoRoot]) return byRepo[repoRoot];
  const count = Math.min(4, Math.max(1, Math.round(fallbackPaneCount)));
  return { ...DEFAULT_REPO_LAYOUT_PREFS, openSlotIds: SLOT_IDS.slice(0, count) };
}

export function computeNextOpenedSlotIds(
  openSlotIds: readonly string[],
  slotId?: string,
): { readonly nextIds: readonly string[]; readonly openedId: string | null } {
  const unique = Array.from(new Set(openSlotIds));
  if (slotId !== undefined) {
    if (unique.includes(slotId)) return { nextIds: unique, openedId: slotId };
    const nextIds = unique.length < 4 ? [...unique, slotId] : [...unique.slice(0, 3), slotId];
    return { nextIds, openedId: slotId };
  }
  const candidate = SLOT_IDS.find((id) => !unique.includes(id));
  return candidate
    ? { nextIds: [...unique, candidate], openedId: candidate }
    : { nextIds: unique, openedId: null };
}

export const computeNextClosedSlotIds = (openIds: readonly string[], slotId: string) =>
  openIds.filter((id) => id !== slotId);
export function resolveStartAllSlotIds(openSlotIds: readonly string[]): readonly string[] {
  const valid = new Set<string>(SLOT_IDS);
  const filtered = Array.from(new Set(openSlotIds.filter((id) => valid.has(id))));
  return filtered.length > 0 ? filtered : ["agent-1"];
}
