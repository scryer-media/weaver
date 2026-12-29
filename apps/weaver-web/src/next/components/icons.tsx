// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import {
  Activity,
  ArchiveRestore,
  ArrowDown,
  ArrowDownToLine,
  ArrowLeft,
  ArrowLeftRight,
  ArrowRight,
  ArrowUp,
  ArrowUpDown,
  ArrowUpFromLine,
  ArrowUpToLine,
  BookA,
  CalendarClock,
  ChartPie,
  ChevronDown,
  ChevronLeft,
  Check,
  ChevronRight,
  CircleArrowUp,
  CircleStop,
  CircleX,
  Copy,
  Cpu,
  createLucideIcon,
  DatabaseBackup,
  EllipsisVertical,
  Eraser,
  ExternalLink,
  Eye,
  EyeOff,
  File,
  FileDown,
  FileSearch,
  FileTerminal,
  FileUp,
  FolderOpen,
  FolderPen,
  FolderPlus,
  FolderTree,
  FolderX,
  Gauge,
  Globe,
  HardDriveUpload,
  Heart,
  History,
  KeyRound,
  KeySquare,
  Link,
  Languages,
  ListChecks,
  ListRestart,
  Lock,
  LockOpen,
  LogOut,
  Menu,
  MonitorSmartphone,
  Network,
  Pause,
  Play,
  PlugZap,
  QrCode,
  Plus,
  RefreshCw,
  RotateCcw,
  RotateCw,
  Route,
  Rss,
  Save,
  ScrollText,
  Search,
  Server,
  Settings,
  Shield,
  Signal,
  Split,
  ShieldCheck,
  SlidersHorizontal,
  SquarePen,
  SquareTerminal,
  Star,
  Tag,
  Trash2,
  Undo2,
  Waypoints,
  Webhook,
  Workflow,
  Wrench,
  X,
  Zap,
  type LucideIcon,
} from "lucide-react";

/**
 * A folder watched by an eye — lucide has no such icon, so it is drawn in
 * lucide's own badge style: the folder outline stops short of a small eye in
 * the lower right, the way `FolderSearch` makes room for its magnifier.
 */
const FolderEye = createLucideIcon("folder-eye", [
  [
    "path",
    {
      d: "M9 20H4a2 2 0 0 1-2-2V5a2 2 0 0 1 2-2h3.9a2 2 0 0 1 1.69.9l.81 1.2a2 2 0 0 0 1.67.9H20a2 2 0 0 1 2 2v3",
      key: "folder",
    },
  ],
  [
    "path",
    {
      d: "M10.537 17.009a.6.6 0 0 1 0-.418 6.45 6.45 0 0 1 11.926 0 .6.6 0 0 1 0 .418 6.45 6.45 0 0 1-11.926 0",
      key: "eye",
    },
  ],
  ["circle", { cx: "16.5", cy: "16.8", r: "1.6", key: "pupil" }],
]);

/**
 * Every icon the Next interface draws, named by what it means rather than by
 * its picture.
 *
 * Screens take icons from here and never from `lucide-react` directly, so one
 * idea keeps one icon wherever it appears: categories are always the folder
 * tree, adding anything is always the plus, removing anything is always the
 * bin. A new use either reuses a meaning below or adds one here.
 */
export const ICONS = {
  // Places: the navigation, and the settings panels.
  downloads: ArrowDownToLine,
  history: History,
  monitoring: Activity,
  systemInfo: Cpu,
  logs: ScrollText,
  more: Menu,
  post: ArrowUpFromLine,
  settings: Settings,
  general: SlidersHorizontal,
  providers: Server,
  shares: HardDriveUpload,
  security: Shield,
  devices: MonitorSmartphone,
  linkDevice: QrCode,
  rss: Rss,
  signal: Signal,
  categories: FolderTree,
  networking: Network,
  networkOverview: Workflow,
  egress: Globe,
  proxies: Waypoints,
  routes: Route,
  rules: Split,
  dns: BookA,
  bandwidth: Gauge,
  compare: ArrowLeftRight,
  quota: ChartPie,
  speedTest: Zap,
  schedules: CalendarClock,
  postProcessing: SquareTerminal,
  scriptConfiguration: Wrench,
  scriptList: FileTerminal,
  secrets: KeySquare,
  scriptRuns: ListChecks,
  webhooks: Webhook,
  watchFolder: FolderEye,
  backup: DatabaseBackup,

  // Things.
  file: File,
  tags: Tag,

  // Actions.
  add: Plus,
  edit: SquarePen,
  remove: Trash2,
  archive: FolderX,
  forget: Eraser,
  cancelDownload: CircleX,
  stopScripts: CircleStop,
  pause: Pause,
  resume: Play,
  redownload: ListRestart,
  reprocess: RotateCw,
  reset: RotateCcw,
  refresh: RefreshCw,
  topOfQueue: ArrowUpToLine,
  priority: ArrowUpDown,
  moveUp: ArrowUp,
  moveDown: ArrowDown,
  save: Save,
  revert: Undo2,
  back: ArrowLeft,
  go: ArrowRight,
  copy: Copy,
  copied: Check,
  supported: Check,
  unsupported: X,
  downloadFile: FileDown,
  chooseFile: FileUp,
  inspectFile: FileSearch,
  restore: ArchiveRestore,
  browse: FolderOpen,
  createFolder: FolderPlus,
  changeFolder: FolderPen,
  test: PlugZap,
  trust: ShieldCheck,
  password: KeyRound,
  show: Eye,
  hide: EyeOff,
  language: Languages,
  lock: Lock,
  unlock: LockOpen,
  signOut: LogOut,
  close: X,
  menu: Menu,
  moreActions: EllipsisVertical,
  update: CircleArrowUp,
  external: ExternalLink,
  sponsor: Heart,
  favorite: Star,
  search: Search,
  pasteLink: Link,
  ticked: Check,

  // Affordances: what a control does when it is not a named action.
  dropdown: ChevronDown,
  expand: ChevronRight,
  open: ChevronRight,
  previous: ChevronLeft,
  next: ChevronRight,
} as const satisfies Record<string, LucideIcon>;

export type IconName = keyof typeof ICONS;

/** One stroke weight everywhere; the size is the only thing a context picks. */
export const ICON_STROKE = 1.75;

export function Icon({
  name,
  size = 14,
  className,
}: {
  name: IconName;
  size?: number;
  className?: string;
}) {
  const Glyph = ICONS[name];
  return (
    <Glyph
      aria-hidden="true"
      size={size}
      strokeWidth={ICON_STROKE}
      className={className}
    />
  );
}
