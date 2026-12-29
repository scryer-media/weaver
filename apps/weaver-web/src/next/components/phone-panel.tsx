import type { ReactNode } from "react";

import { cn } from "@/lib/utils";
import { TextField } from "./controls";
import { Icon, type IconName } from "./icons";

/**
 * The body of a screen's phone panel (the shell's `controlsFlyout`): rows
 * that scroll. The shell pins sign out to the bottom edge below them.
 */
export function PhonePanel({ children }: { children: ReactNode }) {
  return (
    <div className="flex min-h-0 flex-1 flex-col gap-4 overflow-y-auto px-5 py-5">
      {children}
    </div>
  );
}

/** A phone panel's search: full width, and Enter puts the panel away. */
export function PhoneSearch({
  label,
  placeholder,
  value,
  onChange,
  onDone,
  testId,
}: {
  label: string;
  placeholder: string;
  value: string;
  onChange: (next: string) => void;
  onDone: () => void;
  testId?: string;
}) {
  return (
    <TextField
      label={label}
      placeholder={placeholder}
      mono={false}
      value={value}
      onChange={onChange}
      testId={testId}
      onKeyDown={(event) => {
        if (event.key === "Enter") {
          onDone();
        }
      }}
      // 16px keeps iOS from zooming the page when the field takes focus.
      className="h-12 w-full px-4 text-[16px]"
    />
  );
}

/**
 * A phone panel's row: icon, label, an optional second line, and a chevron
 * when it opens something rather than acting at once.
 */
export function PhoneRow({
  icon,
  label,
  detail,
  opens = false,
  disabled = false,
  onClick,
}: {
  icon: IconName;
  label: ReactNode;
  detail?: ReactNode;
  opens?: boolean;
  disabled?: boolean;
  onClick: () => void;
}) {
  return (
    <button
      type="button"
      onClick={onClick}
      disabled={disabled}
      className={cn(
        "flex min-h-12 w-full items-center gap-3 border border-wv-control bg-wv-button px-4 py-2 text-left",
        disabled
          ? "cursor-default text-wv-disabled"
          : "cursor-pointer text-wv-fg hover:bg-wv-button-hover",
      )}
    >
      <Icon name={icon} size={18} className="flex-none" />
      <span className="flex min-w-0 flex-1 flex-col">
        <span className="truncate text-[15px]">{label}</span>
        {detail}
      </span>
      {opens ? (
        <Icon name="open" size={16} className="flex-none text-wv-faint" />
      ) : null}
    </button>
  );
}
