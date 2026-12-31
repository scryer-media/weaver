// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import {
  Fragment,
  useEffect,
  useId,
  useRef,
  useState,
  type ReactNode,
  type Ref,
} from "react";
import { androidApp } from "@/lib/android-bridge";
import { useTranslate } from "@/lib/context/translate-context";
import { usePasswordManagerIgnore } from "@/lib/password-manager";
import { menuMargin } from "@/lib/tv-safe-area";
import { cn } from "@/lib/utils";
import { Eyebrow } from "./chrome";
import { Icon, type IconName } from "./icons";
import { Menu, MenuCheckItem, MenuItem } from "./Menu";
import { onTv } from "./tv-frame";
import { testIds } from "@/next/testids";

/* ------------------------------------------------------------------ buttons */

/**
 * At phone width every button is a 44px touch target with rounded corners and
 * a larger label; from `sm` up it keeps its desktop size and square corners.
 */
const PHONE_BUTTON =
  "wv-touch:h-11 wv-touch:rounded-wv-control wv-touch:text-[14px]";
/** The look of a secondary action, button or link. */
const SECONDARY =
  "flex cursor-pointer items-center justify-center whitespace-nowrap border border-wv-control bg-wv-button font-medium wv-touch:bg-transparent";
const SECONDARY_SIZE = {
  default: "h-[34px] px-[14px] text-[13px]",
  compact: "h-8 px-3 text-[12.5px]",
};
const SECONDARY_ON =
  "text-wv-fg hover:border-wv-control-hover hover:bg-wv-button-hover";
/** A field at phone width: as tall as a button, rounded, and 16px text so a phone browser does not zoom in on focus. */
const PHONE_FIELD =
  "wv-touch:h-11 wv-touch:rounded-wv-control wv-touch:text-[16px]";

/**
 * The top bar's right-hand cluster is always
 * `[contextual control] [secondary] [primary]`, and these three are the whole
 * button vocabulary. A button may lead with an icon from `ICONS`, named by the
 * action it performs; the label always stays.
 */
export function PrimaryButton({
  children,
  icon,
  onClick,
  disabled,
  className,
  title,
  type = "button",
  testId,
}: {
  children: ReactNode;
  /** A leading icon, named by the action. */
  icon?: IconName;
  onClick?: () => void;
  disabled?: boolean;
  className?: string;
  title?: string;
  /** `submit` only inside a real form, where Enter should press it. */
  type?: "button" | "submit";
  testId?: string;
}) {
  return (
    <button
      type={type}
      data-testid={testId}
      title={title}
      onClick={onClick}
      disabled={disabled}
      className={cn(
        "flex h-[34px] cursor-pointer items-center justify-center whitespace-nowrap px-4 text-[13px] font-medium wv-touch:px-5",
        PHONE_BUTTON,
        disabled
          ? // On a touch screen it sits on a card of the same colour, so an edge keeps it a button.
            "cursor-default bg-wv-button text-wv-disabled wv-touch:ring-1 wv-touch:ring-wv-control wv-touch:ring-inset"
          : "bg-wv-accent text-wv-on-accent hover:bg-wv-accent-hover",
        className,
      )}
    >
      {icon === undefined ? null : (
        <Icon name={icon} size={14} className="-ml-[2px] mr-[7px] flex-none" />
      )}
      {children}
    </button>
  );
}

export function SecondaryButton({
  children,
  icon,
  onClick,
  disabled,
  className,
  title,
  size = "default",
  testId,
  menuOpen,
  expanded,
  ref,
}: {
  children: ReactNode;
  /** A leading icon, named by the action. */
  icon?: IconName;
  onClick?: () => void;
  disabled?: boolean;
  className?: string;
  title?: string;
  /** `compact` is the 32px action a detail header carries four of. */
  size?: "default" | "compact";
  testId?: string;
  /** Set when the button opens a `Menu`: whether that menu is open. */
  menuOpen?: boolean;
  /** Set when the button slides a part of the page open: whether it is open. */
  expanded?: boolean;
  ref?: Ref<HTMLButtonElement>;
}) {
  const triggersMenu = menuOpen !== undefined;
  return (
    <button
      ref={ref}
      type="button"
      data-testid={testId}
      data-wv-menu-trigger={triggersMenu ? "" : undefined}
      aria-haspopup={triggersMenu ? "menu" : undefined}
      aria-expanded={menuOpen ?? expanded}
      title={title}
      onClick={onClick}
      disabled={disabled}
      className={cn(
        SECONDARY,
        SECONDARY_SIZE[size],
        PHONE_BUTTON,
        disabled ? "cursor-default text-wv-disabled" : SECONDARY_ON,
        className,
      )}
    >
      {icon === undefined ? null : (
        <Icon
          name={icon}
          size={size === "compact" ? 13 : 14}
          className="-ml-[2px] mr-[7px] flex-none"
        />
      )}
      {children}
    </button>
  );
}

/** A link drawn as a {@link SecondaryButton}, for an address another program opens. */
export function SecondaryLink({
  children,
  href,
  newTab = false,
  testId,
}: {
  children: ReactNode;
  href: string;
  newTab?: boolean;
  testId?: string;
}) {
  return (
    <a
      href={href}
      target={newTab ? "_blank" : undefined}
      rel={newTab ? "noopener noreferrer" : undefined}
      data-testid={testId}
      className={cn(
        SECONDARY,
        SECONDARY_SIZE.default,
        PHONE_BUTTON,
        SECONDARY_ON,
      )}
    >
      {children}
    </a>
  );
}

export function DangerButton({
  children,
  icon,
  onClick,
  disabled,
  className,
  size = "default",
  solid = false,
  testId,
}: {
  children: ReactNode;
  /** A leading icon, named by the action. */
  icon?: IconName;
  onClick?: () => void;
  disabled?: boolean;
  className?: string;
  size?: "default" | "compact";
  /** Filled red, for the most destructive of two destructive choices side by side. */
  solid?: boolean;
  testId?: string;
}) {
  return (
    <button
      type="button"
      data-testid={testId}
      onClick={onClick}
      disabled={disabled}
      className={cn(
        "flex cursor-pointer items-center justify-center border font-medium whitespace-nowrap",
        solid
          ? "!border-wv-error bg-wv-error text-wv-on-error"
          : "!border-wv-danger-border bg-wv-button text-wv-error-text",
        size === "compact"
          ? "h-8 px-3 text-[12.5px]"
          : "h-[34px] px-[14px] text-[13px]",
        PHONE_BUTTON,
        !solid && "wv-touch:bg-transparent",
        disabled
          ? "cursor-default opacity-50"
          : solid
            ? "hover:!border-wv-error-text hover:bg-wv-error-text"
            : "hover:!border-wv-danger-border-hover hover:bg-wv-danger-bg-hover",
        className,
      )}
    >
      {icon === undefined ? null : (
        <Icon
          name={icon}
          size={size === "compact" ? 13 : 14}
          className="-ml-[2px] mr-[7px] flex-none"
        />
      )}
      {children}
    </button>
  );
}

/* ------------------------------------------------------------------- toggle */

/**
 * Square switch with a mono ON/OFF caption.
 *
 * Two sizes: forms use 38×20 with a 14px knob, table cells 34×18 with a 12px
 * knob and no caption — the column header already says what the switch means.
 *
 * At phone width both are the rounded 52×30 switch with a 20px knob and no
 * caption, filled with the accent when on, and answer a touch a little beyond
 * their edge so the target is 48px tall.
 */
export function Toggle({
  checked,
  onChange,
  label,
  size = "form",
  disabled,
  testId,
}: {
  checked: boolean;
  onChange: (next: boolean) => void;
  /** Accessible name; the visible caption is always ON/OFF. */
  label: string;
  size?: "form" | "table";
  disabled?: boolean;
  testId?: string;
}) {
  const t = useTranslate();
  const table = size === "table";
  return (
    <div className="flex items-center gap-[11px]">
      {table ? null : (
        <span
          aria-hidden="true"
          className={cn(
            "font-wv-mono text-[11px] uppercase tracking-[0.12em] wv-touch:hidden",
            checked ? "text-wv-fg" : "text-wv-muted",
          )}
        >
          {checked ? t("next.common.on") : t("next.common.off")}
        </span>
      )}
      <button
        type="button"
        role="switch"
        data-testid={testId}
        aria-checked={checked}
        aria-label={label}
        disabled={disabled}
        onClick={() => onChange(!checked)}
        className={cn(
          "flex flex-none cursor-pointer items-center border p-[2px]",
          table ? "h-[18px] w-[34px]" : "h-5 w-[38px]",
          "wv-touch:relative wv-touch:h-[30px] wv-touch:w-[52px] wv-touch:rounded-[15px] wv-touch:px-1 wv-touch:after:absolute wv-touch:after:-inset-x-1 wv-touch:after:-inset-y-[9px] wv-touch:after:content-['']",
          checked
            ? "justify-end border-wv-accent bg-wv-accent/18 wv-touch:bg-wv-accent"
            : "justify-start border-wv-control bg-wv-button wv-touch:border-[1.5px] wv-touch:bg-transparent",
          disabled && "cursor-default opacity-50",
        )}
      >
        <span
          className={cn(
            table ? "size-3" : "size-[14px]",
            "wv-touch:size-5 wv-touch:rounded-full",
            checked
              ? "bg-wv-accent wv-touch:bg-wv-on-accent"
              : "bg-wv-control-hover-strong wv-touch:bg-wv-control",
          )}
        />
      </button>
    </div>
  );
}

/* ----------------------------------------------------------------- checkbox */

/**
 * The 14px selection square. Its empty border is the faint text colour, about
 * 4:1 against the list ground, so the box does not fade into the rows.
 *
 * Rows own the click that opens them, so the box stops propagation itself —
 * every caller would otherwise have to remember to, and one that forgot would
 * open a job when you meant to tick it.
 *
 * At phone width the square is 24px, rounded, and ticked with a check mark.
 */
export function CheckBox({
  checked,
  onChange,
  label,
  disabled = false,
  className,
  testId,
}: {
  checked: boolean;
  onChange: (next: boolean) => void;
  /** Accessible name; the box itself carries no visible text. */
  label: string;
  disabled?: boolean;
  className?: string;
  testId?: string;
}) {
  return (
    <button
      type="button"
      role="checkbox"
      data-testid={testId}
      aria-checked={checked}
      aria-label={label}
      disabled={disabled}
      onClick={(event) => {
        event.stopPropagation();
        if (!disabled) {
          onChange(!checked);
        }
      }}
      className={cn(
        "group flex items-center",
        disabled ? "cursor-default opacity-40" : "cursor-pointer",
        className,
      )}
    >
      <span
        aria-hidden="true"
        className={cn(
          "flex size-3.5 flex-none items-center justify-center border wv-touch:size-6 wv-touch:rounded-wv-check wv-touch:border-[1.5px]",
          checked
            ? "!border-wv-accent bg-wv-accent text-wv-on-accent"
            : cn(
                "!border-wv-faint wv-touch:!border-wv-control",
                !disabled && "group-hover:!border-wv-muted",
              ),
        )}
      >
        {checked ? (
          <Icon name="ticked" size={16} className="hidden wv-touch:block" />
        ) : null}
      </span>
    </button>
  );
}

/* ---------------------------------------------------------------- segmented */

export function Segmented<T extends string>({
  value,
  options,
  onChange,
  label,
  size = "form",
  className,
  testId,
}: {
  value: T;
  /** An option can be shown and not offered, such as a test a feed cannot run. */
  options: readonly { value: T; label: string; disabled?: boolean }[];
  onChange: (next: T) => void;
  label: string;
  /** `compact` is the 28px mono variant the pagination bar's row count takes. */
  size?: "form" | "compact";
  className?: string;
  testId?: string;
}) {
  const compact = size === "compact";
  return (
    <div
      role="radiogroup"
      data-testid={testId}
      aria-label={label}
      className={cn(
        "flex border border-wv-control",
        compact ? "bg-wv-button" : "bg-wv-input",
        "wv-touch:overflow-hidden wv-touch:rounded-wv-segment wv-touch:bg-transparent",
        className,
      )}
    >
      {options.map((option, index) => {
        const active = option.value === value;
        return (
          <button
            key={option.value}
            type="button"
            role="radio"
            data-testid={
              testId === undefined
                ? undefined
                : testIds.option(testId, option.value)
            }
            aria-checked={active}
            disabled={option.disabled}
            onClick={() => onChange(option.value)}
            className={cn(
              "flex items-center whitespace-nowrap",
              option.disabled
                ? "cursor-default opacity-50"
                : "cursor-pointer hover:text-wv-strong",
              compact
                ? "h-[28px] px-[11px] font-wv-mono text-[11.5px] wv-touch:h-11 wv-touch:px-3 wv-touch:text-[13px]"
                : "h-8 px-[13px] text-[12.5px] wv-touch:h-11 wv-touch:flex-1 wv-touch:justify-center wv-touch:text-[14px]",
              index > 0 && "border-l border-wv-control",
              active
                ? cn(
                    "bg-wv-segment-active font-medium text-wv-strong",
                    "wv-touch:bg-wv-chosen",
                  )
                : "text-wv-muted",
            )}
          >
            {option.label}
          </button>
        );
      })}
    </div>
  );
}

/* --------------------------------------------------------------- unit strip */

/**
 * The unit the number beside it is typed in: one pressed segment of a short
 * strip, each segment the unit's own short word.
 */
export function UnitStrip<T extends string>({
  options,
  value,
  onChange,
}: {
  options: readonly { value: T; label: string }[];
  value: T;
  onChange: (next: T) => void;
}) {
  return (
    <div className="flex border border-wv-control bg-wv-input wv-touch:overflow-hidden wv-touch:rounded-wv-segment">
      {options.map((option, index) => (
        <button
          key={option.value}
          type="button"
          aria-pressed={value === option.value}
          onClick={() => onChange(option.value)}
          className={cn(
            "flex h-8 cursor-pointer items-center px-[13px] font-wv-mono text-[12px] wv-touch:h-11",
            index > 0 && "border-l border-wv-control",
            value === option.value
              ? "bg-wv-segment-active font-medium text-wv-strong"
              : "text-wv-muted hover:text-wv-strong",
          )}
        >
          {option.label}
        </button>
      ))}
    </div>
  );
}

/* ------------------------------------------------------------------- select */

/**
 * A real dropdown, styled like the Downloads menus — the prototype cycled
 * options on click, which the handoff explicitly calls out as prototype-only.
 *
 * The menu is pinned to the viewport under its trigger rather than placed
 * inside the trigger's box: a Select near the foot of a scrolling panel — a
 * dialog's body, a settings list — would otherwise have its options cut off at
 * the panel's edge.
 */
export function Select<T extends string>({
  value,
  options,
  onChange,
  label,
  icon,
  className,
  menuClassName,
  disabled = false,
  placeholder,
  testId,
}: {
  value: T;
  /** Options that share a `group` sit together under its name. */
  options: readonly {
    value: T;
    label: string;
    icon?: ReactNode;
    group?: string;
  }[];
  onChange: (next: T) => void;
  label: string;
  /** What the trigger says while the value is none of the options. */
  placeholder?: string;
  /** Shown before the current choice, for a control without a visible label. */
  icon?: IconName;
  className?: string;
  menuClassName?: string;
  disabled?: boolean;
  testId?: string;
}) {
  const { placement, setPlacement, triggerRef, open } = usePinnedMenu();
  const current = options.find((option) => option.value === value);
  let longest = placeholder ?? "";
  for (const option of options) {
    if (option.label.length > longest.length) longest = option.label;
  }

  return (
    <div className="relative min-w-0 max-w-full">
      <button
        ref={triggerRef}
        type="button"
        data-wv-menu-trigger=""
        data-testid={testId}
        disabled={disabled}
        aria-haspopup="listbox"
        aria-expanded={open}
        aria-label={label}
        onClick={(event) =>
          setPlacement(open ? null : placeMenu(event.currentTarget))
        }
        className={cn(
          "flex h-[34px] min-w-[min(208px,100%)] max-w-full items-center justify-between gap-3 border border-wv-control bg-wv-input px-3 text-[13px] wv-touch:px-4",
          PHONE_BUTTON,
          disabled
            ? "cursor-default text-wv-disabled"
            : "cursor-pointer text-wv-fg hover:border-wv-control-hover-strong",
          className,
        )}
      >
        {icon ? (
          <Icon
            name={icon}
            size={13}
            className="-mr-1 flex-none text-wv-muted"
          />
        ) : null}
        {current?.icon}
        <span className="grid min-w-0 flex-1 text-left">
          <span
            data-testid={
              testId === undefined ? undefined : testIds.selected(testId, value)
            }
            className={cn(
              "col-start-1 row-start-1 truncate",
              !current && placeholder && "text-wv-muted",
            )}
          >
            {current?.label ?? placeholder ?? value}
          </span>
          {/* Holds the trigger, and so its menu, as wide as its longest entry whichever is chosen. */}
          <span
            aria-hidden
            className="invisible col-start-1 row-start-1 h-0 truncate"
          >
            {longest}
          </span>
        </span>
        <Icon name="dropdown" size={13} className="flex-none text-wv-muted" />
      </button>
      <Menu
        open={open}
        onDismiss={() => setPlacement(null)}
        label={label}
        testId={testId === undefined ? undefined : testIds.menu(testId)}
        className={cn("fixed overflow-y-auto", menuClassName)}
        style={placement ?? undefined}
      >
        {options.map((option, index) => (
          <Fragment key={option.value}>
            {option.group === undefined ||
            option.group === options[index - 1]?.group ? null : (
              <Eyebrow tone="rail" className="px-3 pt-3 pb-1 wv-touch:px-4">
                {option.group}
              </Eyebrow>
            )}
            <MenuItem
              selected={option.value === value}
              testId={
                testId === undefined
                  ? undefined
                  : testIds.option(testId, option.value)
              }
              onSelect={() => {
                onChange(option.value);
                setPlacement(null);
              }}
            >
              {option.icon}
              <span className="truncate">{option.label}</span>
            </MenuItem>
          </Fragment>
        ))}
      </Menu>
    </div>
  );
}

/**
 * A dropdown of which several entries can be chosen at once. It is the Select
 * in every other respect: the same trigger, the same pinned menu. Its entries
 * are ticked and unticked with the menu left open, and the trigger names what
 * is chosen, or says `placeholder` when nothing is.
 */
export function MultiSelect<T extends string>({
  values,
  options,
  onChange,
  label,
  placeholder,
  className,
  menuClassName,
  disabled = false,
  testId,
}: {
  values: readonly T[];
  options: readonly { value: T; label: string }[];
  /** What is chosen after a change, in the order the options are listed. */
  onChange: (next: T[]) => void;
  label: string;
  /** What the trigger says while nothing is chosen. */
  placeholder: string;
  className?: string;
  menuClassName?: string;
  disabled?: boolean;
  testId?: string;
}) {
  const { placement, setPlacement, triggerRef, open } = usePinnedMenu();
  const chosen = options.filter((option) => values.includes(option.value));

  return (
    <div className="relative min-w-0 max-w-full">
      <button
        ref={triggerRef}
        type="button"
        data-wv-menu-trigger=""
        data-testid={testId}
        disabled={disabled}
        aria-haspopup="menu"
        aria-expanded={open}
        aria-label={label}
        onClick={(event) =>
          setPlacement(open ? null : placeMenu(event.currentTarget))
        }
        className={cn(
          "flex h-[34px] min-w-[min(208px,100%)] max-w-full cursor-pointer items-center justify-between gap-3 border border-wv-control bg-wv-input px-3 text-[13px] hover:border-wv-control-hover-strong wv-touch:px-4",
          PHONE_BUTTON,
          chosen.length === 0 ? "text-wv-muted" : "text-wv-fg",
          className,
        )}
      >
        <span className="min-w-0 flex-1 truncate text-left">
          {chosen.length === 0
            ? placeholder
            : chosen.map((option) => option.label).join(", ")}
        </span>
        <Icon name="dropdown" size={13} className="flex-none text-wv-muted" />
      </button>
      <Menu
        open={open}
        onDismiss={() => setPlacement(null)}
        label={label}
        testId={testId === undefined ? undefined : testIds.menu(testId)}
        className={cn("fixed overflow-y-auto", menuClassName)}
        style={placement ?? undefined}
      >
        {options.map((option) => {
          const checked = values.includes(option.value);
          return (
            <MenuCheckItem
              key={option.value}
              checked={checked}
              testId={
                testId === undefined
                  ? undefined
                  : testIds.option(testId, option.value)
              }
              onToggle={() =>
                onChange(
                  options
                    .filter((entry) =>
                      entry.value === option.value
                        ? !checked
                        : values.includes(entry.value),
                    )
                    .map((entry) => entry.value),
                )
              }
            >
              <span className="truncate">{option.label}</span>
            </MenuCheckItem>
          );
        })}
      </Menu>
    </div>
  );
}

/**
 * The open state of a dropdown whose menu is pinned to the viewport under its
 * trigger: where the menu sits while it is open, and null while it is shut.
 */
export function usePinnedMenu<T extends HTMLElement = HTMLButtonElement>(
  tallest = MENU_MAX_HEIGHT,
) {
  const [placement, setPlacement] = useState<MenuPlacement | null>(null);
  const triggerRef = useRef<T>(null);
  const open = placement !== null;

  useEffect(() => {
    if (!open) {
      return;
    }
    // Pinned to the viewport, the menu would drift off its trigger as anything
    // under it scrolls, so it follows — except when the scroll is its own list.
    const follow = (event: Event) => {
      if (
        (event.target as Partial<Element> | null)?.closest?.(
          '[role="menu"], [role="listbox"]',
        )
      ) {
        return;
      }
      if (triggerRef.current) {
        setPlacement(placeMenu(triggerRef.current, tallest));
      }
    };
    // An on-screen keyboard moves the sheet the trigger is in, which has been
    // drawn in its new place by the next frame.
    let frame = 0;
    const settle = (event: Event) => {
      cancelAnimationFrame(frame);
      frame = requestAnimationFrame(() => follow(event));
    };
    window.addEventListener("scroll", follow, true);
    window.addEventListener("resize", follow);
    window.visualViewport?.addEventListener("resize", settle);
    window.visualViewport?.addEventListener("scroll", settle);
    return () => {
      cancelAnimationFrame(frame);
      window.removeEventListener("scroll", follow, true);
      window.removeEventListener("resize", follow);
      window.visualViewport?.removeEventListener("resize", settle);
      window.visualViewport?.removeEventListener("scroll", settle);
    };
  }, [open, tallest]);

  return { placement, setPlacement, triggerRef, open };
}

interface MenuPlacement {
  top?: number;
  bottom?: number;
  right: number;
  minWidth: number;
  maxWidth: number;
  maxHeight: number;
}

const MENU_GAP = 2;
const MENU_MAX_HEIGHT = 280;
/** Room kept between an open menu and the edge of the window. */
const MENU_MARGIN = 8;

/**
 * Where a Select's menu goes: right-aligned under its trigger and at least as
 * wide, or above it when the window runs out below and there is more room up.
 * What an on-screen keyboard covers is no room.
 */
export function placeMenu(
  trigger: HTMLElement,
  tallest = MENU_MAX_HEIGHT,
): MenuPlacement {
  const rect = trigger.getBoundingClientRect();
  const viewport = document.documentElement;
  const right = viewport.clientWidth - rect.right;
  const margin = menuMargin(MENU_MARGIN);
  const maxWidth = rect.right - margin;
  const seen = window.visualViewport;
  const top = seen?.offsetTop ?? 0;
  const bottom = Math.min(
    viewport.clientHeight,
    seen ? seen.offsetTop + seen.height : Infinity,
  );
  const below = bottom - rect.bottom - MENU_GAP - margin;
  const above = rect.top - top - MENU_GAP - margin;
  // Beside what is drawn larger, a menu is placed in pixels as large.
  const own = 1 / (trigger.currentCSSZoom ?? 1);
  const sides = {
    right: right * own,
    minWidth: rect.width * own,
    maxWidth: maxWidth * own,
  };
  if (below < 160 && above > below) {
    return {
      ...sides,
      bottom: (viewport.clientHeight - rect.top + MENU_GAP) * own,
      maxHeight: Math.min(tallest, above * own),
    };
  }
  return {
    ...sides,
    top: (rect.bottom + MENU_GAP) * own,
    maxHeight: Math.min(tallest, below * own),
  };
}

/* --------------------------------------------------------------- text input */

/** The edge of a field holding something that was refused. */
const INVALID = "!border-wv-error";

export function TextField({
  value,
  onChange,
  label,
  placeholder,
  className,
  mono = true,
  type = "text",
  onBlur,
  onFocus,
  onClick,
  onKeyDown,
  ref,
  id,
  autoComplete,
  autoFocus,
  secret,
  list,
  inputMode,
  combobox,
  invalid,
  testId,
}: {
  value: string;
  onChange: (next: string) => void;
  label: string;
  placeholder?: string;
  className?: string;
  mono?: boolean;
  type?: "text" | "password" | "url";
  /** The id of a `<datalist>` of suggestions; the field then reads as a combobox. */
  list?: string;
  /** The keyboard a phone shows for the field. */
  inputMode?: "numeric";
  /** The list of suggestions under a `Combobox`'s field, and the one marked in it. */
  combobox?: { open: boolean; listId: string; activeId: string | undefined };
  /** Keep password managers out. Defaults to on for a password that is not the Weaver login. */
  secret?: boolean;
  onBlur?: () => void;
  onFocus?: (event: React.FocusEvent<HTMLInputElement>) => void;
  onClick?: (event: React.MouseEvent<HTMLInputElement>) => void;
  onKeyDown?: (event: React.KeyboardEvent<HTMLInputElement>) => void;
  ref?: Ref<HTMLInputElement>;
  id?: string;
  autoComplete?: string;
  autoFocus?: boolean;
  /** Marks what is typed as refused. */
  invalid?: boolean;
  testId?: string;
}) {
  const ignore = usePasswordManagerIgnore({ secret, type, autoComplete });
  return (
    <input
      ref={ref}
      id={id}
      data-testid={testId}
      autoComplete={autoComplete}
      // Hosts, user names and paths are kept as they are typed.
      autoCapitalize="none"
      autoCorrect="off"
      {...ignore}
      autoFocus={autoFocus}
      type={type}
      list={list}
      inputMode={inputMode}
      {...(combobox === undefined
        ? {}
        : {
            role: "combobox",
            "aria-autocomplete": "list" as const,
            "aria-expanded": combobox.open,
            "aria-controls": combobox.open ? combobox.listId : undefined,
            "aria-activedescendant": combobox.activeId,
            "data-wv-menu-trigger": "",
          })}
      aria-label={label}
      aria-invalid={invalid || undefined}
      placeholder={placeholder}
      value={value}
      onChange={(event) => onChange(event.target.value)}
      onBlur={onBlur}
      onFocus={onFocus}
      onClick={onClick}
      onKeyDown={onKeyDown}
      className={cn(
        "h-[34px] border border-wv-control bg-wv-input px-3 text-wv-fg outline-none focus:border-wv-control-focus wv-touch:px-4",
        mono ? "font-wv-mono text-[12px]" : "text-[13px]",
        PHONE_FIELD,
        invalid && INVALID,
        className,
      )}
    />
  );
}

/* ------------------------------------------------------------------- slider */

export function Slider({
  value,
  min,
  max,
  step,
  onChange,
  label,
  display,
  testId,
}: {
  value: number;
  min: number;
  max: number;
  step: number;
  onChange: (next: number) => void;
  label: string;
  /** Right-hand readout; `0` conventionally reads "Unlimited". */
  display: string;
  testId?: string;
}) {
  const id = useId();
  return (
    <div className="flex w-full max-w-[300px] items-center gap-[14px]">
      <input
        id={id}
        type="range"
        data-testid={testId}
        aria-label={label}
        min={min}
        max={max}
        step={step}
        value={value}
        onChange={(event) => onChange(Number(event.target.value))}
        className="h-5 min-w-0 flex-1 cursor-pointer"
      />
      <span className="w-[92px] whitespace-nowrap text-right font-wv-mono text-[12.5px] text-wv-fg">
        {display}
      </span>
    </div>
  );
}

/* --------------------------------------------------------------- number box */

/** The unit beside a number, or `zeroUnit` for a 0 that means no limit. */
export const numberUnit = (
  value: number,
  unit: string,
  zeroUnit: string | undefined,
): string => (value === 0 && zeroUnit !== undefined ? zeroUnit : unit);

/**
 * A number box, whole unless `precision` asks for decimal places.
 *
 * Kept as text while focused so a field can be cleared and retyped — a number
 * input that snaps an empty string back to 0 is unusable — and clamped on blur
 * or Enter.
 *
 * A unit ("days", "seconds") is set inside the box at its right edge. The
 * border belongs to the label wrapping both, so a click on the unit still
 * lands in the field, and `className` sizes that box rather than the bare input.
 */
export function NumberField({
  value,
  onChange,
  label,
  min,
  max,
  step = 1,
  suffix,
  zeroSuffix,
  className,
  disabled,
  precision = 0,
  testId,
  narrow,
  ghost,
  onClear,
}: {
  /** Null while nothing is set: the box is empty and shows `ghost`. */
  value: number | null;
  onChange: (next: number) => void;
  label: string;
  min?: number;
  max?: number;
  step?: number;
  suffix?: string;
  /** What stands for the unit while the box holds 0. */
  zeroSuffix?: string;
  className?: string;
  disabled?: boolean;
  /** Decimal places the committed value keeps. */
  precision?: number;
  testId?: string;
  /** Room for two digits only, for a value such as a percentage. */
  narrow?: boolean;
  /** What an empty box shows: the value in effect while none is set. */
  ghost?: string;
  /** Emptying the box sets nothing; without this an emptied box keeps its value. */
  onClear?: () => void;
}) {
  const [draft, setDraft] = useState<string | null>(null);

  const commit = (raw: string) => {
    const parsed = Number(raw);
    if (raw.trim() === "" || !Number.isFinite(parsed)) {
      if (raw.trim() === "" && onClear !== undefined && value !== null) {
        onClear();
      }
      setDraft(null);
      return;
    }
    const scale = 10 ** precision;
    let next = Math.round(parsed * scale) / scale;
    if (min !== undefined) next = Math.max(min, next);
    if (max !== undefined) next = Math.min(max, next);
    // Leaving the field as it was is no edit.
    if (next !== value) onChange(next);
    setDraft(null);
  };

  const ignore = usePasswordManagerIgnore({ type: "number" });
  return (
    <label
      className={cn(
        "flex h-[34px] cursor-text items-center border border-wv-control bg-wv-input focus-within:border-wv-control-focus",
        PHONE_FIELD,
        // On touch the outline is drawn inside, so the field itself is the
        // whole 44px target rather than the box less its border.
        "wv-touch:border-0 wv-touch:shadow-[inset_0_0_0_1px_var(--color-wv-control)] wv-touch:focus-within:shadow-[inset_0_0_0_1px_var(--color-wv-control-focus)]",
        suffix === undefined ? "w-[110px]" : "w-fit",
        disabled && "cursor-default",
        className,
      )}
    >
      <input
        {...ignore}
        type="number"
        data-testid={testId}
        aria-label={label}
        min={min}
        max={max}
        step={step}
        disabled={disabled}
        placeholder={ghost}
        value={draft ?? (value === null ? "" : String(value))}
        onChange={(event) => setDraft(event.target.value)}
        onBlur={(event) => commit(event.target.value)}
        onKeyDown={(event) => {
          if (event.key === "Enter") {
            commit(event.currentTarget.value);
          }
        }}
        className={cn(
          "h-full min-w-0 bg-transparent pl-3 font-wv-mono text-[12px] text-wv-fg outline-none placeholder:text-wv-muted wv-touch:pl-4 wv-touch:text-[16px]",
          suffix === undefined
            ? "flex-1 pr-3"
            : narrow
              ? "w-[42px] flex-none"
              : "w-[86px] flex-none",
          // A phone's field takes the width it is given, its unit at the end.
          suffix !== undefined && "wv-touch:w-auto wv-touch:flex-1",
          disabled && "text-wv-disabled",
        )}
      />
      {suffix === undefined ? null : (
        <span
          className={cn(
            "flex-none pr-3 font-wv-mono text-[11.5px] text-wv-muted wv-touch:pr-4 wv-touch:text-[14px]",
            narrow ? "pl-0.5" : "pl-2",
          )}
        >
          {draft?.trim() === "" || (draft === null && value === null)
            ? suffix
            : numberUnit(Number(draft ?? value), suffix, zeroSuffix)}
        </span>
      )}
    </label>
  );
}

/* ----------------------------------------------------------------- textarea */

/** Multi-line mono input — key material, address lists, script arguments. */
export function TextArea({
  value,
  onChange,
  label,
  placeholder,
  rows = 3,
  className,
  secret,
  disabled,
  onBlur,
  ref,
  invalid,
  testId,
}: {
  value: string;
  onChange: (next: string) => void;
  label: string;
  placeholder?: string;
  rows?: number;
  className?: string;
  disabled?: boolean;
  /** Keep password managers out, for key material. */
  secret?: boolean;
  onBlur?: () => void;
  ref?: Ref<HTMLTextAreaElement>;
  /** Marks what is typed as refused. */
  invalid?: boolean;
  testId?: string;
}) {
  const ignore = usePasswordManagerIgnore({ secret, type: "textarea" });
  return (
    <textarea
      ref={ref}
      {...ignore}
      autoCapitalize="none"
      autoCorrect="off"
      data-testid={testId}
      aria-label={label}
      aria-invalid={invalid || undefined}
      placeholder={placeholder}
      disabled={disabled}
      rows={rows}
      value={value}
      onChange={(event) => onChange(event.target.value)}
      onBlur={onBlur}
      className={cn(
        "w-[268px] max-w-full border border-wv-control bg-wv-input px-3 py-2 font-wv-mono text-[12px] leading-[1.5] text-wv-fg outline-none focus:border-wv-control-focus disabled:text-wv-disabled wv-touch:rounded-wv-control wv-touch:px-4 wv-touch:py-3 wv-touch:text-[16px]",
        // The grip is for a mouse.
        onTv() ? "resize-none" : "resize-y",
        invalid && INVALID,
        className,
      )}
    />
  );
}

/* --------------------------------------------------------------------- time */

/**
 * A clock field — cap windows, quota resets, schedule edges. The browser draws it
 * in the reader's own 12- or 24-hour style; the value is always `HH:MM`.
 */
export function TimeField({
  value,
  onChange,
  label,
  className,
  testId,
}: {
  value: string;
  onChange: (next: string) => void;
  label: string;
  className?: string;
  testId?: string;
}) {
  const ignore = usePasswordManagerIgnore({ type: "time" });
  if (androidApp() === "tv")
    return <ClockSelects {...{ value, onChange, label, testId }} />;
  return (
    <input
      {...ignore}
      data-testid={testId}
      type="time"
      aria-label={label}
      value={value}
      onChange={(event) => onChange(event.target.value)}
      className={cn(
        "h-[34px] w-[120px] border border-wv-control bg-wv-input px-3 font-wv-mono text-[12px] text-wv-fg outline-none focus:border-wv-control-focus",
        PHONE_FIELD,
        className,
      )}
    />
  );
}

const HOURS = clockOptions(24);
const MINUTES = clockOptions(60);

function clockOptions(count: number) {
  return Array.from({ length: count }, (_, at) => {
    const value = String(at).padStart(2, "0");
    return { value, label: value };
  });
}

/** The clock as two lists: the picker a TV has of its own is a dial to touch. */
function ClockSelects({
  value,
  onChange,
  label,
  testId,
}: {
  value: string;
  onChange: (next: string) => void;
  label: string;
  testId?: string;
}) {
  const [hour = "", minute = ""] = value.split(":");
  const names = new Intl.DisplayNames(document.documentElement.lang || "en", {
    type: "dateTimeField",
  });
  const shared = { className: "min-w-0 font-wv-mono", placeholder: "--" };
  return (
    <div role="group" aria-label={label} className="flex items-center gap-2">
      <Select
        {...shared}
        testId={testId}
        label={names.of("hour") ?? label}
        value={hour}
        options={HOURS}
        onChange={(next) => onChange(`${next}:${minute || "00"}`)}
      />
      <span aria-hidden>:</span>
      <Select
        {...shared}
        testId={testId === undefined ? undefined : testIds.minute(testId)}
        label={names.of("minute") ?? label}
        value={minute}
        options={MINUTES}
        onChange={(next) => onChange(`${hour || "00"}:${next}`)}
      />
    </div>
  );
}
