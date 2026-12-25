"use client";

import { useSyncExternalStore } from "react";

import { THEME_STORAGE_KEY } from "./ThemeScript";

type Theme = "light" | "dark";

const DARK_QUERY = "(prefers-color-scheme: dark)";

// The theme in use: the remembered choice (data-theme on the root element)
// when there is one, the system setting otherwise.
function themeInUse(): Theme {
  const forced = document.documentElement.getAttribute("data-theme");
  if (forced === "light" || forced === "dark") return forced;
  return window.matchMedia(DARK_QUERY).matches ? "dark" : "light";
}

// The server cannot know the theme. The first browser render repeats this
// value, then React reads the real one: no hydration mismatch.
function themeOnServer(): Theme {
  return "light";
}

// Both sources can change while the page is open: the root attribute (this
// button, or the script that restores the choice) and the system setting.
function subscribe(onChange: () => void): () => void {
  const media = window.matchMedia(DARK_QUERY);
  media.addEventListener("change", onChange);
  const observer = new MutationObserver(onChange);
  observer.observe(document.documentElement, { attributes: true, attributeFilter: ["data-theme"] });
  return () => {
    media.removeEventListener("change", onChange);
    observer.disconnect();
  };
}

// One glyph for both themes (a half filled circle, shared with the sister
// sites); the label says what the click does.
export function ThemeToggle() {
  const theme = useSyncExternalStore(subscribe, themeInUse, themeOnServer);
  const label = theme === "dark" ? "Switch to the light theme" : "Switch to the dark theme";

  function toggle() {
    const next: Theme = themeInUse() === "dark" ? "light" : "dark";
    document.documentElement.setAttribute("data-theme", next);
    try {
      localStorage.setItem(THEME_STORAGE_KEY, next);
    } catch {
      // Storage can be unavailable (private mode): the choice lasts for the page.
    }
  }

  return (
    <button
      type="button"
      onClick={toggle}
      className="grid size-8 shrink-0 cursor-pointer place-items-center rounded-control text-ink-2 hover:text-ink"
      aria-label={label}
      title={label}
    >
      <svg viewBox="0 0 20 20" width="18" height="18" aria-hidden="true" focusable="false">
        <circle cx="10" cy="10" r="7" fill="none" stroke="currentColor" strokeWidth="1.5" />
        <path d="M10 3a7 7 0 0 1 0 14z" fill="currentColor" />
      </svg>
    </button>
  );
}
