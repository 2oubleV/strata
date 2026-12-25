"use client";

import { useRef } from "react";
import { useServerInsertedHTML } from "next/navigation";

export const THEME_STORAGE_KEY = "strata-theme";

// Runs before the first paint: applies the remembered theme, if any, so the
// page never flashes the other one. Without a remembered choice the attribute
// stays absent and the CSS follows the system preference.
const SCRIPT = `(function(){try{var t=localStorage.getItem("${THEME_STORAGE_KEY}");if(t==="light"||t==="dark")document.documentElement.setAttribute("data-theme",t)}catch(e){}})()`;

export function ThemeScript() {
  const inserted = useRef(false);
  useServerInsertedHTML(() => {
    if (inserted.current) return null;
    inserted.current = true;
    return <script dangerouslySetInnerHTML={{ __html: SCRIPT }} />;
  });
  return null;
}
