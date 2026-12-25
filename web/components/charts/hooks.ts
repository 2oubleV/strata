"use client";

import { useCallback, useLayoutEffect, useRef, useState, type KeyboardEvent } from "react";

// Width of the element a chart is drawn in. The server (and the first client
// render) use `fallback`, the width of the panel at the desktop column width;
// the real width is measured before the first paint after hydration.
export function useElementWidth<T extends HTMLElement>(fallback: number) {
  const ref = useRef<T>(null);
  const [width, setWidth] = useState<number | null>(null);

  useLayoutEffect(() => {
    const element = ref.current;
    if (!element) return;
    const measure = () => {
      const next = Math.floor(element.getBoundingClientRect().width);
      // A hidden chart (table view) measures 0: keep the last real width.
      if (next > 0) setWidth((previous) => (previous === next ? previous : next));
    };
    measure();
    const observer = new ResizeObserver(measure);
    observer.observe(element);
    return () => observer.disconnect();
  }, []);

  return { ref, width: width ?? fallback, measured: width !== null };
}

// The mark a tooltip is shown for, driven by the pointer or by the keyboard:
// arrow keys move it, Home and End jump, Escape clears it.
export function useActiveIndex(count: number, options: { rowSize?: number } = {}) {
  const [active, setActive] = useState<number | null>(null);
  const { rowSize } = options;

  const onKeyDown = useCallback(
    (event: KeyboardEvent) => {
      if (count === 0) return;
      const current = active;
      let next: number | null;
      const forward = rowSize ? ["ArrowRight"] : ["ArrowRight", "ArrowDown"];
      const backward = rowSize ? ["ArrowLeft"] : ["ArrowLeft", "ArrowUp"];
      if (forward.includes(event.key)) {
        next = current === null ? 0 : Math.min(count - 1, current + 1);
      } else if (backward.includes(event.key)) {
        next = current === null ? count - 1 : Math.max(0, current - 1);
      } else if (rowSize && event.key === "ArrowDown") {
        next = current === null ? 0 : Math.min(count - 1, current + rowSize);
      } else if (rowSize && event.key === "ArrowUp") {
        next = current === null ? 0 : Math.max(0, current - rowSize);
      } else if (event.key === "Home") {
        next = 0;
      } else if (event.key === "End") {
        next = count - 1;
      } else if (event.key === "Escape") {
        next = null;
      } else {
        return;
      }
      event.preventDefault();
      setActive(next);
    },
    [active, count, rowSize],
  );

  const clear = useCallback(() => setActive(null), []);

  return { active, setActive, onKeyDown, clear };
}
