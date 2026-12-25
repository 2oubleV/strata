// The project mark: three stacked strokes, thin to thick, like layers that
// compact as they sink. Monochrome, drawn in the current text colour.
export function Mark({ size = 20 }: { size?: number }) {
  return (
    <svg width={size} height={size} viewBox="0 0 20 20" fill="none" aria-hidden="true" focusable="false">
      <path d="M2 4.25h16" stroke="currentColor" strokeWidth="1.5" />
      <path d="M2 9.5h16" stroke="currentColor" strokeWidth="2.5" />
      <path d="M2 15.75h16" stroke="currentColor" strokeWidth="4" />
    </svg>
  );
}
