// External links of the shell. Each one comes from a NEXT_PUBLIC_ variable
// (see .env.example) and is simply not rendered when the variable is unset or
// is not an http(s) URL.

function clean(value: string | undefined): string | null {
  if (!value) return null;
  try {
    const url = new URL(value.trim());
    return url.protocol === "https:" || url.protocol === "http:" ? url.href : null;
  } catch {
    return null;
  }
}

export const LINKS = {
  portfolio: clean(process.env.NEXT_PUBLIC_PORTFOLIO_URL),
  repo: clean(process.env.NEXT_PUBLIC_REPO_URL),
  riptide: clean(process.env.NEXT_PUBLIC_RIPTIDE_URL),
  pierre: clean(process.env.NEXT_PUBLIC_PIERRE_URL),
};
