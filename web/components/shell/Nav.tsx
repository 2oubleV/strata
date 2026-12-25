import Link from "next/link";

import { LINKS } from "@/lib/links";
import { SITE_NAME } from "@/lib/site";

import { Mark } from "./Mark";
import { NavLinks } from "./NavLinks";
import { ThemeToggle } from "./ThemeToggle";

export function Nav() {
  return (
    <header className="border-b border-hairline bg-page">
      <div className="mx-auto flex max-w-[1248px] flex-wrap items-center px-4 sm:px-6">
        <Link href="/" className="flex h-14 shrink-0 items-center gap-2.5 pr-8 text-ink" aria-label={`${SITE_NAME}, overview`}>
          <Mark />
          <span className="text-lead font-semibold tracking-[-0.01em]">{SITE_NAME}</span>
        </Link>

        <nav
          aria-label="Pages"
          className="scroll-quiet order-last -mx-4 h-11 w-[calc(100%+2rem)] border-t border-hairline px-4 md:order-none md:-mx-2 md:h-14 md:w-auto md:border-t-0 md:px-2"
        >
          <NavLinks />
        </nav>

        <div className="ml-auto flex h-14 items-center gap-5 text-body">
          {LINKS.portfolio ? (
            <a href={LINKS.portfolio} className="text-ink-2 hover:text-ink">
              Portfolio
            </a>
          ) : null}
          {LINKS.repo ? (
            <a href={LINKS.repo} className="text-ink-2 hover:text-ink">
              GitHub
            </a>
          ) : null}
          <ThemeToggle />
        </div>
      </div>
    </header>
  );
}
