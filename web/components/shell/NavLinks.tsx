"use client";

import Link from "next/link";
import { usePathname } from "next/navigation";

import { PAGES } from "@/lib/site";

export function NavLinks() {
  const pathname = usePathname();
  return (
    <ul className="flex h-full w-max items-stretch gap-6 pr-4 md:pr-0">
      {PAGES.map((page) => {
        const current = pathname === page.href;
        return (
          <li key={page.href} className="flex">
            <Link
              href={page.href}
              aria-current={current ? "page" : undefined}
              data-label={page.label}
              // On a phone the strip scrolls sideways: bring the focused link
              // fully into view, with the room its focus ring needs.
              onFocus={(event) => event.currentTarget.scrollIntoView({ block: "nearest", inline: "nearest" })}
              className={`nav-link flex items-center whitespace-nowrap border-b-2 pt-0.5 text-body ${
                current
                  ? "border-ink font-semibold text-ink"
                  : "border-transparent text-ink-2 hover:text-ink"
              }`}
            >
              <span className="nav-link-label">{page.label}</span>
            </Link>
          </li>
        );
      })}
    </ul>
  );
}
