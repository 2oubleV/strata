import type { Metadata } from "next";
import Link from "next/link";

import { PageHeader } from "@/components/ui/Page";
import { PAGES, SITE_NAME } from "@/lib/site";

export const metadata: Metadata = {
  title: { absolute: `Page not found | ${SITE_NAME}` },
};

export default function NotFound() {
  return (
    <>
      <PageHeader title="Page not found" intro="This address is not part of the site. The site has four pages." />
      <ul className="mt-8 space-y-2 text-body">
        {PAGES.map((page) => (
          <li key={page.href}>
            <Link href={page.href} className="link font-medium">
              {page.label}
            </Link>
          </li>
        ))}
      </ul>
    </>
  );
}
