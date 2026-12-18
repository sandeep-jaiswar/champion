import { NextResponse } from "next/server";

const SVG_ICON = `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 32 32">
  <rect width="32" height="32" rx="4" fill="#0b0e14" />
  <rect x="2" y="2" width="28" height="28" rx="3" fill="none" stroke="#f59e0b" stroke-width="2" />
  <path d="M8 11l6 5-6 5" fill="none" stroke="#ffc174" stroke-width="2.5" stroke-linecap="round" stroke-linejoin="round" />
  <line x1="16" y1="21" x2="24" y2="21" stroke="#56e5a9" stroke-width="2.5" stroke-linecap="round" />
</svg>`;

export function GET() {
  return new NextResponse(SVG_ICON, {
    headers: {
      "Content-Type": "image/svg+xml",
      "Cache-Control": "public, max-age=86400",
    },
  });
}
