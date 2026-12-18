import Link from "next/link";

export default function NotFound() {
  return (
    <main className="flex-1 flex items-center justify-center p-6">
      <div className="bg-surface-container-low border border-outline-variant p-6 rounded max-w-md w-full text-center space-y-3">
        <div className="font-label-ticker text-error text-xs">ERR // ROUTE_NOT_FOUND</div>
        <h1 className="font-headline-md text-on-surface font-bold">404 — Terminal Route Missing</h1>
        <p className="font-body-sm text-on-surface-variant">
          The requested terminal view or equity route does not exist.
        </p>
        <Link
          href="/"
          className="inline-block px-4 py-1.5 bg-primary-container text-on-primary font-label-ticker text-xs font-bold rounded"
        >
          RETURN TO MARKETS
        </Link>
      </div>
    </main>
  );
}
