import Link from "next/link";
import { Badge, Button, EmptyState } from "@sandeep-jaiswar/ui";

export default function NotFound() {
  return (
    <main className="flex-1 flex items-center justify-center p-6">
      <div className="bg-surface-container-low border border-outline-variant p-6 rounded max-w-md w-full space-y-3">
        <div className="flex justify-center">
          <Badge tone="destructive" variant="outline" size="sm" className="font-label-ticker">
            ERR // ROUTE_NOT_FOUND
          </Badge>
        </div>
        <EmptyState
          compact
          title="404 — Terminal Route Missing"
          description="The requested terminal view or equity route does not exist."
          action={
            <Link href="/">
              <Button variant="filled" size="sm" className="font-label-ticker">
                RETURN TO MARKETS
              </Button>
            </Link>
          }
        />
      </div>
    </main>
  );
}
