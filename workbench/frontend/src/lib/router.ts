/** The app's places, kept in the URL hash so links and reloads land where they were. */
import type { ViewState } from "./types";

export type ProjectPage = "home" | "graph" | "workers" | "sessions" | "catalog" | "operations";

export type Route =
  | { name: "projects" }
  | { name: "project"; slug: string; page: ProjectPage; view: ViewState };

export const emptyView = (): ViewState => ({ epic: null, selected: null, showCross: true });

const SUBPAGES = new Set<ProjectPage>(["workers", "sessions", "catalog", "operations"]);

export function parseRoute(hash: string): Route {
  const raw = hash.replace(/^#/, "");
  const [path, query = ""] = raw.split("?");
  const parts = path.split("/").filter(Boolean);
  if (parts[0] === "p" && parts[1] && parts.length === 3 && SUBPAGES.has(parts[2] as ProjectPage)) {
    return { name: "project", slug: decodeURIComponent(parts[1]), page: parts[2] as ProjectPage, view: emptyView() };
  }
  if (parts[0] === "p" && parts[1] && (parts.length === 2 || (parts.length === 3 && parts[2] === "graph"))) {
    const q = new URLSearchParams(query);
    const view: ViewState = {
      epic: q.get("epic"),
      selected: q.get("sel"),
      showCross: q.get("cross") !== "0",
    };
    const page: ProjectPage = parts[2] === "graph" || view.epic || view.selected || !view.showCross ? "graph" : "home";
    return { name: "project", slug: decodeURIComponent(parts[1]), page, view };
  }
  return { name: "projects" };
}

export function formatRoute(route: Route): string {
  switch (route.name) {
    case "projects":
      return "#/";
    case "project": {
      const base = `#/p/${encodeURIComponent(route.slug)}`;
      if (route.page === "home") return base;
      if (SUBPAGES.has(route.page)) return `${base}/${route.page}`;
      const q = new URLSearchParams();
      if (route.view.epic) q.set("epic", route.view.epic);
      if (route.view.selected) q.set("sel", route.view.selected);
      if (!route.view.showCross) q.set("cross", "0");
      const s = q.toString();
      return `${base}/graph${s ? `?${s}` : ""}`;
    }
  }
}

/** The graph at a place: a story selected in its epic, or an epic opened. */
export function graphHref(slug: string, place: { epic?: string | null; selected?: string | null } = {}): string {
  return formatRoute({ name: "project", slug, page: "graph", view: { ...emptyView(), ...place } });
}

export const workersHref = (slug: string) => formatRoute({ name: "project", slug, page: "workers", view: emptyView() });

export const sessionsHref = (slug: string) => formatRoute({ name: "project", slug, page: "sessions", view: emptyView() });

export const catalogHref = (slug: string) => formatRoute({ name: "project", slug, page: "catalog", view: emptyView() });

export const operationsHref = (slug: string) => formatRoute({ name: "project", slug, page: "operations", view: emptyView() });

export const homeHref = (slug: string) => formatRoute({ name: "project", slug, page: "home", view: emptyView() });

export const projectHref = homeHref;
