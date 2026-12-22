/** Centralized HTTP & WebSocket GraphQL client without client-side secrets. */

import { createClient, type Client } from "graphql-ws";

export const DEFAULT_GRAPHQL_HTTP_URL =
  process.env.NEXT_PUBLIC_GRAPHQL_HTTP_URL || "http://127.0.0.1:8001/graphql";

export const DEFAULT_GRAPHQL_WS_URL =
  process.env.NEXT_PUBLIC_GRAPHQL_WS_URL || "ws://127.0.0.1:8001/graphql";

export type GraphQLErrorCategory =
  | "network_unavailable"
  | "http_error"
  | "graphql_error";

export class GraphQLRequestError extends Error {
  readonly category: GraphQLErrorCategory;
  readonly statusCode?: number;

  constructor(
    message: string,
    category: GraphQLErrorCategory,
    statusCode?: number
  ) {
    super(message);
    this.name = "GraphQLRequestError";
    this.category = category;
    this.statusCode = statusCode;
  }
}

export interface GraphQLResponsePayload<T> {
  data?: T;
  errors?: Array<{ message: string; extensions?: Record<string, unknown> }>;
}

const RUNTIME_ENDPOINTS_KEY = "neurogrid_endpoints";

export function getConfiguredEndpoints(): { httpUrl: string; wsUrl: string } {
  if (typeof window !== "undefined") {
    try {
      const raw = window.localStorage.getItem(RUNTIME_ENDPOINTS_KEY);
      if (raw) {
        const parsed = JSON.parse(raw) as { httpUrl?: string; wsUrl?: string };
        return {
          httpUrl: parsed.httpUrl?.trim() || DEFAULT_GRAPHQL_HTTP_URL,
          wsUrl: parsed.wsUrl?.trim() || DEFAULT_GRAPHQL_WS_URL,
        };
      }
    } catch {
      // Ignore malformed localStorage preference
    }
  }
  return {
    httpUrl: DEFAULT_GRAPHQL_HTTP_URL,
    wsUrl: DEFAULT_GRAPHQL_WS_URL,
  };
}

export function saveConfiguredEndpoints(httpUrl: string, wsUrl: string): void {
  if (typeof window === "undefined") return;
  window.localStorage.setItem(
    RUNTIME_ENDPOINTS_KEY,
    JSON.stringify({
      httpUrl: httpUrl.trim() || DEFAULT_GRAPHQL_HTTP_URL,
      wsUrl: wsUrl.trim() || DEFAULT_GRAPHQL_WS_URL,
    })
  );
}

export async function executeGraphQL<
  TData,
  TVariables extends Record<string, unknown> = Record<string, unknown>,
>(
  query: string,
  variables?: TVariables,
  options?: { httpUrl?: string; signal?: AbortSignal }
): Promise<TData> {
  const endpoint = options?.httpUrl || getConfiguredEndpoints().httpUrl;

  let response: Response;
  try {
    response = await fetch(endpoint, {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
      },
      body: JSON.stringify({ query, variables }),
      signal: options?.signal,
    });
  } catch (err) {
    if (err instanceof DOMException && err.name === "AbortError") {
      throw err;
    }
    throw new GraphQLRequestError(
      "GraphQL API is unreachable. Confirm the FastAPI backend is running.",
      "network_unavailable"
    );
  }

  if (!response.ok) {
    throw new GraphQLRequestError(
      `GraphQL endpoint returned HTTP ${response.status}.`,
      "http_error",
      response.status
    );
  }

  const payload = (await response.json()) as GraphQLResponsePayload<TData>;
  if (payload.errors && payload.errors.length > 0) {
    throw new GraphQLRequestError(
      payload.errors[0].message || "GraphQL operation failed.",
      "graphql_error"
    );
  }

  if (payload.data === undefined) {
    throw new GraphQLRequestError(
      "GraphQL response did not include data.",
      "graphql_error"
    );
  }

  return payload.data;
}

export type SubscriptionStatus =
  | "connecting"
  | "connected"
  | "disconnected"
  | "error";

export interface SubscriptionHandlers<TData> {
  onData: (data: TData) => void;
  onStatusChange?: (status: SubscriptionStatus, detail?: string) => void;
}

export function subscribeGraphQL<
  TData,
  TVariables extends Record<string, unknown> = Record<string, unknown>,
>(
  query: string,
  variables: TVariables,
  handlers: SubscriptionHandlers<TData>,
  options?: { wsUrl?: string }
): () => void {
  const wsUrl = options?.wsUrl || getConfiguredEndpoints().wsUrl;
  handlers.onStatusChange?.("connecting");

  const client: Client = createClient({
    url: wsUrl,
    retryAttempts: 3,
    shouldRetry: () => true,
    on: {
      connected: () => handlers.onStatusChange?.("connected"),
      closed: () => handlers.onStatusChange?.("disconnected"),
      error: () =>
        handlers.onStatusChange?.(
          "error",
          "WebSocket subscription connection error."
        ),
    },
  });

  const dispose = client.subscribe<TData>(
    { query, variables },
    {
      next: (result) => {
        if (result.errors && result.errors.length > 0) {
          handlers.onStatusChange?.("error", result.errors[0].message);
          return;
        }
        if (result.data) {
          handlers.onData(result.data);
        }
      },
      error: (err) => {
        const message =
          err instanceof Error
            ? err.message
            : "Subscription stream closed with an error.";
        handlers.onStatusChange?.("error", message);
      },
      complete: () => {
        handlers.onStatusChange?.("disconnected");
      },
    }
  );

  return () => {
    dispose();
    void client.dispose();
  };
}
