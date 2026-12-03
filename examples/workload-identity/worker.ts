import { STSClient } from "@aws-sdk/client-sts";
import { ManagedIdentityCredential } from "@azure/identity";
import { createClient, type TokenProvider } from "@cntryl/fitz/node";

import { awsProvider, azureProvider, googleProvider, projectedProvider } from "./providers.ts";

function required(name: string): string {
  const value = process.env[name]?.trim();
  if (!value) throw new Error(`Set ${name}`);
  return value;
}

function workloadProvider(): { tokenProvider: TokenProvider; dispose?: () => void } {
  switch (required("FITZ_IDENTITY")) {
    case "aws": {
      const region = required("AWS_REGION");
      if (region.toLowerCase() === "aws-global") throw new Error("Set a regional AWS_REGION");
      const audience = required("FITZ_AUDIENCE");
      const sts = new STSClient({ region });
      return { tokenProvider: awsProvider(sts, audience), dispose: () => sts.destroy() };
    }
    case "azure": {
      const scope = required("FITZ_AZURE_SCOPE");
      if (!scope.endsWith("/.default")) throw new Error("FITZ_AZURE_SCOPE must end in /.default");
      const clientId = process.env.AZURE_CLIENT_ID;
      const credential = clientId
        ? new ManagedIdentityCredential({ clientId })
        : new ManagedIdentityCredential();
      return { tokenProvider: azureProvider(credential, scope) };
    }
    case "google":
      return { tokenProvider: googleProvider(required("FITZ_AUDIENCE")) };
    case "kubernetes":
      return { tokenProvider: projectedProvider(required("FITZ_TOKEN_FILE")) };
    default:
      throw new Error("FITZ_IDENTITY must be aws, azure, google, or kubernetes");
  }
}

async function run(): Promise<void> {
  const url = new URL(required("FITZ_ENDPOINT"));
  if (url.protocol !== "wss:" || url.username || url.password) {
    throw new Error("FITZ_ENDPOINT must be a wss:// URL without user information");
  }
  const { tokenProvider, dispose } = workloadProvider();
  const client = createClient({ url: url.href, tokenProvider });
  const shutdown = new AbortController();
  const stop = () => shutdown.abort();
  process.once("SIGINT", stop);
  process.once("SIGTERM", stop);
  try {
    await client.connect({ signal: shutdown.signal });
    if (!shutdown.signal.aborted) {
      console.log("Connected to Fitz. Press Ctrl+C to close.");
      await new Promise<void>((resolve) => {
        shutdown.signal.addEventListener("abort", () => resolve(), { once: true });
      });
    }
  } catch (error) {
    if (!shutdown.signal.aborted) throw error;
  } finally {
    process.off("SIGINT", stop);
    process.off("SIGTERM", stop);
    try {
      await client.close();
    } finally {
      dispose?.();
    }
  }
}

try {
  await run();
} catch {
  // Provider errors can contain credential response details.
  console.error("Fitz connection failed. Check the endpoint, identity, and broker grant.");
  process.exitCode = 1;
}
