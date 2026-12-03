import { readFile } from "node:fs/promises";

import {
  GetWebIdentityTokenCommand,
  type GetWebIdentityTokenCommandOutput,
} from "@aws-sdk/client-sts";
import type { TokenCredential } from "@azure/identity";
import type { TokenProvider } from "@cntryl/fitz/node";

function requireFresh(token: string | undefined, expiresAt: number): string {
  if (!token?.trim() || !Number.isFinite(expiresAt) || expiresAt <= Date.now() + 30_000) {
    throw new Error("The identity provider returned no usable token");
  }
  return token;
}

interface WorkloadSts {
  send(
    command: GetWebIdentityTokenCommand,
    options: { abortSignal: AbortSignal },
  ): Promise<GetWebIdentityTokenCommandOutput>;
}

export function awsProvider(sts: WorkloadSts, audience: string): TokenProvider {
  return async () => {
    const result = await sts.send(
      new GetWebIdentityTokenCommand({
        Audience: [audience],
        SigningAlgorithm: "RS256",
        DurationSeconds: 300,
      }),
      { abortSignal: AbortSignal.timeout(10_000) },
    );
    return requireFresh(result.WebIdentityToken, result.Expiration?.getTime() ?? NaN);
  };
}

export function azureProvider(credential: TokenCredential, scope: string): TokenProvider {
  return async () => {
    const result = await credential.getToken(scope, { abortSignal: AbortSignal.timeout(10_000) });
    return requireFresh(result?.token, result?.expiresOnTimestamp ?? NaN);
  };
}

export function googleProvider(audience: string, request: typeof fetch = fetch): TokenProvider {
  const url = new URL(
    "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/identity",
  );
  url.searchParams.set("audience", audience);
  return async () => {
    const response = await request(url, {
      headers: { "Metadata-Flavor": "Google" },
      redirect: "error",
      signal: AbortSignal.timeout(5_000),
    });
    if (!response.ok || response.headers.get("Metadata-Flavor") !== "Google") {
      throw new Error("Google metadata did not return an ID token");
    }
    const token = (await response.text()).trim();
    const payload = token.split(".")[1];
    if (!payload) {
      throw new Error("Google metadata returned an invalid ID token");
    }
    // Only read the lifetime here. Fitz verifies the token's signature and claims.
    const claims = JSON.parse(Buffer.from(payload, "base64url").toString("utf8"));
    return requireFresh(token, typeof claims.exp === "number" ? claims.exp * 1_000 : NaN);
  };
}

export function projectedProvider(path: string): TokenProvider {
  return async () => {
    const token = (await readFile(path, "utf8")).trim();
    if (!token) {
      throw new Error("The projected ServiceAccount token file is empty");
    }
    return token;
  };
}
