import { execFile } from 'node:child_process';
import { homedir } from 'node:os';
import { dirname, join } from 'node:path';
import { randomUUID } from 'node:crypto';
import { mkdir, readFile, rename, rm, writeFile } from 'node:fs/promises';
import { withPersistentFileLock } from './index-lock.js';
import { dataPath } from './paths.js';

const MODEL_ID = '@cf/baai/bge-m3';
const NEURONS_PER_MILLION_INPUT_TOKENS = 1_075;
export const CLOUDFLARE_DAILY_NEURON_BUDGET = 10_000;
export const CLOUDFLARE_DAILY_NEURON_BUDGET_ERROR =
  'ThreadShelf daily Workers AI Neuron budget reached';
const ANALYTICS_REFRESH_INTERVAL_MS = 60_000;
const usagePath = dataPath('cloudflareUsage');
const usageLockPath = `${usagePath}.lock`;

interface DailyNeuronUsage {
  readonly version: 2;
  readonly utcDate: string;
  readonly accountId: string;
  readonly baselineNeurons: number;
  readonly cloudflareObservedNeurons: number;
  readonly localActualNeurons: number;
  readonly reservations: Readonly<Record<string, number>>;
  readonly lastQueriedAt: number;
}

/** Outstanding reservations may not yet be represented in account analytics. */
export const accountedCloudflareNeurons = (
  usage: Pick<
    DailyNeuronUsage,
    'baselineNeurons' | 'cloudflareObservedNeurons' | 'localActualNeurons' | 'reservations'
  >,
): number =>
  Math.max(usage.cloudflareObservedNeurons, usage.baselineNeurons + usage.localActualNeurons) +
  Object.values(usage.reservations).reduce((sum, value) => sum + value, 0);

interface LegacyDailyInputUsage {
  readonly version: 1;
  readonly utcDate: string;
  readonly reservedInputBytes: number;
}

interface CloudflareProfile {
  readonly oauth_token?: string;
  readonly refresh_token?: string;
  readonly expiration_time?: string | number;
}

interface GraphqlUsageResponse {
  readonly data?: {
    readonly viewer?: {
      readonly accounts?: readonly {
        readonly aiInferenceAdaptiveGroups?: readonly {
          readonly sum?: { readonly totalNeurons?: number | string | null };
        }[];
      }[];
    };
  };
  readonly errors?: readonly { readonly message?: string }[] | null;
}

export class CloudflareNeuronBudgetError extends Error {
  readonly retryAt: number;
  readonly code = 'THREADSHELF_DAILY_NEURON_BUDGET';

  constructor(message: string, retryAt = nextUtcMidnight()) {
    super(message);
    this.name = 'CloudflareNeuronBudgetError';
    this.retryAt = retryAt;
  }
}

let cachedToken: { readonly token: string; readonly expiresAt: number } | undefined;
const cliProfileEnvironment = (): NodeJS.ProcessEnv => {
  const env = { ...process.env };
  // An inference API token must not override cf's stored OAuth session when
  // the purpose of this call is to refresh that very session.
  delete env.CLOUDFLARE_API_TOKEN;
  delete env.CF_API_TOKEN;
  delete env.CLOUDFLARE_API_KEY;
  delete env.CF_API_KEY;
  return env;
};
const refreshCfCliSession = (): Promise<void> =>
  new Promise((resolve, reject) => {
    execFile(
      'cf',
      ['accounts', 'list', '--per-page', '1', '--quiet'],
      { encoding: 'utf8', timeout: 20_000, maxBuffer: 128 * 1024, env: cliProfileEnvironment() },
      (error) => {
        if (error) {
          reject(
            new Error('Could not refresh the authenticated cf CLI session for usage checks', {
              cause: error,
            }),
          );
          return;
        }
        resolve();
      },
    );
  });

const getAnalyticsToken = async (forceRefresh = false): Promise<string> => {
  const configured = process.env.CLOUDFLARE_ANALYTICS_API_TOKEN?.trim();
  if (configured) return configured;
  if (!forceRefresh && cachedToken && Date.now() < cachedToken.expiresAt) return cachedToken.token;
  if (forceRefresh) cachedToken = undefined;

  // A status-only `cf auth whoami` does not refresh an expired OAuth access
  // token. Make a harmless API request through cf so its stored refresh token
  // can renew the profile before reading the short-lived access token.
  await refreshCfCliSession();
  let profile: CloudflareProfile;
  try {
    profile = JSON.parse(
      await readFile(join(homedir(), '.config/cloudflare/config/default.json'), 'utf8'),
    ) as CloudflareProfile;
  } catch (error) {
    throw new Error('Could not read the private default cf CLI profile for usage checks', {
      cause: error,
    });
  }
  if (typeof profile.oauth_token !== 'string' || profile.oauth_token.length === 0) {
    throw new Error('The default cf CLI profile has no access token for usage checks');
  }
  if (typeof profile.refresh_token !== 'string' || profile.refresh_token.length === 0) {
    throw new Error('The default cf CLI profile has no refresh token for unattended usage checks');
  }
  const parsedExpiry =
    typeof profile.expiration_time === 'number'
      ? (profile.expiration_time < 1e12 ? profile.expiration_time * 1000 : profile.expiration_time)
      : Date.parse(profile.expiration_time ?? '');
  const expiresAt = Number.isFinite(parsedExpiry)
    ? Math.max(Date.now() + 1_000, parsedExpiry - 60_000)
    : Date.now() + 5 * 60_000;
  cachedToken = { token: profile.oauth_token, expiresAt };
  return profile.oauth_token;
};

const nextUtcMidnight = (now = Date.now()): number => {
  const date = new Date(now);
  return Date.UTC(date.getUTCFullYear(), date.getUTCMonth(), date.getUTCDate() + 1);
};

const finiteNonnegative = (value: unknown): value is number =>
  typeof value === 'number' && Number.isFinite(value) && value >= 0;

const readUsage = async (): Promise<DailyNeuronUsage | undefined> => {
  try {
    const parsed = JSON.parse(await readFile(usagePath, 'utf8')) as
      DailyNeuronUsage | LegacyDailyInputUsage;
    if (parsed.version === 1) {
      if (
        !/^\d{4}-\d{2}-\d{2}$/.test(parsed.utcDate) ||
        !Number.isSafeInteger(parsed.reservedInputBytes) ||
        parsed.reservedInputBytes < 0
      ) {
        throw new Error('Legacy Cloudflare usage ledger is invalid');
      }
      const conservativeHistoricalEstimate = Math.ceil(
        (parsed.reservedInputBytes * NEURONS_PER_MILLION_INPUT_TOKENS * 2) / 1_000_000,
      );
      return {
        version: 2,
        utcDate: parsed.utcDate,
        accountId: process.env.CLOUDFLARE_ACCOUNT_ID?.trim() ?? '',
        baselineNeurons: 0,
        cloudflareObservedNeurons: 0,
        localActualNeurons: conservativeHistoricalEstimate,
        reservations: {},
        lastQueriedAt: 0,
      };
    }
    if (
      parsed.version !== 2 ||
      !/^\d{4}-\d{2}-\d{2}$/.test(parsed.utcDate) ||
      typeof parsed.accountId !== 'string' ||
      !finiteNonnegative(parsed.baselineNeurons) ||
      !finiteNonnegative(parsed.cloudflareObservedNeurons) ||
      !finiteNonnegative(parsed.localActualNeurons) ||
      !parsed.reservations ||
      typeof parsed.reservations !== 'object' ||
      !Object.values(parsed.reservations).every(finiteNonnegative) ||
      !Number.isFinite(parsed.lastQueriedAt)
    ) {
      throw new Error('Cloudflare Neuron usage ledger is invalid');
    }
    return parsed;
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === 'ENOENT') return undefined;
    throw new Error('Cloudflare usage ledger is unreadable; refusing to send more text', {
      cause: error,
    });
  }
};

const writeUsage = async (usage: DailyNeuronUsage): Promise<void> => {
  await mkdir(dirname(usagePath), { recursive: true, mode: 0o700 });
  const temporaryPath = `${usagePath}.${randomUUID()}.tmp`;
  await writeFile(temporaryPath, `${JSON.stringify(usage)}\n`, { mode: 0o600 });
  try {
    await rename(temporaryPath, usagePath);
  } catch (error) {
    await rm(temporaryPath, { force: true }).catch(() => {});
    throw error;
  }
};

const queryAccountNeurons = async (accountId: string, utcDate: string): Promise<number> => {
  const query = `query DailyWorkersAiUsage($account: String!, $day: Date!) {
    viewer {
      accounts(filter: { accountTag: $account }) {
        aiInferenceAdaptiveGroups(limit: 200, filter: { date: $day }) {
          sum { totalNeurons }
        }
      }
    }
  }`;
  const sendQuery = (token: string): Promise<Response> =>
    fetch('https://api.cloudflare.com/client/v4/graphql', {
      method: 'POST',
      headers: {
        Authorization: `Bearer ${token}`,
        'Content-Type': 'application/json',
      },
      body: JSON.stringify({ query, variables: { account: accountId, day: utcDate } }),
      signal: AbortSignal.timeout(20_000),
    });
  // Prefer an existing long-lived API token when it has analytics permission.
  // Never assume an inference token has that permission: validate the full query.
  const explicitAnalyticsToken = process.env.CLOUDFLARE_ANALYTICS_API_TOKEN?.trim();
  const inferenceToken = process.env.CLOUDFLARE_API_TOKEN?.trim();
  if (!explicitAnalyticsToken && inferenceToken) {
    try {
      return await parseAccountNeurons(await sendQuery(inferenceToken));
    } catch {
      // The inference token may intentionally lack Account Analytics Read.
      // Fall back to the authenticated CLI, not an unverified usage estimate.
    }
  }
  let response = await sendQuery(await getAnalyticsToken());
  if (response.status === 401 && !explicitAnalyticsToken) {
    console.warn(
      '[cloudflare:usage] analytics token expired; refreshing cf CLI session and retrying',
    );
    cachedToken = undefined;
    response = await sendQuery(await getAnalyticsToken(true));
  }
  return parseAccountNeurons(response);
};

const parseAccountNeurons = async (response: Response): Promise<number> => {
  let payload: GraphqlUsageResponse;
  try {
    payload = (await response.json()) as GraphqlUsageResponse;
  } catch (error) {
    throw new Error(`Cloudflare daily usage query returned invalid JSON (${response.status})`, {
      cause: error,
    });
  }
  if (!response.ok || payload.errors?.length) {
    throw new Error(
      `Cloudflare daily Neuron usage query failed (${response.status}): ${payload.errors?.map((item) => item.message ?? 'unknown error').join('; ') || 'unknown error'}`,
    );
  }
  const accounts = payload.data?.viewer?.accounts;
  if (!Array.isArray(accounts) || accounts.length !== 1) {
    throw new Error('Cloudflare daily Neuron usage query returned no unique account');
  }
  const groups = accounts[0]?.aiInferenceAdaptiveGroups;
  if (!Array.isArray(groups) || groups.length >= 200) {
    throw new Error('Cloudflare daily Neuron usage query was incomplete');
  }
  return groups.reduce((total, group) => {
    const value = group.sum?.totalNeurons;
    const neurons = typeof value === 'string' ? Number(value) : (value ?? 0);
    if (!finiteNonnegative(neurons)) throw new Error('Cloudflare returned invalid Neuron usage');
    return total + neurons;
  }, 0);
};

const saveQueriedUsage = async (
  accountId: string,
  utcDate: string,
  observedNeurons: number,
  now: number,
): Promise<void> => {
  await withPersistentFileLock(usageLockPath, async () => {
    const current = await readUsage();
    if (current && current.utcDate > utcDate) {
      throw new Error('System UTC date is earlier than the Cloudflare usage ledger');
    }
    if (!current || current.utcDate < utcDate) {
      await writeUsage({
        version: 2,
        utcDate,
        accountId,
        baselineNeurons: observedNeurons,
        cloudflareObservedNeurons: observedNeurons,
        localActualNeurons: 0,
        reservations: {},
        lastQueriedAt: now,
      });
      return;
    }
    if (current.accountId && current.accountId !== accountId) {
      throw new Error('Cloudflare usage ledger belongs to a different account');
    }
    await writeUsage({
      ...current,
      accountId,
      cloudflareObservedNeurons: Math.max(current.cloudflareObservedNeurons, observedNeurons),
      lastQueriedAt: now,
    });
  });
};

const reserveEstimate = (texts: readonly string[], model: string): number => {
  if (model !== MODEL_ID) {
    throw new Error(`Daily Neuron protection is configured for ${MODEL_ID}, not ${model}`);
  }
  const utf8Bytes = texts.reduce((sum, text) => sum + Buffer.byteLength(text, 'utf8'), 0);
  const estimatedNeurons = Math.ceil(
    (utf8Bytes * NEURONS_PER_MILLION_INPUT_TOKENS * 2) / 1_000_000,
  );
  return Math.max(1, estimatedNeurons + 1);
};

export interface CloudflareNeuronReservation {
  readonly id: string;
  readonly retryAt: number;
}

export const reserveCloudflareNeurons = async (
  texts: readonly string[],
  model: string,
): Promise<CloudflareNeuronReservation> => {
  const accountId = process.env.CLOUDFLARE_ACCOUNT_ID?.trim();
  if (!accountId) throw new Error('CLOUDFLARE_ACCOUNT_ID is required for usage tracking');
  const utcDate = new Date().toISOString().slice(0, 10);
  const now = Date.now();
  const estimate = reserveEstimate(texts, model);

  let current = await withPersistentFileLock(usageLockPath, readUsage);
  if (
    !current ||
    current.utcDate !== utcDate ||
    current.accountId !== accountId ||
    now - current.lastQueriedAt >= ANALYTICS_REFRESH_INTERVAL_MS
  ) {
    const observedNeurons = await queryAccountNeurons(accountId, utcDate);
    await saveQueriedUsage(accountId, utcDate, observedNeurons, now);
  }

  const reservationId = randomUUID();
  await withPersistentFileLock(usageLockPath, async () => {
    current = await readUsage();
    if (!current || current.utcDate !== utcDate || current.accountId !== accountId) {
      throw new Error('Cloudflare usage state changed during reservation; refusing to send text');
    }
    const usedNeurons = accountedCloudflareNeurons(current);
    if (usedNeurons + estimate > CLOUDFLARE_DAILY_NEURON_BUDGET) {
      throw new CloudflareNeuronBudgetError(
        `${CLOUDFLARE_DAILY_NEURON_BUDGET_ERROR} (${usedNeurons.toFixed(2)} Neurons observed or reserved; cap ${CLOUDFLARE_DAILY_NEURON_BUDGET}); retry after ${new Date(nextUtcMidnight()).toISOString()}`,
      );
    }
    await writeUsage({
      ...current,
      reservations: { ...current.reservations, [reservationId]: estimate },
    });
  });
  return { id: reservationId, retryAt: nextUtcMidnight() };
};

export const recordCloudflareNeurons = async (
  reservation: CloudflareNeuronReservation,
  actualNeurons: number,
): Promise<void> => {
  if (!finiteNonnegative(actualNeurons))
    throw new Error('Workers AI returned invalid Neuron usage');
  const utcDate = new Date().toISOString().slice(0, 10);
  await withPersistentFileLock(usageLockPath, async () => {
    const current = await readUsage();
    if (!current || current.utcDate !== utcDate) {
      throw new Error('Cloudflare usage day changed before usage could be recorded');
    }
    if (!(reservation.id in current.reservations)) {
      throw new Error('Cloudflare Neuron reservation is missing; refusing to continue');
    }
    const reservations = { ...current.reservations };
    delete reservations[reservation.id];
    await writeUsage({
      ...current,
      localActualNeurons: current.localActualNeurons + actualNeurons,
      reservations,
    });
  });
};
