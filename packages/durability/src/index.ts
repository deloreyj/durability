import type { DurableMigrations } from '@durability/storage';
import { z } from 'zod';
import { DOQB, type Migration } from 'workers-qb';
import { exponential, jitter } from './utils.js';

/**
 * The context passed to a durable operation handler for each attempt.
 *
 * @example
 * ```ts
 * const sendEmail = async ({ id, payload, signal }: DurableCall<EmailPayload>) =>
 *   fetch(payload.url, {
 *     method: 'POST',
 *     headers: { 'Idempotency-Key': id },
 *     signal,
 *   });
 * ```
 */
export type DurableCall<Payload> = {
  /** The stable idempotency key supplied when the operation was registered. */
  id: string;
  /** The handler name used to register the operation. */
  operation: string;
  /** The JSON-serializable payload supplied when the operation was registered. */
  payload: Payload;
  /** The one-based attempt number. */
  attempt: number;
  /** Aborts when the attempt exceeds its configured timeout. */
  signal: AbortSignal;
};

/** A value that can be represented without loss by JSON. */
export type JsonValue =
  | null
  | boolean
  | number
  | string
  | JsonValue[]
  | { [key: string]: JsonValue };

/**
 * A function that executes one attempt of a durable operation.
 *
 * Results must be {@link JsonValue}, `undefined`, or `void` unless the method
 * configures a {@link DurableResultCodec}.
 *
 * @example
 * ```ts
 * const resizeImage: DurableHandler<ResizeInput, string> = async ({
 *   id,
 *   payload,
 * }) => images.resize(payload.imageId, { idempotencyKey: id });
 * ```
 */
export type DurableHandler<Payload, Result> = (
  call: DurableCall<Payload>
) => Result | Promise<Result>;

/**
 * Retry policy shared by all methods or overridden for one method.
 *
 * The delay callback owns the complete scheduling policy, so it can compose the
 * helpers exported from `durability/utils` or use an application-specific
 * strategy.
 *
 * @example
 * ```ts
 * import { exponential, jitter } from 'durability/utils';
 *
 * const retries: DurabilityRetryOptions = {
 *   maxAttempts: 5,
 *   delay: (attempt) => jitter(exponential(attempt)),
 * };
 * ```
 */
export type DurabilityRetryOptions = {
  /** Returns the delay in milliseconds after a failed attempt. */
  delay?: (attempt: number) => number;
  /** The total number of attempts, including the initial attempt. Defaults to 5. */
  maxAttempts?: number;
};

type HandlerMap = Record<string, (...args: never[]) => unknown>;

/** Information passed to a named alarm handler for one execution attempt. */
export type DurableAlarmInfo = {
  /** Configured name of the logical alarm. */
  name: string;
  /** Timestamp originally passed to the named alarm method. */
  scheduledTime: number;
  /** One-based execution attempt for this scheduled occurrence. */
  attempt: number;
  /** Whether this scheduled occurrence has run before. */
  isRetry: boolean;
  /** Number of previous attempts for this scheduled occurrence. */
  retryCount: number;
  /** Stable key shared by every attempt of this scheduled occurrence. */
  idempotencyKey: string;
  /** Aborts when the attempt exceeds its configured timeout. */
  signal: AbortSignal;
  /** Invocation information for the shared physical Durable Object alarm. */
  platform: AlarmInvocationInfo | undefined;
};

/** A handler for one named logical alarm. */
export type DurableAlarmHandler = (
  info: DurableAlarmInfo
) => unknown | Promise<unknown>;

const alarmHandlerSchema = z.custom<DurableAlarmHandler>(
  (value) => typeof value === 'function'
);

/**
 * Converts a custom handler result to and from durability's persisted JSON
 * domain. Both functions must be deterministic and must not perform side
 * effects.
 */
export type DurableResultCodec<Result> = {
  /** Converts the handler result to a JSON-compatible persisted value. */
  serialize: (result: Result) => JsonValue | undefined;
  /** Reconstructs the handler result returned by `getResult`. */
  deserialize: (value: JsonValue | undefined) => Result;
};

/**
 * Execution policy overrides for one durable operation method.
 *
 * @example
 * ```ts
 * const resizePolicy: DurabilityMethodOptions = {
 *   attemptTimeoutMs: 60_000,
 *   retries: { maxAttempts: 2 },
 * };
 * ```
 */
export type DurabilityMethodOptions<Result = unknown> = {
  /** Maximum duration of one attempt in milliseconds. */
  attemptTimeoutMs?: number;
  /** Codec required when this method returns a custom, non-JSON type. */
  resultCodec?: DurableResultCodec<Result>;
  /** Retry policy overrides for this method. */
  retries?: DurabilityRetryOptions;
};

const functionSchema = z.custom<(...args: never[]) => unknown>(
  (value) => typeof value === 'function'
);
const resultCodecSchema = z.object({
  serialize: functionSchema,
  deserialize: functionSchema,
});
const durabilityMethodOptionsSchema = z.object({
  attemptTimeoutMs: z.number().optional(),
  resultCodec: resultCodecSchema.optional(),
  retries: z
    .object({
      delay: z
        .custom<NonNullable<DurabilityRetryOptions['delay']>>(
          (value) => typeof value === 'function'
        )
        .optional(),
      maxAttempts: z.number().optional(),
    })
    .optional(),
});

/** Execution policy overrides for one named alarm. */
export type DurabilityAlarmMethodOptions = Omit<
  DurabilityMethodOptions,
  'resultCodec'
> & {
  /** Retry timed-out attempts only when their side effects are idempotent or reconciled. */
  retryTimeouts?: boolean;
};

const durabilityAlarmMethodOptionsSchema = durabilityMethodOptionsSchema
  .omit({ resultCodec: true })
  .extend({
    retryTimeouts: z.boolean().optional(),
  });

/**
 * Configuration for a durability instance.
 *
 * Operation and named-alarm overrides replace global timeout and retry values
 * without changing the policy for other handlers.
 *
 * @example
 * ```ts
 * const options: DurabilityOptions<typeof handlers> = {
 *   alarmConcurrency: 5,
 *   attemptTimeoutMs: 30_000,
 *   retries: { maxAttempts: 5 },
 *   methods: {
 *     resizeImage: {
 *       attemptTimeoutMs: 60_000,
 *       retries: { maxAttempts: 2 },
 *     },
 *   },
 * };
 * ```
 */
export type DurabilityOptions<
  Handlers extends HandlerMap = HandlerMap,
  AlarmNames extends string = never,
> = {
  /** Named logical alarms sharing the Durable Object's physical alarm. */
  alarms?: Record<AlarmNames, DurableAlarmHandler>;
  /** Execution policy overrides keyed by named alarm. */
  alarmMethods?: [AlarmNames] extends [never]
    ? never
    : Partial<Record<NoInfer<AlarmNames>, DurabilityAlarmMethodOptions>>;
  /** Maximum immediate operations executed concurrently by an alarm. Defaults to 10. */
  alarmConcurrency?: number;
  /** Time before a running alarm hands unfinished work to a new alarm. Defaults to 14 minutes. */
  alarmHandoffMs?: number;
  /** Maximum duration of one handler attempt. Defaults to 5 minutes. */
  attemptTimeoutMs?: number;
  /** Execution policy overrides keyed by handler name. */
  methods?: Partial<{
    [Operation in Extract<keyof Handlers, string>]: DurabilityMethodOptions<
      HandlerResult<Handlers[Operation]>
    >;
  }>;
  /** Retry policy shared by handlers without a method-level override. */
  retries?: DurabilityRetryOptions;
};

type HandlerPayload<Handler> = Handler extends (
  call: DurableCall<infer Payload>
) => unknown
  ? Payload
  : never;

/** Stable classification persisted for an operation or named-alarm failure. */
export type DurableFailureClassification =
  | 'handler_error'
  | 'handler_timeout'
  | 'payload_decode_error'
  | 'payload_version_error'
  | 'result_serialization_error'
  | 'retry_policy_error';

const failureClassificationSchema = z.enum([
  'handler_error',
  'handler_timeout',
  'payload_decode_error',
  'payload_version_error',
  'result_serialization_error',
  'retry_policy_error',
]);

/** Operator-facing details for the most recent persisted failure. */
export type DurableFailureDetails = {
  /** Stable machine-readable failure classification. */
  classification: DurableFailureClassification;
  /** Serialized error class name. */
  name: string;
  /** Sanitized error message. */
  message: string;
  /** Whether the handler may have completed an external effect. */
  outcomeMayBeUnknown: boolean;
  /** Suggested safe next action, when one is available. */
  remediation: string | null;
};

type CallRow = {
  id: string;
  operation: string;
  payload: string;
  status: 'pending' | 'completed' | 'failed';
  result: string | null;
  attempt: number;
  next_attempt_at: number;
  last_error: string | null;
  last_error_name: string | null;
  failure_kind: DurableFailureClassification | null;
  outcome_may_be_unknown: number;
  failure_remediation: string | null;
};

const alarmRowSchema = z.object({
  name: z.string(),
  generation_id: z.string(),
  status: z.enum(['pending', 'failed']),
  scheduled_at: z.number().int().nonnegative(),
  next_attempt_at: z.number().int().nonnegative(),
  attempt: z.number().int().nonnegative(),
  last_error: z.string().nullable(),
  last_error_name: z.string().nullable(),
  failure_kind: failureClassificationSchema.nullable(),
  outcome_may_be_unknown: z.number().int().min(0).max(1),
  failure_remediation: z.string().nullable(),
});
const alarmAttemptSchema = alarmRowSchema.pick({ attempt: true });
const alarmGenerationSchema = alarmRowSchema.pick({ generation_id: true });
type AlarmRow = z.infer<typeof alarmRowSchema>;

type DurableOperationInput<Handler> = {
  /** Stable idempotency key used to deduplicate the operation. */
  id: string;
  /** JSON-serializable input passed to the operation handler. */
  payload: HandlerPayload<Handler>;
};

type HandlerResult<Handler> = Handler extends (...args: never[]) => infer Result
  ? Awaited<Result>
  : never;

/**
 * The persisted state and result of a durable operation.
 *
 * Operation methods only wait for durable registration, not handler completion.
 * Call `getResult` later and narrow on `status` before reading a result or error.
 *
 * @example
 * ```ts
 * const state = await durability.resizeImage.getResult('resize:image-1');
 *
 * if (state.status === 'completed') {
 *   console.log(state.result);
 * } else if (state.status === 'failed') {
 *   console.error(state.error.name, state.error.message);
 * }
 * ```
 */
export type DurableOperationResult<Result> =
  | {
      /** No operation exists for the supplied idempotency key. */
      status: 'not_found';
    }
  | {
      /** The operation is waiting to run or retry. */
      status: 'pending';
      /** The number of attempts already started. */
      attempt: number;
      /** Unix timestamp in milliseconds when the next attempt becomes eligible. */
      nextAttemptAt: number;
      /** The previous attempt's error message, or null before the first attempt. */
      lastError: string | null;
      /** Classified details for the previous attempt, or null before the first attempt. */
      lastFailure: DurableFailureDetails | null;
    }
  | {
      /** The operation exhausted its attempts or reached a deterministic terminal failure. */
      status: 'failed';
      /** The number of handler attempts that were started. */
      attempt: number;
      /** The terminal error and its safety classification. */
      error: DurableFailureDetails;
    }
  | {
      /** The operation completed successfully. */
      status: 'completed';
      /** The handler's persisted return value. */
      result: Result;
    };

/** Options for explicitly replaying a terminal operation. */
export type DurableReplayOptions = {
  /**
   * Required when the previous handler may have completed an external effect.
   * Setting this does not make that effect safe; reconcile or deduplicate it first.
   */
  acknowledgeUnknownOutcome?: boolean;
};

/** Registers calls, reads results, and explicitly replays terminal calls. */
type DurableOperation<Handler> = ((
  input: DurableOperationInput<Handler>
) => Promise<void>) & {
  /** Reads the persisted state for an idempotency key. */
  getResult: (
    idempotencyKey: string
  ) => Promise<DurableOperationResult<HandlerResult<Handler>>>;
  /** Starts a new retry budget for a terminal call. */
  replay: (
    idempotencyKey: string,
    options?: DurableReplayOptions
  ) => Promise<void>;
};

/**
 * Typed operation methods and alarm handler created from a handler map.
 *
 * Each handler key becomes a registration method. The Durable Object must also
 * forward its alarm callback so pending retries survive object eviction.
 *
 * @example
 * ```ts
 * declare const durability: Durability<typeof handlers>;
 *
 * await durability.resizeImage({
 *   id: 'resize:image-1',
 *   payload: { imageId: 'image-1' },
 * });
 *
 * const alarm = (info: AlarmInvocationInfo) => durability.alarm(info);
 * ```
 */
type DurableNamedAlarm = (scheduledTime: number) => Promise<void>;

type DurabilityAlarm<AlarmNames extends string> = ((
  alarmInfo?: AlarmInvocationInfo
) => Promise<void>) &
  Record<AlarmNames, DurableNamedAlarm>;

export type Durability<
  Handlers extends HandlerMap,
  AlarmNames extends string = never,
> = {
  /** Processes due work and exposes methods for scheduling named alarms. */
  alarm: DurabilityAlarm<AlarmNames>;
} & {
  [Operation in keyof Handlers]: DurableOperation<Handlers[Operation]>;
};

const tableName = 'durability_calls';
const alarmTableName = 'durability_alarms';
const migrationTableName = 'durability_migrations';
const storedValueVersion = 1;
const storedValueSchema = z.discriminatedUnion('kind', [
  z
    .object({
      version: z.literal(storedValueVersion),
      kind: z.literal('value'),
      value: z.json(),
    })
    .strict(),
  z
    .object({
      version: z.literal(storedValueVersion),
      kind: z.literal('undefined'),
    })
    .strict(),
]);
/**
 * Ordered SQLite migrations for the tables owned by durability.
 *
 * Every SQLite-backed Durable Object instance has an independent database, so
 * the durability schema must exist in each instance before calls can be stored.
 * {@link createDurability} applies these migrations automatically on instance
 * initialization. They are tracked in the namespaced `durability_migrations`
 * table so they can coexist with application-owned migrations in the same
 * database.
 *
 * The list is exported so migration names can be inspected before an explicit
 * rollback with {@link migrateDurability}. Most consumers should not execute
 * the SQL directly.
 *
 * @example
 * ```ts
 * const currentTarget = durabilityMigrations.at(-1)?.name ?? null;
 * migrateDurability(this.ctx, currentTarget);
 * ```
 */
export const durabilityMigrations = [
  {
    name: 'durability_0001_create_calls',
    up: `
      CREATE TABLE IF NOT EXISTS durability_calls (
        id TEXT PRIMARY KEY,
        operation TEXT NOT NULL,
        payload TEXT NOT NULL,
        status TEXT NOT NULL CHECK (status IN ('pending', 'completed', 'failed')),
        result TEXT,
        attempt INTEGER NOT NULL DEFAULT 0,
        next_attempt_at INTEGER NOT NULL,
        last_error TEXT,
        last_error_name TEXT,
        completed_at INTEGER
      );
    `,
    down: 'DROP TABLE IF EXISTS durability_calls;',
  },
  {
    name: 'durability_0002_pending_index',
    up: `
      CREATE INDEX IF NOT EXISTS durability_calls_pending_idx
      ON durability_calls (status, next_attempt_at);
    `,
    down: 'DROP INDEX IF EXISTS durability_calls_pending_idx;',
  },
  {
    name: 'durability_0003_create_alarms',
    up: `
      CREATE TABLE IF NOT EXISTS durability_alarms (
        name TEXT PRIMARY KEY,
        generation_id TEXT NOT NULL,
        status TEXT NOT NULL CHECK (status IN ('pending', 'failed')),
        scheduled_at INTEGER NOT NULL,
        next_attempt_at INTEGER NOT NULL,
        attempt INTEGER NOT NULL DEFAULT 0,
        last_error TEXT,
        last_error_name TEXT
      );
      CREATE INDEX IF NOT EXISTS durability_alarms_pending_idx
      ON durability_alarms (status, next_attempt_at);
    `,
    down: `
      DROP INDEX IF EXISTS durability_alarms_pending_idx;
      DROP TABLE IF EXISTS durability_alarms;
    `,
  },
  {
    name: 'durability_0004_failure_taxonomy',
    up: `
      ALTER TABLE durability_calls ADD COLUMN failure_kind TEXT
        CHECK (failure_kind IS NULL OR failure_kind IN (
          'handler_error', 'handler_timeout', 'payload_decode_error',
          'payload_version_error', 'result_serialization_error',
          'retry_policy_error'
        ));
      ALTER TABLE durability_calls ADD COLUMN outcome_may_be_unknown INTEGER
        NOT NULL DEFAULT 0 CHECK (outcome_may_be_unknown IN (0, 1));
      ALTER TABLE durability_calls ADD COLUMN failure_remediation TEXT;
      ALTER TABLE durability_alarms ADD COLUMN failure_kind TEXT
        CHECK (failure_kind IS NULL OR failure_kind IN (
          'handler_error', 'handler_timeout', 'payload_decode_error',
          'payload_version_error', 'result_serialization_error',
          'retry_policy_error'
        ));
      ALTER TABLE durability_alarms ADD COLUMN outcome_may_be_unknown INTEGER
        NOT NULL DEFAULT 0 CHECK (outcome_may_be_unknown IN (0, 1));
      ALTER TABLE durability_alarms ADD COLUMN failure_remediation TEXT;
      UPDATE durability_calls
      SET payload = json_set(payload, '$.version', 1)
      WHERE CASE WHEN json_valid(payload) THEN
        json_type(payload, '$') = 'object'
        AND json_extract(payload, '$.version') IS NULL
        AND json_extract(payload, '$.kind') IN ('value', 'undefined')
      ELSE 0 END;
      UPDATE durability_calls
      SET result = json_set(result, '$.version', 1)
      WHERE result IS NOT NULL
        AND CASE WHEN json_valid(result) THEN
          json_type(result, '$') = 'object'
          AND json_extract(result, '$.version') IS NULL
          AND json_extract(result, '$.kind') IN ('value', 'undefined')
        ELSE 0 END;
    `,
    down: `
      ALTER TABLE durability_alarms DROP COLUMN failure_remediation;
      ALTER TABLE durability_alarms DROP COLUMN outcome_may_be_unknown;
      ALTER TABLE durability_alarms DROP COLUMN failure_kind;
      ALTER TABLE durability_calls DROP COLUMN failure_remediation;
      ALTER TABLE durability_calls DROP COLUMN outcome_may_be_unknown;
      ALTER TABLE durability_calls DROP COLUMN failure_kind;
    `,
  },
] satisfies DurableMigrations;

/**
 * Migration names changed by a call to {@link migrateDurability}.
 *
 * @example
 * ```ts
 * const { applied, rolledBack } = migrateDurability(this.ctx);
 * console.log({ applied, rolledBack });
 * ```
 */
export type DurabilityMigrationResult = {
  /** Migrations applied in ascending order. */
  applied: string[];
  /** Migrations reverted in descending order. */
  rolledBack: string[];
};

/**
 * Moves the durability schema in one Durable Object instance to a target.
 *
 * {@link createDurability} calls this with the latest target automatically. Call
 * it directly only for explicit schema management, especially rollbacks. Passing
 * `null` removes every durability table and permanently deletes stored calls.
 *
 * @example Apply all pending durability migrations.
 * ```ts
 * migrateDurability(this.ctx);
 * ```
 *
 * @example Roll back to a specific version, then remove the schema entirely.
 * ```ts
 * migrateDurability(this.ctx, 'durability_0001_create_calls');
 * migrateDurability(this.ctx, null);
 * ```
 *
 * @param context Durable Object context containing SQLite-backed storage.
 * @param target Migration name to migrate to, or null to roll back all migrations.
 */
export const migrateDurability = (
  context: Pick<DurableObjectState, 'storage'>,
  target: string | null = durabilityMigrations[durabilityMigrations.length - 1]
    ?.name ?? null
): DurabilityMigrationResult => {
  const targetIndex =
    target === null
      ? -1
      : durabilityMigrations.findIndex(
          (migration) => migration.name === target
        );
  if (target !== null && targetIndex === -1) {
    throw new Error(`Unknown durability migration target "${target}"`);
  }

  const qb = new DOQB(context.storage.sql);
  const workersQbMigrations: Migration[] = durabilityMigrations.map(
    ({ name, up }) => ({ name, sql: up })
  );
  const migrationBuilder = qb.migrations({
    migrations: workersQbMigrations,
    tableName: 'durability_migrations',
  });
  const appliedNames = new Set(
    migrationBuilder.getApplied().map((migration) => migration.name)
  );
  const rolledBack: string[] = [];

  for (
    let index = durabilityMigrations.length - 1;
    index > targetIndex;
    index--
  ) {
    const migration = durabilityMigrations[index];
    if (!migration || !appliedNames.has(migration.name)) {
      continue;
    }
    qb.raw({
      query: `${migration.down}\nDELETE FROM ${migrationTableName} WHERE name = '${migration.name}';`,
    }).execute();
    rolledBack.push(migration.name);
  }

  const applied = qb
    .migrations({
      migrations: workersQbMigrations.slice(0, targetIndex + 1),
      tableName: 'durability_migrations',
    })
    .apply()
    .map((migration) => migration.name);

  return { applied, rolledBack };
};

/**
 * Marks a handler failure as terminal so it is persisted without another retry.
 *
 * Use this for permanent failures such as invalid input. Transient errors should
 * be thrown normally so the configured retry policy can handle them.
 *
 * @example
 * ```ts
 * if (!recipient.isValid) {
 *   throw new NonRetryableError('Recipient is invalid');
 * }
 * ```
 */
export class NonRetryableError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'NonRetryableError';
  }
}

/**
 * Error recorded when a handler attempt exceeds its configured timeout.
 *
 * Durability creates this error and aborts the attempt's signal; consumers do
 * not need to throw it themselves. Timeout failures follow the normal retry
 * policy and are exposed by `getResult` if they become terminal.
 *
 * @example
 * ```ts
 * const state = await durability.resizeImage.getResult('resize:image-1');
 * if (
 *   state.status === 'failed' &&
 *   state.error.name === 'DurableAttemptTimeoutError'
 * ) {
 *   console.error('Resize timed out');
 * }
 * ```
 */
export class DurableAttemptTimeoutError extends Error {
  constructor(operation: string, timeoutMs: number) {
    super(`Durable operation "${operation}" timed out after ${timeoutMs}ms`);
    this.name = 'DurableAttemptTimeoutError';
  }
}

/** Error recorded when a named alarm attempt exceeds its configured timeout. */
export class DurableAlarmTimeoutError extends Error {
  constructor(name: string, timeoutMs: number) {
    super(`Durable alarm "${name}" timed out after ${timeoutMs}ms`);
    this.name = 'DurableAlarmTimeoutError';
  }
}

const resultSerializationRemediation =
  'Fix the handler result or its result codec. Reconcile external effects before replaying with acknowledgeUnknownOutcome.';
const retryPolicyRemediation =
  'Fix the retry delay callback, then explicitly replay the terminal operation or reschedule the named alarm.';
const payloadRemediation =
  'Repair or migrate the stored payload before explicitly replaying the operation.';

/**
 * Terminal error recorded when a handler returned a value outside its configured
 * persisted result domain. The raw result and codec error are deliberately not
 * attached.
 */
export class DurableResultSerializationError extends Error {
  readonly outcomeMayBeUnknown = true;
  readonly remediation = resultSerializationRemediation;

  constructor(
    readonly operation: string,
    readonly attempt: number
  ) {
    super(
      `Durable operation "${operation}" could not serialize its result on attempt ${attempt}; the handler will not be retried automatically because its external outcome may be unknown`
    );
    this.name = 'DurableResultSerializationError';
  }
}

/** Terminal error recorded when a retry delay callback throws or is invalid. */
export class DurableRetryPolicyError extends Error {
  readonly remediation = retryPolicyRemediation;

  constructor(
    readonly target: 'operation' | 'named_alarm',
    readonly operation: string,
    readonly attempt: number
  ) {
    const label = target === 'operation' ? 'operation' : 'named alarm';
    super(
      `Retry policy for ${label} "${operation}" failed after attempt ${attempt}; automatic retries were stopped`
    );
    this.name = 'DurableRetryPolicyError';
  }
}

/** Terminal error recorded when a stored operation payload cannot be decoded. */
export class DurablePayloadDecodeError extends Error {
  readonly remediation = payloadRemediation;

  constructor(readonly operation: string) {
    super(
      `Stored payload for durable operation "${operation}" could not be decoded; the handler was not started`
    );
    this.name = 'DurablePayloadDecodeError';
  }
}

/** Terminal error recorded when a stored payload uses no supported version. */
export class DurablePayloadVersionError extends Error {
  readonly remediation = payloadRemediation;

  constructor(readonly operation: string) {
    super(
      `Stored payload for durable operation "${operation}" has an unsupported or missing version; the handler was not started`
    );
    this.name = 'DurablePayloadVersionError';
  }
}

/** Error thrown when a newly registered payload is not JSON-compatible. */
export class DurablePayloadSerializationError extends Error {
  constructor(readonly operation: string) {
    super(
      `Payload for durable operation "${operation}" is not JSON-serializable`
    );
    this.name = 'DurablePayloadSerializationError';
  }
}

/** Error thrown when a persisted custom result cannot be reconstructed. */
export class DurableResultDeserializationError extends Error {
  constructor(readonly operation: string) {
    super(
      `Persisted result for durable operation "${operation}" could not be deserialized`
    );
    this.name = 'DurableResultDeserializationError';
  }
}

/** Error thrown when replay is requested for a missing or non-terminal call. */
export class DurableReplayError extends Error {
  constructor(id: string, status: 'not_found' | 'pending' | 'completed') {
    super(
      `Durable call "${id}" cannot be replayed while status is "${status}"`
    );
    this.name = 'DurableReplayError';
  }
}

/** Error thrown when replay could duplicate an external effect without consent. */
export class DurableReplayRequiresAcknowledgementError extends Error {
  constructor(
    readonly operation: string,
    readonly id: string
  ) {
    super(
      `Durable call "${id}" for operation "${operation}" may have completed an external effect; replay requires acknowledgeUnknownOutcome: true`
    );
    this.name = 'DurableReplayRequiresAcknowledgementError';
  }
}

class StoredValueFormatError extends Error {
  constructor(readonly kind: 'decode' | 'version') {
    super('Stored value is invalid');
  }
}

/**
 * Error thrown when an idempotency key is reused for another operation.
 *
 * A call ID permanently identifies its original operation so `getResult` cannot
 * return a value with the wrong inferred type.
 *
 * @example
 * ```ts
 * await durability.resizeImage({ id: 'job:1', payload: resizeInput });
 * await durability.sendEmail({ id: 'job:1', payload: emailInput });
 * // Throws DuplicateDurableCallError because job:1 belongs to resizeImage.
 * ```
 */
export class DuplicateDurableCallError extends Error {
  constructor(
    id: string,
    existingOperation: string,
    requestedOperation: string
  ) {
    super(
      `Durable call "${id}" already belongs to operation "${existingOperation}", not "${requestedOperation}"`
    );
    this.name = 'DuplicateDurableCallError';
  }
}

type IsAny<Value> = 0 extends 1 & Value ? true : false;
type IsJsonCompatible<Value> =
  IsAny<Value> extends true
    ? false
    : [Value] extends [never]
      ? true
      : [Value] extends [JsonValue | undefined | void]
        ? true
        : Value extends (...args: never[]) => unknown
          ? false
          : Value extends readonly (infer Item)[]
            ? IsJsonCompatible<Item>
            : Value extends object
              ? false extends {
                  [Key in keyof Value]-?: IsJsonCompatible<Value[Key]>;
                }[keyof Value]
                ? false
                : true
              : false;

type UnsupportedResultKeys<Handlers extends HandlerMap> = {
  [Operation in Extract<
    keyof Handlers,
    string
  >]: false extends IsJsonCompatible<HandlerResult<Handlers[Operation]>>
    ? Operation
    : never;
}[Extract<keyof Handlers, string>];

type RequiredResultCodecMethods<Handlers extends HandlerMap> = {
  [Operation in UnsupportedResultKeys<Handlers>]-?: DurabilityMethodOptions<
    HandlerResult<Handlers[Operation]>
  > & {
    resultCodec: DurableResultCodec<HandlerResult<Handlers[Operation]>>;
  };
};

type CreateDurabilityOptions<
  Handlers extends HandlerMap,
  AlarmNames extends string,
> = DurabilityOptions<Handlers, AlarmNames> &
  ([UnsupportedResultKeys<Handlers>] extends [never]
    ? unknown
    : {
        methods: NonNullable<DurabilityOptions<Handlers>['methods']> &
          RequiredResultCodecMethods<Handlers>;
      });

type CreateDurabilityOptionsArguments<
  Handlers extends HandlerMap,
  AlarmNames extends string,
> = [UnsupportedResultKeys<Handlers>] extends [never]
  ? [options?: CreateDurabilityOptions<Handlers, AlarmNames>]
  : [options: CreateDurabilityOptions<Handlers, AlarmNames>];

const assertJsonValue: (
  value: unknown,
  ancestors?: WeakSet<object>
) => asserts value is JsonValue = (value, ancestors = new WeakSet()) => {
  if (
    value === null ||
    typeof value === 'string' ||
    typeof value === 'boolean'
  ) {
    return;
  }
  if (typeof value === 'number') {
    if (Number.isFinite(value)) {
      return;
    }
    throw new TypeError('JSON numbers must be finite');
  }
  if (typeof value !== 'object') {
    throw new TypeError('Value is outside the supported JSON domain');
  }
  if (ancestors.has(value)) {
    throw new TypeError('Cyclic values are outside the supported JSON domain');
  }

  ancestors.add(value);
  try {
    if (Array.isArray(value)) {
      if (Object.getOwnPropertySymbols(value).length > 0) {
        throw new TypeError('JSON arrays cannot contain symbol properties');
      }
      for (let index = 0; index < value.length; index += 1) {
        if (!Object.prototype.hasOwnProperty.call(value, index)) {
          throw new TypeError('Sparse arrays are outside the JSON domain');
        }
        assertJsonValue(value[index], ancestors);
      }
      const expectedKeys = new Set(
        Array.from({ length: value.length }, (_item, index) => String(index))
      );
      if (Object.keys(value).some((key) => !expectedKeys.has(key))) {
        throw new TypeError('JSON arrays cannot contain named properties');
      }
      return;
    }

    const prototype = Object.getPrototypeOf(value);
    if (prototype !== Object.prototype && prototype !== null) {
      throw new TypeError('Class instances are outside the JSON domain');
    }
    if (Object.getOwnPropertySymbols(value).length > 0) {
      throw new TypeError('JSON objects cannot contain symbol properties');
    }
    for (const key of Object.keys(value)) {
      const descriptor = Object.getOwnPropertyDescriptor(value, key);
      if (!descriptor || !('value' in descriptor)) {
        throw new TypeError('JSON objects cannot contain accessors');
      }
      assertJsonValue(descriptor.value, ancestors);
    }
  } finally {
    ancestors.delete(value);
  }
};

const serializeStoredValue = (value: unknown): string => {
  if (value === undefined) {
    return JSON.stringify({ version: storedValueVersion, kind: 'undefined' });
  }
  assertJsonValue(value);
  return JSON.stringify({
    version: storedValueVersion,
    kind: 'value',
    value,
  });
};

const deserializeStoredValue = (value: string): JsonValue | undefined => {
  let parsed: unknown;
  try {
    parsed = JSON.parse(value);
  } catch {
    throw new StoredValueFormatError('decode');
  }

  if (typeof parsed !== 'object' || parsed === null) {
    throw new StoredValueFormatError('decode');
  }
  if (
    !Object.prototype.hasOwnProperty.call(parsed, 'version') ||
    Reflect.get(parsed, 'version') !== storedValueVersion
  ) {
    throw new StoredValueFormatError('version');
  }

  const stored = storedValueSchema.safeParse(parsed);
  if (!stored.success) {
    throw new StoredValueFormatError('decode');
  }
  return stored.data.kind === 'undefined' ? undefined : stored.data.value;
};

/**
 * Creates typed, alarm-backed durable methods from an operation handler map.
 *
 * Registered calls persist before execution and are deduplicated by their IDs.
 * Generated methods resolve after registration; read handler results with each
 * method's `getResult` function.
 *
 * The Durable Object class must use SQLite storage, and its `alarm` method must
 * delegate to the returned alarm handler. External side effects should use the
 * call ID as an idempotency key because a crash can occur after a side effect but
 * before the completion record commits.
 *
 * @example
 * ```ts
 * class ImageJobs extends DurableObject<Env> {
 *   private readonly durability = createDurability(this.ctx, {
 *     resizeImage: async ({ id, payload, signal }) =>
 *       this.env.IMAGES.resize(payload.imageId, {
 *         idempotencyKey: id,
 *         signal,
 *       }),
 *   });
 *
 *   resize(imageId: string) {
 *     return this.durability.resizeImage({
 *       id: `resize:${imageId}`,
 *       payload: { imageId },
 *     });
 *   }
 *
 *   alarm(info: AlarmInvocationInfo) {
 *     return this.durability.alarm(info);
 *   }
 * }
 * ```
 *
 * @param context Durable Object context containing SQLite-backed storage.
 * @param handlers Operation handlers keyed by their public method names.
 * @param options Named alarms, concurrency, timeout, and retry policies.
 */
export const createDurability = <
  Handlers extends HandlerMap,
  const AlarmNames extends string = never,
>(
  context: Pick<DurableObjectState, 'storage'>,
  handlers: Handlers,
  ...optionsArguments: CreateDurabilityOptionsArguments<Handlers, AlarmNames>
): Durability<Handlers, AlarmNames> => {
  const options = (optionsArguments[0] ?? {}) as DurabilityOptions<
    Handlers,
    AlarmNames
  >;
  migrateDurability(context);
  const qb = new DOQB(context.storage.sql);

  const active = new Map<string, Promise<unknown>>();
  const activeAlarms = new Map<string, Promise<void>>();
  const alarmHandlers = new Map(
    Object.entries(options.alarms ?? {}).map(([name, handler]) => [
      name,
      alarmHandlerSchema.parse(handler),
    ])
  );
  const alarmConcurrency = options.alarmConcurrency ?? 10;
  const alarmHandoffMs = options.alarmHandoffMs ?? 14 * 60_000;
  const defaultAttemptTimeoutMs = options.attemptTimeoutMs ?? 5 * 60_000;
  const defaultRetryDelay =
    options.retries?.delay ??
    ((attempt: number) => jitter(exponential(attempt)));
  const defaultMaxAttempts = options.retries?.maxAttempts ?? 5;
  if (typeof defaultRetryDelay !== 'function') {
    throw new TypeError('retries.delay must be a function');
  }
  if (!Number.isInteger(alarmConcurrency) || alarmConcurrency < 1) {
    throw new RangeError('alarmConcurrency must be a positive integer');
  }
  if (
    !Number.isInteger(defaultAttemptTimeoutMs) ||
    defaultAttemptTimeoutMs < 1
  ) {
    throw new RangeError('attemptTimeoutMs must be a positive integer');
  }
  if (!Number.isInteger(defaultMaxAttempts) || defaultMaxAttempts < 1) {
    throw new RangeError('retries.maxAttempts must be a positive integer');
  }

  const methodOptions = Object.fromEntries(
    Object.entries(options.methods ?? {}).map(([operation, method]) => [
      operation,
      method === undefined
        ? undefined
        : durabilityMethodOptionsSchema.parse(method),
    ])
  ) as Record<string, DurabilityMethodOptions | undefined>;
  for (const [operation, method] of Object.entries(methodOptions)) {
    if (
      method?.attemptTimeoutMs !== undefined &&
      (!Number.isInteger(method.attemptTimeoutMs) ||
        method.attemptTimeoutMs < 1)
    ) {
      throw new RangeError(
        `methods.${operation}.attemptTimeoutMs must be a positive integer`
      );
    }
    if (
      method?.retries?.maxAttempts !== undefined &&
      (!Number.isInteger(method.retries.maxAttempts) ||
        method.retries.maxAttempts < 1)
    ) {
      throw new RangeError(
        `methods.${operation}.retries.maxAttempts must be a positive integer`
      );
    }
  }

  const alarmMethodOptions = new Map(
    Object.entries(options.alarmMethods ?? {}).map(([name, method]) => [
      name,
      durabilityAlarmMethodOptionsSchema.parse(method),
    ])
  );
  for (const [name, method] of alarmMethodOptions) {
    if (
      method?.attemptTimeoutMs !== undefined &&
      (!Number.isInteger(method.attemptTimeoutMs) ||
        method.attemptTimeoutMs < 1)
    ) {
      throw new RangeError(
        `alarmMethods.${name}.attemptTimeoutMs must be a positive integer`
      );
    }
    if (
      method?.retries?.maxAttempts !== undefined &&
      (!Number.isInteger(method.retries.maxAttempts) ||
        method.retries.maxAttempts < 1)
    ) {
      throw new RangeError(
        `alarmMethods.${name}.retries.maxAttempts must be a positive integer`
      );
    }
  }

  const executionPolicy = (operation: string) => {
    const method = methodOptions[operation];
    return {
      attemptTimeoutMs: method?.attemptTimeoutMs ?? defaultAttemptTimeoutMs,
      delay: method?.retries?.delay ?? defaultRetryDelay,
      maxAttempts: method?.retries?.maxAttempts ?? defaultMaxAttempts,
      resultCodec: method?.resultCodec,
    };
  };

  const alarmExecutionPolicy = (name: string) => {
    const method = alarmMethodOptions.get(name);
    return {
      attemptTimeoutMs: method?.attemptTimeoutMs ?? defaultAttemptTimeoutMs,
      delay: method?.retries?.delay ?? defaultRetryDelay,
      maxAttempts: method?.retries?.maxAttempts ?? defaultMaxAttempts,
      retryTimeouts: method?.retryTimeouts ?? false,
    };
  };

  const isNonRetryable = (error: unknown): boolean => {
    if (error instanceof NonRetryableError) {
      return true;
    }
    if (typeof error !== 'object' || error === null) {
      return false;
    }
    const value = error as {
      constructor?: { name?: string };
      name?: string;
    };
    return (
      value.name === 'NonRetryableError' ||
      value.constructor?.name === 'NonRetryableError'
    );
  };

  const describeError = (error: unknown): { name: string; message: string } => {
    if (error instanceof Error) {
      return {
        name: error.name || 'Error',
        message: error.message || 'Durable operation failed',
      };
    }
    if (
      typeof error === 'string' ||
      typeof error === 'number' ||
      typeof error === 'boolean'
    ) {
      return { name: 'Error', message: String(error) };
    }
    return { name: 'Error', message: 'Durable handler failed' };
  };

  const remediationFor = (
    classification: DurableFailureClassification
  ): string | null => {
    switch (classification) {
      case 'result_serialization_error':
        return resultSerializationRemediation;
      case 'retry_policy_error':
        return retryPolicyRemediation;
      case 'payload_decode_error':
      case 'payload_version_error':
        return payloadRemediation;
      case 'handler_error':
      case 'handler_timeout':
        return null;
    }
  };

  const failureFromRow = (
    row: Pick<
      CallRow,
      | 'last_error'
      | 'last_error_name'
      | 'failure_kind'
      | 'outcome_may_be_unknown'
      | 'failure_remediation'
    >
  ): DurableFailureDetails | null => {
    if (row.last_error === null) {
      return null;
    }
    const classification = row.failure_kind ?? 'handler_error';
    return {
      classification,
      name: row.last_error_name ?? 'Error',
      message: row.last_error,
      outcomeMayBeUnknown: row.outcome_may_be_unknown === 1,
      remediation: row.failure_remediation ?? remediationFor(classification),
    };
  };

  const serializeResult = (
    operation: string,
    attempt: number,
    result: unknown
  ): string => {
    try {
      const codec = executionPolicy(operation).resultCodec;
      const persisted = codec ? codec.serialize(result) : result;
      return serializeStoredValue(persisted);
    } catch {
      throw new DurableResultSerializationError(operation, attempt);
    }
  };

  const deserializeResult = (operation: string, value: string): unknown => {
    try {
      const persisted = deserializeStoredValue(value);
      const codec = executionPolicy(operation).resultCodec;
      return codec ? codec.deserialize(persisted) : persisted;
    } catch {
      throw new DurableResultDeserializationError(operation);
    }
  };

  const getCall = (id: string): CallRow | undefined =>
    qb
      .fetchOne<CallRow>({
        tableName,
        where: { conditions: 'id = ?', params: [id] },
      })
      .execute().results;

  const getResult = (
    operation: string,
    idempotencyKey: string
  ): DurableOperationResult<unknown> => {
    const call = getCall(idempotencyKey);
    if (!call) {
      return { status: 'not_found' };
    }
    assertOperation(idempotencyKey, call.operation, operation);
    if (call.status === 'pending') {
      return {
        status: 'pending',
        attempt: call.attempt,
        nextAttemptAt: call.next_attempt_at,
        lastError: call.last_error,
        lastFailure: failureFromRow(call),
      };
    }
    if (call.status === 'failed') {
      return {
        status: 'failed',
        attempt: call.attempt,
        error: failureFromRow(call) ?? {
          classification: 'handler_error',
          name: 'Error',
          message: 'Durable operation failed',
          outcomeMayBeUnknown: false,
          remediation: null,
        },
      };
    }
    if (call.result === null) {
      throw new Error(
        `Completed durable call "${idempotencyKey}" has no result`
      );
    }
    return {
      status: 'completed',
      result: deserializeResult(operation, call.result),
    };
  };

  const listDueIds = (now: number, limit: number): string[] =>
    (
      qb
        .fetchAll<Pick<CallRow, 'id'>>({
          tableName,
          fields: 'id',
          where: {
            conditions: "status = 'pending' AND next_attempt_at <= ?",
            params: [now],
          },
          orderBy: 'next_attempt_at ASC',
          limit,
        })
        .execute().results ?? []
    ).map((call) => call.id);

  const getNextPendingAt = (): number | undefined =>
    qb
      .fetchOne<Pick<CallRow, 'next_attempt_at'>>({
        tableName,
        fields: 'next_attempt_at',
        where: { conditions: "status = 'pending'" },
        orderBy: 'next_attempt_at ASC',
      })
      .execute().results?.next_attempt_at;

  const listDueAlarms = (now: number, limit: number): AlarmRow[] =>
    alarmRowSchema.array().parse(
      qb
        .fetchAll<AlarmRow>({
          tableName: alarmTableName,
          where: {
            conditions: "status = 'pending' AND next_attempt_at <= ?",
            params: [now],
          },
          orderBy: 'next_attempt_at ASC',
          limit,
        })
        .execute().results ?? []
    );

  const getNextNamedAlarmAt = (): number | undefined =>
    alarmRowSchema
      .pick({ next_attempt_at: true })
      .optional()
      .parse(
        qb
          .fetchOne<Pick<AlarmRow, 'next_attempt_at'>>({
            tableName: alarmTableName,
            fields: 'next_attempt_at',
            where: { conditions: "status = 'pending'" },
            orderBy: 'next_attempt_at ASC',
          })
          .execute().results
      )?.next_attempt_at;

  const getNextAlarmAt = (): number | undefined => {
    const candidates = [getNextPendingAt(), getNextNamedAlarmAt()].filter(
      (value): value is number => value !== undefined
    );
    return candidates.length === 0 ? undefined : Math.min(...candidates);
  };

  const runConcurrent = async <Item>(
    items: Item[],
    concurrency: number,
    worker: (item: Item) => Promise<void>
  ): Promise<void> => {
    let nextIndex = 0;
    await Promise.all(
      Array.from({ length: Math.min(concurrency, items.length) }, async () => {
        while (nextIndex < items.length) {
          const item = items[nextIndex++];
          if (item !== undefined) {
            // eslint-disable-next-line no-await-in-loop
            await worker(item);
          }
        }
      })
    );
  };

  const assertOperation = (
    id: string,
    existingOperation: string,
    requestedOperation: string
  ) => {
    if (existingOperation !== requestedOperation) {
      throw new DuplicateDurableCallError(
        id,
        existingOperation,
        requestedOperation
      );
    }
  };

  const reconcileAlarm = async (transaction: DurableObjectTransaction) => {
    const nextAlarmAt = getNextAlarmAt();
    const currentAlarm = await transaction.getAlarm();
    if (nextAlarmAt === undefined) {
      if (currentAlarm !== null) {
        await transaction.deleteAlarm();
      }
      return;
    }

    const target = Math.max(nextAlarmAt, Date.now());
    if (currentAlarm !== target) {
      await transaction.setAlarm(target);
    }
  };

  const persistCallFailure = async (input: {
    id: string;
    status: 'pending' | 'failed';
    attempt: number;
    nextAttemptAt: number;
    error: unknown;
    classification: DurableFailureClassification;
    outcomeMayBeUnknown?: boolean;
    remediation?: string | null;
  }): Promise<void> => {
    const described = describeError(input.error);
    await context.storage.transaction(async (transaction) => {
      qb.update({
        tableName,
        data: {
          status: input.status,
          attempt: input.attempt,
          next_attempt_at: input.nextAttemptAt,
          last_error: described.message,
          last_error_name: described.name,
          failure_kind: input.classification,
          outcome_may_be_unknown: input.outcomeMayBeUnknown ? 1 : 0,
          failure_remediation:
            input.remediation ?? remediationFor(input.classification),
        },
        where: { conditions: 'id = ?', params: [input.id] },
      }).execute();
      await reconcileAlarm(transaction);
    });
  };

  const persistAlarmFailure = async (input: {
    row: AlarmRow;
    status: 'pending' | 'failed';
    nextAttemptAt: number;
    error: unknown;
    classification: DurableFailureClassification;
    outcomeMayBeUnknown?: boolean;
    remediation?: string | null;
  }): Promise<void> => {
    const described = describeError(input.error);
    await context.storage.transaction(async (transaction) => {
      const current = alarmGenerationSchema.optional().parse(
        context.storage.sql
          .exec<Pick<AlarmRow, 'generation_id'>>(
            `UPDATE durability_alarms
             SET status = ?,
                 next_attempt_at = ?,
                 last_error = ?,
                 last_error_name = ?,
                 failure_kind = ?,
                 outcome_may_be_unknown = ?,
                 failure_remediation = ?
             WHERE name = ? AND generation_id = ?
             RETURNING generation_id`,
            input.status,
            input.nextAttemptAt,
            described.message,
            described.name,
            input.classification,
            input.outcomeMayBeUnknown ? 1 : 0,
            input.remediation ?? remediationFor(input.classification),
            input.row.name,
            input.row.generation_id
          )
          .toArray()[0]
      );
      if (current) {
        await reconcileAlarm(transaction);
      }
    });
  };

  const evaluateRetryDelay = (
    target: 'operation' | 'named_alarm',
    operation: string,
    attempt: number,
    delay: (attempt: number) => number
  ):
    | { nextAttemptAt: number; error?: never }
    | { nextAttemptAt?: never; error: DurableRetryPolicyError } => {
    try {
      const baseDelay = delay(attempt);
      if (!Number.isFinite(baseDelay) || baseDelay < 0) {
        throw new TypeError('Retry delay must be non-negative and finite');
      }
      return { nextAttemptAt: Date.now() + Math.round(baseDelay) };
    } catch {
      return {
        error: new DurableRetryPolicyError(target, operation, attempt),
      };
    }
  };

  const armForHandoff = async (timestamp: number) => {
    await context.storage.transaction(async (transaction) => {
      const currentAlarm = await transaction.getAlarm();
      if (currentAlarm === null || currentAlarm > timestamp) {
        await transaction.setAlarm(timestamp);
      }
    });
  };

  let alarmRefresh: Promise<void> | undefined;
  const scheduleNextAlarm = (): Promise<void> => {
    if (alarmRefresh) {
      return alarmRefresh;
    }

    alarmRefresh = context.storage.transaction(reconcileAlarm).finally(() => {
      alarmRefresh = undefined;
    });
    return alarmRefresh;
  };

  const scheduleNamedAlarm = async (name: string, scheduledTime: number) => {
    if (!Number.isInteger(scheduledTime) || scheduledTime < 0) {
      throw new RangeError('scheduledTime must be a non-negative integer');
    }

    await context.storage.transaction(async (transaction) => {
      context.storage.sql.exec(
        `INSERT INTO durability_alarms
          (name, generation_id, status, scheduled_at, next_attempt_at, attempt)
          VALUES (?, ?, 'pending', ?, ?, 0)
          ON CONFLICT(name) DO UPDATE SET
            generation_id = excluded.generation_id,
            status = 'pending',
            scheduled_at = excluded.scheduled_at,
            next_attempt_at = excluded.next_attempt_at,
            attempt = 0,
            last_error = NULL,
            last_error_name = NULL,
            failure_kind = NULL,
            outcome_may_be_unknown = 0,
            failure_remediation = NULL`,
        name,
        crypto.randomUUID(),
        scheduledTime,
        scheduledTime
      );
      await reconcileAlarm(transaction);
    });
  };

  const executeNamedAlarm = (
    row: AlarmRow,
    platform: AlarmInvocationInfo | undefined
  ): Promise<void> => {
    const running = activeAlarms.get(row.name);
    if (running) {
      return running;
    }

    let releaseActive: (() => void) | undefined;
    const settled = new Promise<void>((resolve) => {
      releaseActive = resolve;
    });
    let executionSettled = false;
    let handlerStarted = false;
    let handlerSettled = false;
    const releaseIfSettled = () => {
      if (executionSettled && (!handlerStarted || handlerSettled)) {
        releaseActive?.();
      }
    };

    const execution = (async () => {
      const updated = alarmAttemptSchema.optional().parse(
        context.storage.sql
          .exec<Pick<AlarmRow, 'attempt'>>(
            `UPDATE durability_alarms
             SET attempt = attempt + 1
             WHERE name = ? AND generation_id = ? AND status = 'pending'
             RETURNING attempt`,
            row.name,
            row.generation_id
          )
          .toArray()[0]
      );
      if (!updated) {
        return undefined;
      }

      const policy = alarmExecutionPolicy(row.name);
      const controller = new AbortController();
      let timeout: ReturnType<typeof setTimeout> | undefined;
      let handlerSucceeded = false;
      try {
        const handler = alarmHandlers.get(row.name);
        if (!handler) {
          throw new NonRetryableError(
            `No named alarm handler registered for "${row.name}"`
          );
        }

        handlerStarted = true;
        const handlerResult = Promise.resolve().then(() =>
          handler({
            name: row.name,
            scheduledTime: row.scheduled_at,
            attempt: updated.attempt,
            isRetry: updated.attempt > 1,
            retryCount: updated.attempt - 1,
            idempotencyKey: `durability-alarm:v1:${row.generation_id}`,
            signal: controller.signal,
            platform,
          })
        );
        void handlerResult
          .finally(() => {
            handlerSettled = true;
            releaseIfSettled();
          })
          .catch(() => undefined);
        const timeoutResult = new Promise<never>((_resolve, reject) => {
          timeout = setTimeout(() => {
            const error = new DurableAlarmTimeoutError(
              row.name,
              policy.attemptTimeoutMs
            );
            controller.abort(error);
            reject(error);
          }, policy.attemptTimeoutMs);
        });

        await Promise.race([handlerResult, timeoutResult]);
        handlerSucceeded = true;
      } catch (error) {
        const timedOut = error instanceof DurableAlarmTimeoutError;
        const classification: DurableFailureClassification = timedOut
          ? 'handler_timeout'
          : 'handler_error';
        const terminal =
          isNonRetryable(error) ||
          updated.attempt >= policy.maxAttempts ||
          (timedOut && !policy.retryTimeouts);

        if (terminal) {
          await persistAlarmFailure({
            row,
            status: 'failed',
            nextAttemptAt: Date.now(),
            error,
            classification,
            outcomeMayBeUnknown: timedOut,
          });
        } else {
          const retry = evaluateRetryDelay(
            'named_alarm',
            row.name,
            updated.attempt,
            policy.delay
          );
          if (retry.error) {
            await persistAlarmFailure({
              row,
              status: 'failed',
              nextAttemptAt: Date.now(),
              error: retry.error,
              classification: 'retry_policy_error',
            });
          } else {
            await persistAlarmFailure({
              row,
              status: 'pending',
              nextAttemptAt: retry.nextAttemptAt,
              error,
              classification,
              outcomeMayBeUnknown: timedOut,
            });
          }
        }
      } finally {
        if (timeout !== undefined) {
          clearTimeout(timeout);
        }
      }

      if (handlerSucceeded) {
        context.storage.sql.exec(
          `DELETE FROM durability_alarms
             WHERE name = ? AND generation_id = ?`,
          row.name,
          row.generation_id
        );
      }
      return undefined;
    })().finally(() => {
      executionSettled = true;
      releaseIfSettled();
    });

    activeAlarms.set(row.name, settled);
    void settled.finally(() => {
      if (activeAlarms.get(row.name) === settled) {
        activeAlarms.delete(row.name);
      }
    });
    return execution;
  };

  const execute = (id: string): Promise<unknown> => {
    const running = active.get(id);
    if (running) {
      return running;
    }

    const execution = (async () => {
      const call = getCall(id);
      if (!call) {
        return undefined;
      }
      if (call.status === 'completed') {
        if (call.result === null) {
          throw new Error(`Completed durable call "${id}" has no result`);
        }
        return deserializeResult(call.operation, call.result);
      }
      if (call.status === 'failed') {
        return undefined;
      }

      let payload: JsonValue | undefined;
      try {
        payload = deserializeStoredValue(call.payload);
      } catch (error) {
        const versionFailure =
          error instanceof StoredValueFormatError && error.kind === 'version';
        const payloadError = versionFailure
          ? new DurablePayloadVersionError(call.operation)
          : new DurablePayloadDecodeError(call.operation);
        await persistCallFailure({
          id,
          status: 'failed',
          attempt: call.attempt,
          nextAttemptAt: Date.now(),
          error: payloadError,
          classification: versionFailure
            ? 'payload_version_error'
            : 'payload_decode_error',
          remediation: payloadError.remediation,
        });
        throw payloadError;
      }

      const handler = handlers[call.operation] as
        | ((durableCall: DurableCall<unknown>) => unknown)
        | undefined;
      const attempt = call.attempt + 1;
      const policy = executionPolicy(call.operation);

      qb.update({
        tableName,
        data: { attempt },
        where: {
          conditions: "id = ? AND status = 'pending'",
          params: [id],
        },
      }).execute();

      let result: unknown;
      let timeout: ReturnType<typeof setTimeout> | undefined;
      const controller = new AbortController();
      try {
        if (!handler) {
          throw new NonRetryableError(
            `No handler registered for operation "${call.operation}"`
          );
        }

        const handlerResult = Promise.resolve().then(() =>
          handler({
            id,
            operation: call.operation,
            payload,
            attempt,
            signal: controller.signal,
          })
        );
        const timeoutResult = new Promise<never>((_resolve, reject) => {
          timeout = setTimeout(() => {
            const error = new DurableAttemptTimeoutError(
              call.operation,
              policy.attemptTimeoutMs
            );
            controller.abort(error);
            reject(error);
          }, policy.attemptTimeoutMs);
        });
        result = await Promise.race([handlerResult, timeoutResult]);
      } catch (error) {
        const timedOut = error instanceof DurableAttemptTimeoutError;
        const classification: DurableFailureClassification = timedOut
          ? 'handler_timeout'
          : 'handler_error';
        const terminal = isNonRetryable(error) || attempt >= policy.maxAttempts;
        let thrown = error;

        if (terminal) {
          await persistCallFailure({
            id,
            status: 'failed',
            attempt,
            nextAttemptAt: Date.now(),
            error,
            classification,
            outcomeMayBeUnknown: timedOut,
          });
        } else {
          const retry = evaluateRetryDelay(
            'operation',
            call.operation,
            attempt,
            policy.delay
          );
          if (retry.error) {
            thrown = retry.error;
            await persistCallFailure({
              id,
              status: 'failed',
              attempt,
              nextAttemptAt: Date.now(),
              error: retry.error,
              classification: 'retry_policy_error',
              remediation: retry.error.remediation,
            });
          } else {
            await persistCallFailure({
              id,
              status: 'pending',
              attempt,
              nextAttemptAt: retry.nextAttemptAt,
              error,
              classification,
              outcomeMayBeUnknown: timedOut,
            });
          }
        }
        throw thrown;
      } finally {
        if (timeout !== undefined) {
          clearTimeout(timeout);
        }
      }

      let serializedResult: string;
      try {
        serializedResult = serializeResult(call.operation, attempt, result);
      } catch {
        const error = new DurableResultSerializationError(
          call.operation,
          attempt
        );
        await persistCallFailure({
          id,
          status: 'failed',
          attempt,
          nextAttemptAt: Date.now(),
          error,
          classification: 'result_serialization_error',
          outcomeMayBeUnknown: true,
          remediation: error.remediation,
        });
        throw error;
      }

      qb.update({
        tableName,
        data: {
          status: 'completed',
          result: serializedResult,
          last_error: null,
          last_error_name: null,
          failure_kind: null,
          outcome_may_be_unknown: 0,
          failure_remediation: null,
          completed_at: Date.now(),
        },
        where: { conditions: 'id = ?', params: [id] },
      }).execute();
      return result;
    })();

    active.set(id, execution);
    void execution.finally(() => active.delete(id)).catch(() => undefined);
    return execution;
  };

  const run = async (input: {
    id: string;
    operation: string;
    payload: unknown;
  }): Promise<void> => {
    const existing = getCall(input.id);
    if (existing) {
      assertOperation(input.id, existing.operation, input.operation);
      if (existing.status === 'completed' || existing.status === 'failed') {
        return;
      }
      await context.storage.transaction(reconcileAlarm);
    } else {
      let payload: string;
      try {
        payload = serializeStoredValue(input.payload);
      } catch {
        throw new DurablePayloadSerializationError(input.operation);
      }
      const now = Date.now();
      await context.storage.transaction(async (transaction) => {
        qb.insert({
          tableName,
          data: {
            id: input.id,
            operation: input.operation,
            payload,
            status: 'pending',
            attempt: 0,
            next_attempt_at: now,
          },
        }).execute();
        await reconcileAlarm(transaction);
      });
    }

    const execution = execute(input.id);
    void execution.then(() => scheduleNextAlarm()).catch(() => undefined);
  };

  const replay = async (
    operation: string,
    idempotencyKey: string,
    replayOptions: DurableReplayOptions = {}
  ): Promise<void> => {
    const call = getCall(idempotencyKey);
    if (!call) {
      throw new DurableReplayError(idempotencyKey, 'not_found');
    }
    assertOperation(idempotencyKey, call.operation, operation);
    if (call.status !== 'failed') {
      throw new DurableReplayError(idempotencyKey, call.status);
    }
    if (
      call.outcome_may_be_unknown === 1 &&
      replayOptions.acknowledgeUnknownOutcome !== true
    ) {
      throw new DurableReplayRequiresAcknowledgementError(
        operation,
        idempotencyKey
      );
    }

    await context.storage.transaction(async (transaction) => {
      qb.update({
        tableName,
        data: {
          status: 'pending',
          result: null,
          attempt: 0,
          next_attempt_at: Date.now(),
          last_error: null,
          last_error_name: null,
          failure_kind: null,
          outcome_may_be_unknown: 0,
          failure_remediation: null,
          completed_at: null,
        },
        where: {
          conditions: "id = ? AND status = 'failed'",
          params: [idempotencyKey],
        },
      }).execute();
      await reconcileAlarm(transaction);
    });

    const execution = execute(idempotencyKey);
    void execution.then(() => scheduleNextAlarm()).catch(() => undefined);
  };

  const alarm = async (alarmInfo?: AlarmInvocationInfo): Promise<void> => {
    const startedAt = Date.now();
    const due = listDueIds(startedAt, 100);
    const dueAlarms = listDueAlarms(startedAt, 100);
    if (due.length === 0 && dueAlarms.length === 0) {
      await scheduleNextAlarm();
      return;
    }

    const operationExecution = runConcurrent(
      due,
      alarmConcurrency,
      async (id) => {
        try {
          await execute(id);
        } catch {
          return;
        }
      }
    );
    const namedAlarmFailures: unknown[] = [];
    const namedAlarmExecution = runConcurrent(
      dueAlarms,
      alarmConcurrency,
      async (row) => {
        try {
          await executeNamedAlarm(row, alarmInfo);
        } catch (error) {
          namedAlarmFailures.push(error);
        }
      }
    ).then(() => {
      if (namedAlarmFailures.length > 0) {
        throw namedAlarmFailures[0];
      }
      return undefined;
    });
    const execution = Promise.all([
      operationExecution,
      namedAlarmExecution,
    ]).then(() => undefined);
    void execution.catch(() => undefined);

    let timeout: ReturnType<typeof setTimeout> | undefined;
    const handoff = Symbol('alarm handoff');
    const remaining = alarmHandoffMs - (Date.now() - startedAt);
    let result: void | typeof handoff;
    try {
      result = await Promise.race([
        execution,
        new Promise<typeof handoff>((resolve) => {
          timeout = setTimeout(() => resolve(handoff), Math.max(remaining, 0));
        }),
      ]);
    } finally {
      if (timeout !== undefined) {
        clearTimeout(timeout);
      }
    }

    if (result === handoff) {
      await armForHandoff(Date.now());
      return;
    }
    await scheduleNextAlarm();
  };

  for (const name of alarmHandlers.keys()) {
    if (name in alarm) {
      throw new Error(`"${name}" is reserved by durability alarms`);
    }
    Object.assign(alarm, {
      [name]: (scheduledTime: number) =>
        scheduleNamedAlarm(name, scheduledTime),
    });
  }

  const durability: Record<string, unknown> = { alarm };
  for (const operation of Object.keys(handlers) as (keyof Handlers &
    string)[]) {
    if (operation === 'alarm') {
      throw new Error(`"${operation}" is reserved by durability`);
    }

    const durableOperation = (input: { id: string; payload: unknown }) =>
      run({ ...input, operation });
    durableOperation.getResult = async (idempotencyKey: string) =>
      getResult(operation, idempotencyKey);
    durableOperation.replay = (
      idempotencyKey: string,
      replayOptions?: DurableReplayOptions
    ) => replay(operation, idempotencyKey, replayOptions);
    durability[operation] = durableOperation;
  }

  const isCompleteDurability = (
    value: Record<string, unknown>
  ): value is Record<string, unknown> & Durability<Handlers, AlarmNames> => {
    const alarmValue = value['alarm'];
    if (typeof alarmValue !== 'function') {
      return false;
    }
    for (const name of alarmHandlers.keys()) {
      if (typeof Reflect.get(alarmValue, name) !== 'function') {
        return false;
      }
    }
    for (const operation of Object.keys(handlers)) {
      const method = value[operation];
      if (
        typeof method !== 'function' ||
        typeof Reflect.get(method, 'getResult') !== 'function' ||
        typeof Reflect.get(method, 'replay') !== 'function'
      ) {
        return false;
      }
    }
    return true;
  };

  if (!isCompleteDurability(durability)) {
    throw new Error('Durability methods were not initialized');
  }
  return durability;
};
