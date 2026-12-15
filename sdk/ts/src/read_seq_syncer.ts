import type { Clock } from "./clock.js";
import { defaultClock } from "./clock.js";
import type { MessagingClient } from "./client.js";
import {
  DisposedError,
  MessagingError,
  ValidationError,
  isMessagingError,
} from "./errors.js";
import type { ReadState } from "./types.js";

export interface ReadSeqErrorInfo {
  readonly terminal: boolean;
}

export interface ReadSeqSyncerOptions {
  readonly client: MessagingClient;
  readonly conversationId: string;
  readonly clock?: Clock | undefined;
  readonly debounceMs?: number | undefined;
  readonly maxWaitMs?: number | undefined;
  readonly retryBaseMs?: number | undefined;
  readonly retryMaxMs?: number | undefined;
  readonly stopTimeoutMs?: number | undefined;
  readonly onAck?: ((state: ReadState) => void) | undefined;
  readonly onReadState?: ((state: ReadState) => void) | undefined;
  readonly onError?: ((error: unknown, info: ReadSeqErrorInfo) => void) | undefined;
}

interface InFlightSend {
  readonly seq: number;
  readonly promise: Promise<void>;
}

interface SendOutcome {
  readonly ok: boolean;
  readonly response?: ReadState | undefined;
  readonly error?: unknown;
}

function isTerminalError(error: unknown): boolean {
  if (isMessagingError(error)) {
    if (error.status === 404 && error.code === "unavailable") {
      return true;
    }
    if (error.status === 403) {
      return true;
    }
  }
  return false;
}

export class ReadSeqSyncer {
  private readonly client: MessagingClient;
  readonly conversationId: string;
  private readonly clock: Clock;
  private readonly debounceMs: number;
  private readonly maxWaitMs: number;
  private readonly retryBaseMs: number;
  private readonly retryMaxMs: number;
  private readonly stopTimeoutMs: number;
  private readonly onAck: ((state: ReadState) => void) | undefined;
  private readonly onReadState: ((state: ReadState) => void) | undefined;
  private readonly onError: ((error: unknown, info: ReadSeqErrorInfo) => void) | undefined;

  private desired: number;
  private acked: number;
  private inFlight: InFlightSend | null;
  private timerArmed: boolean;
  private timerHandle: unknown;
  private retryArmed: boolean;
  private retryHandle: unknown;
  private retryAttempt: number;
  private pendingSinceMono: number | null;
  private lastMarkMono: number;
  private lastAttemptSucceeded: boolean;
  private lastFailureKind: "none" | "invalid_request" | "terminal" | "retryable" | "other";
  private lastAttemptError: unknown;
  private lastResponseState: ReadState | null;
  private terminalFlag: boolean;
  private terminalErrorValue: unknown;
  private stoppedFlag: boolean;
  private stoppingFlag: boolean;
  private stopPromise: Promise<void> | null;
  private readonly stopFinishedPromise: Promise<void>;
  private readonly resolveStopFinished: () => void;

  constructor(options: ReadSeqSyncerOptions) {
    if (options === null || typeof options !== "object") {
      throw new ValidationError("ReadSeqSyncer requires options");
    }
    if (options.client === null || typeof options.client !== "object") {
      throw new ValidationError("ReadSeqSyncer requires a MessagingClient");
    }
    if (typeof options.conversationId !== "string" || options.conversationId.length === 0) {
      throw new ValidationError("ReadSeqSyncer requires conversationId");
    }
    this.client = options.client;
    this.conversationId = options.conversationId;
    this.clock = options.clock === undefined ? defaultClock : options.clock;
    this.debounceMs = options.debounceMs === undefined ? 500 : options.debounceMs;
    this.maxWaitMs = options.maxWaitMs === undefined ? 2000 : options.maxWaitMs;
    this.retryBaseMs = options.retryBaseMs === undefined ? 1000 : options.retryBaseMs;
    this.retryMaxMs = options.retryMaxMs === undefined ? 30000 : options.retryMaxMs;
    this.stopTimeoutMs = options.stopTimeoutMs === undefined ? 2000 : options.stopTimeoutMs;
    this.onAck = options.onAck;
    this.onReadState = options.onReadState;
    this.onError = options.onError;
    this.desired = 0;
    this.acked = 0;
    this.inFlight = null;
    this.timerArmed = false;
    this.timerHandle = null;
    this.retryArmed = false;
    this.retryHandle = null;
    this.retryAttempt = 0;
    this.pendingSinceMono = null;
    this.lastMarkMono = 0;
    this.lastAttemptSucceeded = true;
    this.lastFailureKind = "none";
    this.lastAttemptError = null;
    this.lastResponseState = null;
    this.terminalFlag = false;
    this.terminalErrorValue = null;
    this.stoppedFlag = false;
    this.stoppingFlag = false;
    this.stopPromise = null;
    let resolveStop: () => void = () => undefined;
    this.stopFinishedPromise = new Promise<void>((resolve) => {
      resolveStop = resolve;
    });
    this.resolveStopFinished = resolveStop;
  }

  get desiredSeq(): number {
    return this.desired;
  }

  get ackedSeq(): number {
    return this.acked;
  }

  get terminal(): boolean {
    return this.terminalFlag;
  }

  get terminalError(): unknown {
    return this.terminalErrorValue;
  }

  get stopped(): boolean {
    return this.stoppedFlag;
  }

  private emitError(error: unknown, terminal: boolean): void {
    if (terminal && error !== null && typeof error === "object") {
      try {
        (error as { terminal?: boolean }).terminal = true;
      } catch {
        // ignore frozen errors
      }
    }
    if (this.onError !== undefined) {
      try {
        this.onError(error, { terminal });
      } catch {
        // ignore observer errors
      }
    }
  }

  private emitAck(state: ReadState): void {
    if (this.onAck !== undefined) {
      try {
        this.onAck(state);
      } catch {
        // ignore observer errors
      }
    }
    if (this.onReadState !== undefined) {
      try {
        this.onReadState(state);
      } catch {
        // ignore observer errors
      }
    }
  }

  private clearDebounceTimer(): void {
    if (this.timerArmed) {
      this.clock.clearTimer(this.timerHandle);
      this.timerHandle = null;
      this.timerArmed = false;
    }
  }

  private clearRetryTimer(): void {
    if (this.retryArmed) {
      this.clock.clearTimer(this.retryHandle);
      this.retryHandle = null;
      this.retryArmed = false;
    }
  }

  private nextRetryDelay(): number {
    const exponent = this.retryAttempt > 20 ? 20 : this.retryAttempt;
    const scaled = this.retryBaseMs * Math.pow(2, exponent);
    let cap = scaled < this.retryMaxMs ? scaled : this.retryMaxMs;
    if (cap < this.retryBaseMs) {
      cap = this.retryBaseMs;
    }
    let r = this.clock.random();
    if (!(r >= 0 && r < 1)) {
      r = 0;
    }
    return cap / 2 + r * (cap / 2);
  }

  private scheduleRetry(): void {
    if (this.terminalFlag || this.stoppedFlag || this.stoppingFlag || this.retryArmed) {
      return;
    }
    const delay = this.nextRetryDelay();
    this.retryAttempt += 1;
    this.retryArmed = true;
    this.retryHandle = this.clock.setTimer(() => {
      this.retryArmed = false;
      this.retryHandle = null;
      if (this.terminalFlag || this.stoppedFlag || this.stoppingFlag) {
        return;
      }
      if (this.desired <= this.acked) {
        return;
      }
      this.sendOnce().then(
        () => undefined,
        () => undefined,
      );
    }, delay > 0 ? delay : 0);
  }

  private scheduleDebounce(): void {
    if (
      this.terminalFlag ||
      this.stoppedFlag ||
      this.stoppingFlag ||
      this.inFlight !== null ||
      this.retryArmed ||
      this.desired <= this.acked
    ) {
      return;
    }
    const now = this.clock.monotonicMs();
    if (this.pendingSinceMono === null) {
      this.pendingSinceMono = now;
    }
    const maxWaitRemaining = this.pendingSinceMono + this.maxWaitMs - now;
    let delay = this.debounceMs;
    if (maxWaitRemaining < delay) {
      delay = maxWaitRemaining;
    }
    if (delay < 0) {
      delay = 0;
    }
    this.clearDebounceTimer();
    this.timerArmed = true;
    this.timerHandle = this.clock.setTimer(() => {
      this.timerArmed = false;
      this.timerHandle = null;
      if (this.terminalFlag || this.stoppedFlag || this.stoppingFlag || this.inFlight !== null) {
        return;
      }
      if (this.desired <= this.acked) {
        return;
      }
      this.sendOnce().then(
        () => undefined,
        () => undefined,
      );
    }, delay);
  }

  markRead(seq: number): void {
    if (typeof seq !== "number" || !Number.isSafeInteger(seq) || seq < 0) {
      throw new ValidationError("seq must be a non-negative safe integer");
    }
    if (this.stoppedFlag || this.stoppingFlag || this.terminalFlag) {
      return;
    }
    if (seq > this.desired) {
      this.desired = seq;
    }
    this.lastMarkMono = this.clock.monotonicMs();
    if (this.desired <= this.acked) {
      this.pendingSinceMono = null;
      this.clearDebounceTimer();
      return;
    }
    if (this.pendingSinceMono === null) {
      this.pendingSinceMono = this.lastMarkMono;
    }
    if (this.inFlight !== null) {
      return;
    }
    if (this.retryArmed) {
      return;
    }
    this.scheduleDebounce();
  }

  noteServerReadSeq(seq: number): void {
    if (typeof seq !== "number" || !Number.isSafeInteger(seq) || seq < 0) {
      return;
    }
    if (seq > this.acked) {
      this.acked = seq;
    }
    if (seq > this.desired) {
      this.desired = seq;
    }
    if (this.desired <= this.acked) {
      this.pendingSinceMono = null;
      this.clearDebounceTimer();
    }
  }

  private async performSend(target: number): Promise<SendOutcome> {
    try {
      const response = await this.client.markRead(this.conversationId, target);
      return { ok: true, response };
    } catch (error) {
      return { ok: false, error };
    }
  }

  private handleFailure(error: unknown): void {
    this.lastAttemptSucceeded = false;
    this.lastResponseState = null;
    this.lastFailureKind = "other";
    this.lastAttemptError = error;
    if (this.stoppedFlag) {
      return;
    }
    if (isMessagingError(error)) {
      if (error.status === 400 && error.code === "invalid_request") {
        this.lastFailureKind = "invalid_request";
        this.desired = this.acked;
        this.pendingSinceMono = null;
        this.clearDebounceTimer();
        this.clearRetryTimer();
        this.emitError(error, false);
        return;
      }
      if (isTerminalError(error)) {
        this.lastFailureKind = "terminal";
        this.terminalFlag = true;
        this.terminalErrorValue = error;
        this.clearDebounceTimer();
        this.clearRetryTimer();
        this.pendingSinceMono = null;
        this.emitError(error, true);
        return;
      }
      if (error.status === 429 || error.status >= 500) {
        this.lastFailureKind = "retryable";
        this.emitError(error, false);
        if (!this.stoppingFlag) {
          this.scheduleRetry();
        }
        return;
      }
      this.lastFailureKind = "other";
      this.desired = this.acked;
      this.pendingSinceMono = null;
      this.clearDebounceTimer();
      this.emitError(error, false);
      return;
    }
    // Transport/network/timeout/cancelled failures are retryable here.
    this.lastFailureKind = "retryable";
    this.emitError(error, false);
    if (!this.stoppingFlag) {
      this.scheduleRetry();
    }
  }

  private sendOnce(allowStopping = false): Promise<void> {
    if (this.inFlight !== null) {
      return this.inFlight.promise;
    }
    if (this.stoppedFlag || this.terminalFlag || this.desired <= this.acked) {
      return Promise.resolve();
    }
    if (this.stoppingFlag && !allowStopping) {
      return Promise.resolve();
    }
    this.clearDebounceTimer();
    this.clearRetryTimer();
    this.pendingSinceMono = null;
    const target = this.desired;
    let resolveFlight: () => void = () => undefined;
    const promise = new Promise<void>((resolve) => {
      resolveFlight = resolve;
    });
    this.inFlight = { seq: target, promise };
    const outcomePromise = this.performSend(target);
    outcomePromise.then(
      (outcome) => {
        this.inFlight = null;
        if (this.stoppedFlag) {
          resolveFlight();
          return;
        }
        if (outcome.ok && outcome.response !== undefined) {
          const response = outcome.response;
          this.lastAttemptSucceeded = true;
          this.lastFailureKind = "none";
          this.lastAttemptError = null;
          this.lastResponseState = response;
          this.retryAttempt = 0;
          this.clearRetryTimer();
          let nextAcked = this.acked;
          if (response.read_seq > nextAcked) {
            nextAcked = response.read_seq;
          }
          if (target > nextAcked) {
            nextAcked = target;
          }
          this.acked = nextAcked;
          if (this.desired < this.acked) {
            this.desired = this.acked;
          }
          this.emitAck(response);
          if (this.desired > this.acked && !this.stoppingFlag) {
            this.scheduleDebounce();
          }
        } else {
          this.handleFailure(outcome.error);
        }
        resolveFlight();
      },
      (unexpected) => {
        this.inFlight = null;
        this.handleFailure(unexpected);
        resolveFlight();
      },
    );
    return promise;
  }

  private throwIfTerminal(): void {
    if (this.terminalFlag) {
      if (this.terminalErrorValue !== null && this.terminalErrorValue !== undefined) {
        throw this.terminalErrorValue;
      }
    }
  }

  async flush(): Promise<ReadState | null> {
    if (this.stoppedFlag) {
      if (this.desired > this.acked) {
        throw new DisposedError("ReadSeqSyncer stopped");
      }
      return null;
    }
    if (this.terminalFlag) {
      this.throwIfTerminal();
      return null;
    }
    this.clearDebounceTimer();
    if (this.desired <= this.acked) {
      return null;
    }
    this.clearRetryTimer();
    while (!this.stoppedFlag && !this.terminalFlag) {
      if (this.inFlight !== null) {
        const flightPromise = this.inFlight.promise;
        await Promise.race([flightPromise, this.stopFinishedPromise]);
        if (this.stoppedFlag) {
          if (this.desired > this.acked) {
            throw new DisposedError("ReadSeqSyncer stopped");
          }
          return null;
        }
        if (this.stoppingFlag) {
          if (this.desired > this.acked) {
            throw new DisposedError("ReadSeqSyncer stopped");
          }
          return null;
        }
        if (this.terminalFlag) {
          this.throwIfTerminal();
          return null;
        }
        if (this.lastFailureKind === "invalid_request" && this.lastAttemptError != null) {
          throw this.lastAttemptError;
        }
        if (this.retryArmed || !this.lastAttemptSucceeded) {
          return null;
        }
        if (this.desired <= this.acked) {
          return this.lastResponseState;
        }
        continue;
      }
      if (this.stoppingFlag) {
        if (this.desired > this.acked) {
          throw new DisposedError("ReadSeqSyncer stopped");
        }
        return null;
      }
      if (this.desired <= this.acked) {
        return null;
      }
      this.lastAttemptSucceeded = true;
      await this.sendOnce();
      if (this.stoppedFlag && this.desired > this.acked) {
        throw new DisposedError("ReadSeqSyncer stopped");
      }
      if (this.terminalFlag) {
        this.throwIfTerminal();
        return null;
      }
      if (this.stoppedFlag) {
        return null;
      }
      if (this.lastFailureKind === "invalid_request" && this.lastAttemptError != null) {
        throw this.lastAttemptError;
      }
      if (this.retryArmed || !this.lastAttemptSucceeded) {
        return null;
      }
      if (this.desired <= this.acked) {
        return this.lastResponseState;
      }
    }
    if (this.terminalFlag) {
      this.throwIfTerminal();
      return null;
    }
    if (this.stoppedFlag && this.desired > this.acked) {
      throw new DisposedError("ReadSeqSyncer stopped");
    }
    return null;
  }

  stop(): Promise<void> {
    if (this.stopPromise !== null) {
      return this.stopPromise;
    }
    if (this.stoppedFlag) {
      return Promise.resolve();
    }
    this.stoppingFlag = true;
    this.clearDebounceTimer();
    this.clearRetryTimer();
    this.pendingSinceMono = null;
    this.stopPromise = new Promise<void>((resolve) => {
      let settled = false;
      let timerArmed = false;
      let timerHandle: unknown = null;
      let stopFlushUsed = false;
      const finish = (): void => {
        if (settled) {
          return;
        }
        settled = true;
        if (timerArmed) {
          this.clock.clearTimer(timerHandle);
          timerArmed = false;
        }
        this.stoppingFlag = false;
        this.stoppedFlag = true;
        this.resolveStopFinished();
        resolve();
      };
      const waitExisting = (promise: Promise<void>): void => {
        promise.then(
          () => {
            if (settled) {
              return;
            }
            if (
              this.lastAttemptSucceeded &&
              !this.terminalFlag &&
              !this.stoppedFlag &&
              this.desired > this.acked &&
              !stopFlushUsed
            ) {
              sendStopFlush();
            } else {
              finish();
            }
          },
          () => {
            finish();
          },
        );
      };
      const sendStopFlush = (): void => {
        if (settled) {
          return;
        }
        if (this.terminalFlag || this.stoppedFlag || this.desired <= this.acked) {
          finish();
          return;
        }
        if (this.inFlight !== null) {
          waitExisting(this.inFlight.promise);
          return;
        }
        if (stopFlushUsed) {
          finish();
          return;
        }
        stopFlushUsed = true;
        this.sendOnce(true).then(
          () => {
            if (settled) {
              return;
            }
            finish();
          },
          () => {
            finish();
          },
        );
      };
      if (this.stopTimeoutMs > 0) {
        timerArmed = true;
        timerHandle = this.clock.setTimer(() => {
          timerArmed = false;
          finish();
        }, this.stopTimeoutMs);
      }
      if (this.terminalFlag) {
        const flight = this.inFlight;
        if (flight === null) {
          finish();
        } else {
          waitExisting(flight.promise);
        }
        return;
      }
      if (this.desired > this.acked) {
        sendStopFlush();
      } else {
        const flight = this.inFlight;
        if (flight === null) {
          finish();
        } else {
          waitExisting(flight.promise);
        }
      }
    });
    return this.stopPromise;
  }

  dispose(): Promise<void> {
    return this.stop();
  }
}
