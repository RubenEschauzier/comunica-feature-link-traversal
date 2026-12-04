import type { IActionHttp, IActorHttpOutput, IActorHttpArgs, MediatorHttp } from '@comunica/bus-http';
import { ActorHttp } from '@comunica/bus-http';
import type { TestResult } from '@comunica/core';
import { ActionContextKey, failTest, passTest } from '@comunica/core';
import type { IMediatorTypeTime } from '@comunica/mediatortype-time';

/**
 * An http actor that caps how many SPARQL query requests are open at once. A request beyond the cap waits, in
 * arrival order, until an open one has ended. A request is open from the moment it is sent until its answer's body
 * has been read to the end, has failed or has been cancelled. Other requests (documents) are not counted or held.
 *
 * Without a cap, the engine can have thousands of SPARQL requests open at one endpoint. An endpoint that cannot
 * accept that many connections drops some of them, and the query that sent them fails.
 */
export class ActorHttpLimitOpenSparql extends ActorHttp {
  // Context key to indicate that the actor has already wrapped the given request
  private static readonly keyWrapped =
    new ActionContextKey<boolean>('urn:comunica:actor-http-limit-open-sparql#wrapped');

  // Statuses whose responses cannot be constructed with a body
  private static readonly statusesWithoutBody = new Set([ 101, 204, 205, 304 ]);

  private readonly mediatorHttp: MediatorHttp;
  private readonly maxOpen: number;
  private open = 0;
  private readonly waiting: (() => void)[] = [];

  public constructor(args: IActorHttpLimitOpenSparqlArgs) {
    super(args);
    this.mediatorHttp = args.mediatorHttp;
    this.maxOpen = args.maxOpen;
  }

  public async test(action: IActionHttp): Promise<TestResult<IMediatorTypeTime>> {
    if (action.context.has(ActorHttpLimitOpenSparql.keyWrapped)) {
      return failTest(`${this.name} can only wrap a request once`);
    }
    if (!ActorHttpLimitOpenSparql.isSparqlQuery(action)) {
      return failTest(`${this.name} only limits SPARQL query requests`);
    }
    return passTest({ time: 0 });
  }

  /**
   * Whether a request asks a SPARQL query: in the URL (GET), as a form-encoded body (POST) or as a
   * sparql-query body (POST or QUERY), as fetch-sparql-endpoint sends it.
   * @param action The HTTP action.
   */
  public static isSparqlQuery(action: IActionHttp): boolean {
    if (ActorHttp.getInputUrl(action.input).searchParams.has('query')) {
      return true;
    }
    const body = action.init?.body;
    if (body instanceof URLSearchParams) {
      return body.has('query');
    }
    const type = new Headers(action.init?.headers).get('content-type')?.split(';')[0].trim().toLowerCase();
    if (type === 'application/x-www-form-urlencoded' && typeof body === 'string') {
      return new URLSearchParams(body).has('query');
    }
    return type === 'application/sparql-query';
  }

  public async run(action: IActionHttp): Promise<IActorHttpOutput> {
    await this.acquire(action.init?.signal ?? undefined);
    let released = false;
    const release = (): void => {
      if (!released) {
        released = true;
        this.release();
      }
    };
    let response: Response;
    try {
      response = await this.mediatorHttp.mediate({
        ...action,
        context: action.context.set(ActorHttpLimitOpenSparql.keyWrapped, true),
      });
    } catch (error: unknown) {
      release();
      throw error;
    }
    if (!response.body || ActorHttpLimitOpenSparql.statusesWithoutBody.has(response.status)) {
      release();
      return response;
    }
    const reader = response.body.getReader();
    const body = new ReadableStream<Uint8Array>({
      async pull(controller): Promise<void> {
        try {
          const { done, value } = await reader.read();
          if (done) {
            release();
            controller.close();
          } else {
            controller.enqueue(value);
          }
        } catch (error: unknown) {
          release();
          controller.error(error);
        }
      },
      async cancel(reason): Promise<void> {
        release();
        await reader.cancel(reason);
      },
    });
    const wrapped = new Response(body, {
      status: response.status,
      statusText: response.statusText,
      headers: response.headers,
    });
    Object.defineProperty(wrapped, 'url', { value: response.url });
    return wrapped;
  }

  /**
   * Waits until fewer than maxOpen requests are open, and counts this one as open.
   * A request whose signal aborts while it waits leaves the queue and fails with the signal's reason.
   * @param signal The request's abort signal, if any.
   */
  private async acquire(signal?: AbortSignal): Promise<void> {
    if (this.open < this.maxOpen) {
      this.open++;
      return;
    }
    signal?.throwIfAborted();
    await new Promise<void>((resolve, reject) => {
      const onAbort = (): void => {
        const index = this.waiting.indexOf(start);
        if (index >= 0) {
          this.waiting.splice(index, 1);
        }
        reject(signal!.reason);
      };
      const start = (): void => {
        signal?.removeEventListener('abort', onAbort);
        resolve();
      };
      signal?.addEventListener('abort', onAbort, { once: true });
      this.waiting.push(start);
    });
  }

  /**
   * Ends an open request: its slot passes straight to the first waiting request, if any.
   */
  private release(): void {
    const next = this.waiting.shift();
    if (next) {
      next();
    } else {
      this.open--;
    }
  }
}

export interface IActorHttpLimitOpenSparqlArgs extends IActorHttpArgs {
  /**
   * The HTTP mediator.
   */
  mediatorHttp: MediatorHttp;
  /**
   * The most SPARQL query requests open at once, across all endpoints.
   * @range {integer}
   * @default {512}
   */
  maxOpen: number;
}
