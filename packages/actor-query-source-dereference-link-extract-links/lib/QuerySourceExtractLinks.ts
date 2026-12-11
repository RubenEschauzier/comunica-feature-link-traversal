import { claimHolds, complementOf, KnownSourceClaims, unclaimedOperation } from '@comunica/bus-derived-resource-execute';
import type { MediatorExtractLinks } from '@comunica/bus-extract-links';
import { ActorExtractLinks } from '@comunica/bus-extract-links';
import type {
  BindingsStream,
  ComunicaDataFactory,
  FragmentSelectorShape,
  IActionContext,
  IQueryBindingsOptions,
  IQuerySource,
  QuerySourceReference,
} from '@comunica/types';
import type { ILinkTraversalManager } from '@comunica/types-link-traversal';
import { Algebra, AlgebraFactory, algebraUtils } from '@comunica/utils-algebra';
import type * as RDF from '@rdfjs/types';
import type { AsyncIterator } from 'asynciterator';
import { ArrayIterator, MappingIterator, TransformIterator, UnionIterator } from 'asynciterator';
import { PassThrough } from 'readable-stream';

/**
 * A mapping iterator that calls back once it closes, whether it ends or is destroyed.
 */
class ClosingMappingIterator<T> extends MappingIterator<T> {
  public constructor(source: AsyncIterator<T>, map: (item: T) => T, private readonly onClose: () => void) {
    super(source, map);
  }

  protected override _end(destroy: boolean): void {
    super._end(destroy);
    this.onClose();
  }
}

/**
 * A query source that extracts links from the answers of another query source, as link traversal extracts
 * them from documents, and hands them to the link traversal manager.
 *
 * The bindings are passed on unchanged. For every binding, the triples it matched in the triple patterns of
 * the operation are rebuilt and streamed into the extract links mediator, under the url of the source. Until
 * that stream has ended and its links are handed over, the source is registered as work in progress with the
 * manager, so traversal does not end before these links can be followed.
 */
export class QuerySourceExtractLinks implements IQuerySource {
  public readonly referenceValue: QuerySourceReference;

  public constructor(
    public readonly innerSource: IQuerySource,
    private readonly url: string,
    private readonly mediatorExtractLinks: MediatorExtractLinks,
    private readonly linkTraversalManager: ILinkTraversalManager,
    private readonly dataFactory: ComunicaDataFactory,
    private readonly applyKnownSourceClaims = true,
  ) {
    this.referenceValue = innerSource.referenceValue;
  }

  public async getFilterFactor(context: IActionContext): Promise<number> {
    return this.innerSource.getFilterFactor(context);
  }

  public async getSelectorShape(context: IActionContext): Promise<FragmentSelectorShape> {
    return this.innerSource.getSelectorShape(context);
  }

  public queryBindings(
    operation: Algebra.Operation,
    context: IActionContext,
    options?: IQueryBindingsOptions,
  ): BindingsStream {
    const bindingsStream = this.claimedAnswers(operation, context, options);
    const patterns = QuerySourceExtractLinks.patterns(operation);
    if (patterns.length === 0) {
      return bindingsStream;
    }

    const trace = QuerySourceExtractLinks.TRACE ? this.startTrace(patterns, options) : undefined;
    const quads: RDF.Stream & PassThrough = new PassThrough({ objectMode: true });
    const output = new ClosingMappingIterator(bindingsStream, (bindings) => {
      trace?.row();
      for (const quad of this.matchedQuads(patterns, bindings)) {
        quads.write(quad);
      }
      return bindings;
    }, () => {
      trace?.end();
      quads.end();
    });
    output.copyProperties(bindingsStream, [ 'metadata', 'responded' ]);

    const controller = new AbortController();
    this.linkTraversalManager.addDereferencingDerivedResource(controller);
    ActorExtractLinks.allowSharedMetadataListeners(quads);
    this.mediatorExtractLinks.mediate({ url: this.url, metadata: quads, requestTime: 0, context })
      .then(async({ links }) => {
        if (!controller.signal.aborted) {
          await this.linkTraversalManager.addLinks({ url: this.url }, links);
        }
      })
      // Like the links of a document that fail to be extracted, these do not fail the query
      .catch(() => {})
      .finally(() => {
        // Completing work before traversal has started would make the manager end traversal
        if (this.linkTraversalManager.started) {
          this.linkTraversalManager.completeDereferencingDerivedResource(controller);
        } else {
          this.linkTraversalManager.removeDereferencingDerivedResource(controller);
        }
      });

    return output;
  }

  /**
   * The answers of the inner source to a pattern, without the solutions the composites delegated to this source
   * claim (KnownSourceClaims). The pattern is asked once the composites are known, without waiting for their answers;
   * if the accepted ones then do not uphold the claim, the solutions it left out are asked for as well. Any other
   * operation, or a pattern of a source without delegated composites, is asked as it is.
   */
  protected claimedAnswers(
    operation: Algebra.Operation,
    context: IActionContext,
    options?: IQueryBindingsOptions,
  ): BindingsStream {
    const claims = this.applyKnownSourceClaims && operation.type === Algebra.Types.PATTERN ?
      KnownSourceClaims.get(this.linkTraversalManager, this.url) :
      undefined;
    if (!claims) {
      return this.innerSource.queryBindings(operation, context, options);
    }
    const pattern = <Algebra.Pattern> operation;
    const algebraFactory = new AlgebraFactory(this.dataFactory);
    const trace = (event: Record<string, unknown>): void => {
      if (process.env.CLAIM_FILTER_TRACE === '1') {
        process.stderr.write(`[claim-filter] ${JSON.stringify({ source: this.url, predicate: pattern.predicate.value,
          bound: options?.joinBindings !== undefined, ...event })}\n`);
      }
    };
    const askedAt = Date.now();
    const answers = new TransformIterator<RDF.Bindings>(claims.planned.then((decide) => {
      const claim = decide(pattern);
      trace({ waitedMs: Date.now() - askedAt, claim: claim ?? null });
      if (!claim) {
        const inner = this.innerSource.queryBindings(operation, context, options);
        inner.getProperty('metadata', metadata => answers.setProperty('metadata', metadata));
        return inner;
      }
      const unclaimed = this.innerSource.queryBindings(
        unclaimedOperation(claim, pattern, algebraFactory, this.dataFactory),
        context,
        options,
      );
      unclaimed.getProperty('metadata', metadata => answers.setProperty('metadata', metadata));
      const complement = claims.confirmed.then((confirm) => {
        if (claimHolds(claim, confirm(pattern))) {
          return new ArrayIterator<RDF.Bindings>([], { autoStart: false });
        }
        trace({ complement: true, afterMs: Date.now() - askedAt, claim });
        // The join drops what the accepted composites do claim of these, as it does for any source
        return this.innerSource.queryBindings(
          unclaimedOperation(complementOf(claim), pattern, algebraFactory, this.dataFactory),
          context,
          options,
        );
      });
      return new UnionIterator<RDF.Bindings>([ unclaimed, complement ], { autoStart: false });
    }), { autoStart: false });
    return <BindingsStream> <unknown> answers;
  }

  public queryQuads(operation: Algebra.Operation, context: IActionContext): AsyncIterator<RDF.Quad> {
    return this.innerSource.queryQuads(operation, context);
  }

  public async queryBoolean(operation: Algebra.Ask, context: IActionContext): Promise<boolean> {
    return this.innerSource.queryBoolean(operation, context);
  }

  public async queryVoid(operation: Algebra.Operation, context: IActionContext): Promise<void> {
    return this.innerSource.queryVoid(operation, context);
  }

  public toString(): string {
    return `QuerySourceExtractLinks(${this.innerSource.toString()})`;
  }

  /**
   * Whether every answer of a known source is traced (KNOWN_SOURCE_TRACE=1): once it closes, one
   * `[known-trace] {json}` line on stderr with the source, its patterns, its rows, and when they arrived.
   */
  public static readonly TRACE = process.env.KNOWN_SOURCE_TRACE === '1';

  /**
   * The width, in ms, of the intervals the trace counts arriving rows in.
   */
  public static readonly TRACE_BUCKET_MS = 250;

  /**
   * Starts the trace of one answer: counts its rows per interval from the time it was asked.
   */
  protected startTrace(
    patterns: Algebra.Pattern[],
    options?: IQueryBindingsOptions,
  ): { row: () => void; end: () => void } {
    const sentAt = Date.now();
    const buckets: number[] = [];
    let rows = 0;
    let ended = false;
    return {
      row: () => {
        rows++;
        const bucket = Math.floor((Date.now() - sentAt) / QuerySourceExtractLinks.TRACE_BUCKET_MS);
        while (buckets.length <= bucket) {
          buckets.push(0);
        }
        buckets[bucket]++;
      },
      end: () => {
        if (ended) {
          return;
        }
        ended = true;
        process.stderr.write(`[known-trace] ${JSON.stringify({
          source: this.url,
          patterns: patterns.map(pattern => [ pattern.subject, pattern.predicate, pattern.object ]
            .map(term => term.termType === 'Variable' ? `?${term.value}` : `<${term.value}>`).join(' ')),
          bound: options?.joinBindings !== undefined,
          sentAt,
          endedAt: Date.now(),
          rows,
          bucketMs: QuerySourceExtractLinks.TRACE_BUCKET_MS,
          buckets,
        })}\n`);
      },
    };
  }

  /**
   * The triple patterns in an operation.
   */
  public static patterns(operation: Algebra.Operation): Algebra.Pattern[] {
    const patterns: Algebra.Pattern[] = [];
    algebraUtils.visitOperation(operation, {
      [Algebra.Types.PATTERN]: { visitor: (pattern) => {
        patterns.push(pattern);
      } },
    });
    return patterns;
  }

  /**
   * The triples a binding matched in the given patterns: those of which the binding binds every variable.
   */
  public matchedQuads(patterns: Algebra.Pattern[], bindings: RDF.Bindings): RDF.Quad[] {
    const quads: RDF.Quad[] = [];
    for (const pattern of patterns) {
      const subject = QuerySourceExtractLinks.bind(pattern.subject, bindings);
      const predicate = QuerySourceExtractLinks.bind(pattern.predicate, bindings);
      const object = QuerySourceExtractLinks.bind(pattern.object, bindings);
      const graph = QuerySourceExtractLinks.bind(pattern.graph, bindings) ?? this.dataFactory.defaultGraph();
      if (subject && predicate && object) {
        quads.push(this.dataFactory.quad(
          <RDF.Quad_Subject> subject,
          <RDF.Quad_Predicate> predicate,
          <RDF.Quad_Object> object,
          <RDF.Quad_Graph> graph,
        ));
      }
    }
    return quads;
  }

  private static bind(term: RDF.Term, bindings: RDF.Bindings): RDF.Term | undefined {
    return term.termType === 'Variable' ? bindings.get(term) : term;
  }
}
