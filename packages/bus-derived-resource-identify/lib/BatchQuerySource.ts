import type { IActionContext, IQuerySource } from '@comunica/types';
import type { Algebra } from '@comunica/utils-algebra';
import type * as RDF from '@rdfjs/types';
import type { AsyncIterator } from 'asynciterator';

/**
 * A query source that answers several independent patterns in one request.
 */
export interface IBatchQuerySource extends IQuerySource {
  /**
   * The most patterns one request may hold.
   */
  maxBatchSize: number;
  /**
   * The quads matching each of the patterns, all in one stream. A quad matching several of the
   * patterns may occur once for each of them.
   * @param patterns The patterns to match.
   * @param context The action context.
   * @param claims Per pattern, what accepted composites claim of it: a source that can leaves the quads they claim
   * out of its answer (see ClaimFilter in bus-derived-resource-execute). Ignoring it only sends more than needed. A
   * complement claim asks for only the quads it claims, which a source has to honour.
   */
  queryQuadsBatch: (
    patterns: Algebra.Pattern[],
    context: IActionContext,
    claims?: ({ domain: string; positions: ('subject' | 'predicate' | 'object' | 'graph')[]; complement?: boolean } | undefined)[],
  ) => AsyncIterator<RDF.Quad>;
}

/**
 * Whether a query source can answer several patterns in one request.
 */
export function isBatchQuerySource(source: IQuerySource): source is IBatchQuerySource {
  return typeof (<Partial<IBatchQuerySource>> source).queryQuadsBatch === 'function' &&
    typeof (<Partial<IBatchQuerySource>> source).maxBatchSize === 'number';
}
