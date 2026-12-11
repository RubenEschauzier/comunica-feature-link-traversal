import { isDomainDelimited, isWithinDomain } from '@comunica/actor-rdf-join-inner-multi-stems';
import type { ICompositeExecutionBlock } from '@comunica/bus-derived-resource-partition';
import { KeysRdfJoin } from '@comunica/context-entries';
import type { IActionContext } from '@comunica/types';
import { Algebra, algebraUtils } from '@comunica/utils-algebra';
import type { AlgebraFactory } from '@comunica/utils-algebra';
import type * as RDF from '@rdfjs/types';
import type { QuadTermName } from 'rdf-terms';
import { filterQuadTermNames } from 'rdf-terms';

/**
 * What an accepted composite claims of one pattern of the query: the quads of the pattern whose term at every one of
 * the positions is a blank node or lies within the domain. The join drops the base tuples such a quad gives, as the
 * composite answers every solution they take part in. Without positions, every quad of the pattern is claimed.
 */
export interface IPatternClaim {
  domain: string;
  positions: QuadTermName[];
  /**
   * Whether a request is to ask for the quads the claim covers instead of those it leaves out: the request that
   * makes up for a claim that turned out not to hold (see claimHolds).
   */
  complement?: boolean;
}

/**
 * Decides, for a pattern of the query, what the composites accepted over one container claim of it.
 */
export type ClaimDecider = (pattern: Algebra.Pattern) => IPatternClaim | undefined;

/**
 * Identifies a pattern by its terms, variable names included.
 */
export function patternTermsKey(pattern: Algebra.Pattern): string {
  return [ pattern.subject, pattern.predicate, pattern.object, pattern.graph ]
    .map(term => `${term.termType}:${term.value}`)
    .join('|');
}

/**
 * The patterns occurring in an operation, not those in property paths.
 */
export function operationPatterns(operation: Algebra.Operation): Algebra.Pattern[] {
  const patterns: Algebra.Pattern[] = [];
  algebraUtils.visitOperation(operation, {
    [Algebra.Types.PATTERN]: {
      preVisitor: () => ({ continue: false }),
      visitor: (pattern: Algebra.Pattern) => {
        patterns.push(pattern);
      },
    },
  });
  return patterns;
}

/**
 * What the accepted composite blocks over the container claim of a pattern of the query, or undefined if none of
 * them answers it wherever the query has it.
 *
 * Each accepted block answers on its own every solution of its operations whose anchors lie within the domain, so a
 * single block suffices for a claim: of those that do, the one claiming the most quads is taken, which is the one
 * with the fewest anchor positions in the pattern. A block claims nothing of the pattern if a variable anchor of it
 * does not occur in the pattern, or a constant anchor lies outside the domain. The star of an extended block is such
 * a block of its own (see ExtendedBlockSplit), so the star's patterns are claimed on the star's anchor, without the
 * hubs of the extended block.
 *
 * The quads left out are left out for every join reading the pattern, so each join the pattern occurs in, such as
 * every branch of a union, needs the block answering it there.
 *
 * With perBlock false, as before the claim filter, every accepted block holding the pattern has to claim it, and a
 * quad is claimed when it lies within the domain at the anchor positions of all of them.
 */
export function patternClaim(
  acceptedBlocks: ICompositeExecutionBlock[],
  pattern: Algebra.Pattern,
  container: string,
  queryPatterns: Algebra.Pattern[],
  context: IActionContext,
  perBlock = true,
): IPatternClaim | undefined {
  const key = patternTermsKey(pattern);
  const blocks = acceptedBlocks.filter(block => block.resource.baseUrl === container &&
    block.operations.some(operation => operationPatterns(operation).some(inner => patternTermsKey(inner) === key)));
  const controller = context.get(KeysRdfJoin.adaptiveJoinController);
  if (blocks.length === 0 || queryPatterns.length === 0 || !controller) {
    return undefined;
  }

  const isPattern = (operation: Algebra.Operation): boolean => operation.type === Algebra.Types.PATTERN &&
    patternTermsKey(<Algebra.Pattern> operation) === key;
  const occurrences = queryPatterns.filter(isPattern).length;
  const components = controller.getComponents();
  const answersEverywhere = (block: ICompositeExecutionBlock): boolean => components
    .filter(component => component.canCoverOperations(block.operations))
    .reduce((count, component) => count + component.operations.filter(isPattern).length, 0) >= occurrences;

  const domainIsDelimited = isDomainDelimited(container);
  if (!perBlock) {
    const all = new Set<QuadTermName>();
    for (const block of blocks) {
      const positions = anchorPositions(block, pattern, container, domainIsDelimited);
      if (!positions) {
        return undefined;
      }
      positions.forEach(position => all.add(position));
    }
    return components
      .filter(component => blocks.some(block => component.canCoverOperations(block.operations)))
      .reduce((count, component) => count + component.operations.filter(isPattern).length, 0) >= occurrences ?
      { domain: container, positions: [ ...all ]} :
      undefined;
  }
  let best: QuadTermName[] | undefined;
  for (const block of blocks) {
    const positions = anchorPositions(block, pattern, container, domainIsDelimited);
    if (positions && (!best || positions.length < best.length) && answersEverywhere(block)) {
      best = positions;
    }
  }
  return best ? { domain: container, positions: best } : undefined;
}

/**
 * The blocks that claim, among those sent: an extended block is taken on as two blocks, itself and the star it was
 * extended from (see ExtendedBlockSplit), and the star's patterns are claimed on the star's own anchors.
 */
export function claimingBlocks(blocks: ICompositeExecutionBlock[]): ICompositeExecutionBlock[] {
  return blocks.flatMap(block => block.core ?
    [ block, { type: 'composite', operations: block.core.operations, resource: block.resource,
      anchorTerms: block.core.anchorTerms }] :
    [ block ]);
}

/**
 * The positions of the pattern holding the variable anchors of a block, or undefined if the block claims nothing of
 * the pattern.
 */
function anchorPositions(
  block: ICompositeExecutionBlock,
  pattern: Algebra.Pattern,
  container: string,
  domainIsDelimited: boolean,
): QuadTermName[] | undefined {
  if (block.anchorTerms.length === 0) {
    return undefined;
  }
  const positions = new Set<QuadTermName>();
  for (const anchor of block.anchorTerms) {
    if (anchor.termType === 'Variable') {
      // A variable repeated in the pattern binds the same term at each of its positions
      const [ position ] = filterQuadTermNames(pattern, term => term.equals(anchor));
      if (!position) {
        return undefined;
      }
      positions.add(position);
    } else if (anchor.termType !== 'NamedNode' || !isWithinDomain(anchor.value, container, domainIsDelimited)) {
      // The join only filters for a block whose constant anchors are within the domain
      return undefined;
    }
  }
  return [ ...positions ];
}

/**
 * Whether a claim made before the composites were answered, on the blocks sent, holds once they are: every quad it
 * covers is covered by the claim of the blocks accepted as well. A claim with fewer positions covers more quads.
 * If it does not hold, the quads it covers are asked for after all (complement).
 */
export function claimHolds(planned: IPatternClaim, confirmed: IPatternClaim | undefined): boolean {
  return confirmed !== undefined && confirmed.domain === planned.domain &&
    confirmed.positions.every(position => planned.positions.includes(position));
}

/**
 * The claim asking for the quads it covers instead of those it leaves out.
 */
export function complementOf(claim: IPatternClaim): IPatternClaim {
  return { ...claim, complement: true };
}

/**
 * Whether a quad of the pattern is claimed.
 */
export function isClaimed(claim: IPatternClaim, quad: RDF.BaseQuad): boolean {
  const domainIsDelimited = isDomainDelimited(claim.domain);
  return claim.positions.every(position => quad[position].termType === 'BlankNode' ||
    isWithinDomain(quad[position].value, claim.domain, domainIsDelimited));
}

/**
 * A SPARQL expression true for the solutions whose quad the claim does not cover, which are all a server has to send
 * for the pattern once the claim holds, or, for a complement claim, true for those whose quad it covers. It tests each position as `isWithinDomain` does: the term starts with the
 * domain and, if the domain does not end in a delimiter, the term ends there or a `/`, `#` or `?` follows.
 * @param variableOf The SPARQL variable (with its `?`) the request binds the term at a position to.
 */
export function unclaimedSparqlExpression(claim: IPatternClaim, variableOf: (position: QuadTermName) => string): string {
  if (claim.positions.length === 0) {
    return claim.complement ? 'true' : 'false';
  }
  const domain = claim.domain;
  const literal = (value: string): string => `"${value.replaceAll(/["\\]/gu, char => `\\${char}`)}"`;
  const claimed = claim.positions.map((position) => {
    const term = `STR(${variableOf(position)})`;
    const within = isDomainDelimited(domain) ?
      `STRSTARTS(${term}, ${literal(domain)})` :
      `(${term} = ${literal(domain)} || ${[ '/', '#', '?' ]
        .map(delimiter => `STRSTARTS(${term}, ${literal(domain + delimiter)})`).join(' || ')})`;
    return `(isBlank(${variableOf(position)}) || ${within})`;
  });
  return claim.complement ? `(${claimed.join(' && ')})` : `!(${claimed.join(' && ')})`;
}

/**
 * The pattern with only the solutions the claim does not cover, or, for a complement claim, only those it covers, as
 * the operation to ask a server for.
 */
export function unclaimedOperation(
  claim: IPatternClaim,
  pattern: Algebra.Pattern,
  algebraFactory: AlgebraFactory,
  dataFactory: RDF.DataFactory,
): Algebra.Operation {
  if (claim.positions.length === 0) {
    return algebraFactory.createFilter(pattern, algebraFactory.createTermExpression(dataFactory.literal(
      claim.complement ? 'true' : 'false',
      dataFactory.namedNode('http://www.w3.org/2001/XMLSchema#boolean'),
    )));
  }
  const string = (value: string): Algebra.Expression => algebraFactory.createTermExpression(dataFactory.literal(value));
  const operator = (name: string, ...args: Algebra.Expression[]): Algebra.Expression =>
    algebraFactory.createOperatorExpression(name, args);
  const or = (args: Algebra.Expression[]): Algebra.Expression =>
    args.reduce((left, right) => operator('||', left, right));
  const claimed = claim.positions.map((position) => {
    const term = algebraFactory.createTermExpression(pattern[position]);
    const startsWith = (prefix: string): Algebra.Expression => operator('strstarts', operator('str', term), string(prefix));
    const within = isDomainDelimited(claim.domain) ?
      startsWith(claim.domain) :
      or([
        operator('=', operator('str', term), string(claim.domain)),
        ...[ '/', '#', '?' ].map(delimiter => startsWith(claim.domain + delimiter)),
      ]);
    return operator('||', operator('isblank', term), within);
  });
  const covered = claimed.reduce((left, right) => operator('&&', left, right));
  return algebraFactory.createFilter(pattern, claim.complement ? covered : operator('!', covered));
}

/**
 * The claims of the composites delegated to a known source. A pattern is asked at once without what the composites
 * sent claim (planned), in the expectation that the source accepts them; once they have been answered, the quads of
 * a claim the accepted ones do not uphold (confirmed, see claimHolds) are asked for as well.
 */
export interface IKnownSourceClaims {
  planned: Promise<ClaimDecider>;
  confirmed: Promise<ClaimDecider>;
}

/**
 * The claims of the composites delegated to known sources, per query, so that a known source asks only for what they
 * leave unclaimed.
 */
export class KnownSourceClaims {
  private static readonly byQuery = new WeakMap<object, Map<string, IKnownSourceClaims>>();

  /**
   * Registers the claims of a known source in a query, keyed by any object that identifies the query.
   */
  public static register(query: object, url: string, claims: IKnownSourceClaims): void {
    let sources = KnownSourceClaims.byQuery.get(query);
    if (!sources) {
      sources = new Map();
      KnownSourceClaims.byQuery.set(query, sources);
    }
    sources.set(url, claims);
  }

  /**
   * The claims of a known source in a query, or undefined if none were registered for it.
   */
  public static get(query: object, url: string): IKnownSourceClaims | undefined {
    return KnownSourceClaims.byQuery.get(query)?.get(url);
  }
}
