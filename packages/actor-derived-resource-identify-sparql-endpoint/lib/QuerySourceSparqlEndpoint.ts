import type { IPatternClaim } from '@comunica/bus-derived-resource-execute';
import { unclaimedSparqlExpression } from '@comunica/bus-derived-resource-execute';
import type { IBatchQuerySource } from '@comunica/bus-derived-resource-identify';
import { KeysInitQuery } from '@comunica/context-entries';
import type {
  BindingsStream,
  ComunicaDataFactory,
  FragmentSelectorShape,
  IActionContext,
  IQueryBindingsOptions,
  IQuerySource,
} from '@comunica/types';
import type { AlgebraFactory } from '@comunica/utils-algebra';
import { Algebra, isKnownOperation } from '@comunica/utils-algebra';
import type * as RDF from '@rdfjs/types';
import type { AsyncIterator } from 'asynciterator';
import { UnionIterator } from 'asynciterator';

const XSD_STRING = 'http://www.w3.org/2001/XMLSchema#string';

/**
 * A SPARQL endpoint, as a source for the parts of the query the derived resource pipeline hands it.
 *
 * Comunica's SPARQL source is made to be the source of the whole query, and where the query was
 * written in SPARQL it sends the query string as written rather than the operation it is asked for.
 * Here it is only ever asked for a part of the query, so the query string is kept from it.
 *
 * Every other request is passed on as is, except that a pattern, or a bgp, asked for as quads is
 * asked as the CONSTRUCT returning them: the execute actors ask derived resources for the quads of a
 * pattern to add to the aggregated store, while an endpoint only returns quads for a CONSTRUCT.
 *
 * Several patterns asked for at once go out as one CONSTRUCT over the UNION of the patterns (see
 * `unionConstructQuery`), rather than one request each.
 */
export class QuerySourceSparqlEndpoint implements IBatchQuerySource {
  public constructor(
    public readonly referenceValue: string,
    protected readonly source: IQuerySource,
    protected readonly algebraFactory: AlgebraFactory,
    protected readonly dataFactory: ComunicaDataFactory,
    public readonly maxBatchSize: number,
  ) {}

  public getSelectorShape(context: IActionContext): Promise<FragmentSelectorShape> {
    return this.source.getSelectorShape(context);
  }

  public getFilterFactor(context: IActionContext): Promise<number> {
    return this.source.getFilterFactor(context);
  }

  public queryBindings(
    operation: Algebra.Operation,
    context: IActionContext,
    options?: IQueryBindingsOptions,
  ): BindingsStream {
    return this.source.queryBindings(operation, this.forPartOfQuery(context), options);
  }

  public queryQuads(operation: Algebra.Operation, context: IActionContext): AsyncIterator<RDF.Quad> {
    const patterns = this.defaultGraphPatterns(operation);
    if (!patterns) {
      return this.source.queryQuads(operation, this.forPartOfQuery(context));
    }
    // The CONSTRUCT of patterns is written here rather than by the query serializer: the same few
    // patterns go to every endpoint found, and serializing each of those requests anew took a good part
    // of the engine's time on FedShop (q12: 13% of the busy time, against 4% for traversal alone)
    const query = QuerySourceSparqlEndpoint.constructQuery(patterns);
    return this.source.queryQuads(
      this.algebraFactory.createConstruct(this.algebraFactory.createBgp(patterns), patterns),
      query === undefined ? this.forPartOfQuery(context) : context.set(KeysInitQuery.queryString, query),
    );
  }

  public queryQuadsBatch(
    patterns: Algebra.Pattern[],
    context: IActionContext,
    claims?: (IPatternClaim | undefined)[],
  ): AsyncIterator<RDF.Quad> {
    if (patterns.length === 1 && !claims?.[0]) {
      return this.queryQuads(patterns[0], context);
    }
    const inDefaultGraph = patterns.map(pattern => this.inDefaultGraph(pattern));
    const query = QuerySourceSparqlEndpoint.unionConstructQuery(inDefaultGraph, claims);
    if (query === undefined) {
      // A pattern this does not write is rare enough to ask each pattern on its own
      return new UnionIterator(patterns.map(pattern => this.queryQuads(pattern, context)), { autoStart: false });
    }
    const union = this.algebraFactory
      .createUnion(inDefaultGraph.map(pattern => this.algebraFactory.createBgp([ pattern ])));
    return this.source.queryQuads(
      this.algebraFactory.createConstruct(union, inDefaultGraph),
      context.set(KeysInitQuery.queryString, query),
    );
  }

  public queryBoolean(operation: Algebra.Ask, context: IActionContext): Promise<boolean> {
    return this.source.queryBoolean(operation, this.forPartOfQuery(context));
  }

  public queryVoid(operation: Algebra.Operation, context: IActionContext): Promise<void> {
    return this.source.queryVoid(operation, this.forPartOfQuery(context));
  }

  public toString(): string {
    return `QuerySourceSparqlEndpoint(${this.referenceValue})`;
  }

  /**
   * The context without the query string, so that the operation asked for is sent rather than the
   * whole query.
   */
  protected forPartOfQuery(context: IActionContext): IActionContext {
    return context.delete(KeysInitQuery.queryString);
  }

  /**
   * `CONSTRUCT { patterns } WHERE { patterns }` as a string, or undefined for a pattern this does not
   * write: one in a named graph, or with a term other than an IRI, a literal or a variable. Variables
   * are renamed, which a CONSTRUCT does not show in its answer, as Comunica's names need not be valid
   * SPARQL names.
   */
  public static constructQuery(patterns: Algebra.Pattern[]): string | undefined {
    if (patterns.length === 0) {
      return undefined;
    }
    const names = new Map<string, string>();
    const triples = patterns.map(pattern => QuerySourceSparqlEndpoint.tripleString(pattern, names, 'v'));
    if (triples.includes(undefined)) {
      return undefined;
    }
    const body = triples.join(' ');
    return `CONSTRUCT { ${body} } WHERE { ${body} }`;
  }

  /**
   * `CONSTRUCT { p0 . p1 . ... } WHERE { { p0 } UNION { p1 } UNION ... }` as a string, which returns
   * the quads of each of the patterns in one request, or undefined as for `constructQuery`.
   *
   * Each pattern gets variables of its own (`?b0v0`, `?b1v0`, ...), which act as the marker of its
   * branch: a row of a branch only binds the variables of that branch, so it only fills in the
   * pattern's own triple of the template, as a triple with an unbound variable is left out. With
   * shared names, a row of `?s ex:p ?o` would also fill in `?s ex:q ?o`.
   *
   * A pattern with a claim gets a FILTER in its branch that leaves out the quads the claim covers.
   */
  public static unionConstructQuery(
    patterns: Algebra.Pattern[],
    claims?: (IPatternClaim | undefined)[],
  ): string | undefined {
    if (patterns.length === 0) {
      return undefined;
    }
    const branches: string[] = [];
    const triples: string[] = [];
    for (const [ index, pattern ] of patterns.entries()) {
      const names = new Map<string, string>();
      const prefix = `b${index}v`;
      const triple = QuerySourceSparqlEndpoint.tripleString(pattern, names, prefix);
      if (triple === undefined) {
        return undefined;
      }
      triples.push(triple);
      const claim = claims?.[index];
      const filter = claim === undefined ? '' : ` FILTER(${unclaimedSparqlExpression(claim, position =>
        QuerySourceSparqlEndpoint.termString(pattern[position], names, prefix)!)})`;
      branches.push(`{ ${triple}${filter} }`);
    }
    return `CONSTRUCT { ${triples.join(' ')} } WHERE { ${branches.join(' UNION ')} }`;
  }

  /**
   * A pattern as a SPARQL triple, its variables named `<prefix>0`, `<prefix>1`, ... in the order
   * `names` first sees them, or undefined for a pattern `constructQuery` does not write.
   */
  protected static tripleString(
    pattern: Algebra.Pattern,
    names: Map<string, string>,
    prefix: string,
  ): string | undefined {
    if (pattern.graph.termType !== 'DefaultGraph') {
      return undefined;
    }
    const terms = [ pattern.subject, pattern.predicate, pattern.object ]
      .map(term => QuerySourceSparqlEndpoint.termString(term, names, prefix));
    return terms.includes(undefined) ? undefined : `${terms.join(' ')} .`;
  }

  /**
   * Whether an IRI can be written between angle brackets as it is: without spaces, control characters
   * or any of the characters SPARQL does not allow there.
   */
  protected static isWritableIri(iri: string): boolean {
    for (const char of iri) {
      if (char.codePointAt(0)! <= 0x20 || '<>"{}|^`\\'.includes(char)) {
        return false;
      }
    }
    return true;
  }

  protected static termString(term: RDF.Term, names: Map<string, string>, prefix: string): string | undefined {
    switch (term.termType) {
      case 'NamedNode':
        return QuerySourceSparqlEndpoint.isWritableIri(term.value) ? `<${term.value}>` : undefined;
      case 'Variable': {
        let name = names.get(term.value);
        if (name === undefined) {
          name = `${prefix}${names.size}`;
          names.set(term.value, name);
        }
        return `?${name}`;
      }
      case 'Literal': {
        const direction = (<{ direction?: string }> term).direction;
        if ((direction !== undefined && direction !== '') ||
          !QuerySourceSparqlEndpoint.isWritableIri(term.datatype.value)) {
          return undefined;
        }
        const value = `"${term.value.replaceAll(/["\\\n\r]/gu, char =>
          ({ '"': '\\"', '\\': '\\\\', '\n': '\\n', '\r': '\\r' })[char]!)}"`;
        if (term.language) {
          return /^[a-z]+(?:-[\da-z]+)*$/iu.test(term.language) ? `${value}@${term.language}` : undefined;
        }
        return term.datatype.value === XSD_STRING ? value : `${value}^^<${term.datatype.value}>`;
      }
      default:
        return undefined;
    }
  }

  /**
   * The patterns of a pattern or bgp, which are asked for as the CONSTRUCT returning their quads, or
   * undefined for any other operation, which is passed on as it is.
   *
   * A pattern over any graph is asked over the default graph. The quads of a pod are read into the
   * aggregated store as they come, without regard to the graphs of the endpoint, and the default
   * graph is the one an endpoint serves the dataset it was linked from in. An endpoint shared by
   * several datasets, as a single triple store serving each of them on their own endpoint is, holds
   * the others in its named graphs, which a pattern over any graph would read as well.
   */
  protected defaultGraphPatterns(operation: Algebra.Operation): Algebra.Pattern[] | undefined {
    let patterns: Algebra.Pattern[];
    if (isKnownOperation(operation, Algebra.Types.PATTERN)) {
      patterns = [ operation ];
    } else if (isKnownOperation(operation, Algebra.Types.BGP)) {
      patterns = operation.patterns;
    } else {
      return undefined;
    }
    return patterns.map(pattern => this.inDefaultGraph(pattern));
  }

  /**
   * The pattern over the default graph if it is over any graph, as `defaultGraphPatterns` explains.
   */
  protected inDefaultGraph(pattern: Algebra.Pattern): Algebra.Pattern {
    return pattern.graph.termType === 'Variable' ?
      this.algebraFactory
        .createPattern(pattern.subject, pattern.predicate, pattern.object, this.dataFactory.defaultGraph()) :
      pattern;
  }
}
