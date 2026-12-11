import { QuerySourceSparqlEndpoint } from '../../actor-derived-resource-identify-sparql-endpoint/lib/QuerySourceSparqlEndpoint';
import { AlgebraFactory } from '@comunica/utils-algebra';
import { DataFactory } from 'rdf-data-factory';
import {
  claimHolds,
  claimingBlocks,
  complementOf,
  isClaimed,
  KnownSourceClaims,
  unclaimedOperation,
  unclaimedSparqlExpression,
} from '../lib/ClaimFilter';

const DF = new DataFactory();
const AF = new AlgebraFactory(DF);
const pattern = AF.createPattern(DF.variable('review'), DF.namedNode('http://ex.org/reviewFor'), DF.variable('product'));

describe('ClaimFilter', () => {
  it('claims quads whose anchors are blank or within the domain', () => {
    const claim = { domain: 'http://pod.org/a/', positions: <const> [ 'subject' ] };
    const quad = (subject: string) => DF.quad(DF.namedNode(subject), DF.namedNode('http://ex.org/p'), DF.literal('x'));
    expect(isClaimed({ ...claim, positions: [ 'subject' ]}, quad('http://pod.org/a/r1'))).toBe(true);
    expect(isClaimed({ ...claim, positions: [ 'subject' ]}, quad('http://pod.org/b/r1'))).toBe(false);
    expect(isClaimed({ ...claim, positions: [ 'subject' ]},
      DF.quad(DF.blankNode('b'), DF.namedNode('http://ex.org/p'), DF.literal('x')))).toBe(true);
  });

  it('writes a SPARQL expression keeping the unclaimed solutions', () => {
    expect(unclaimedSparqlExpression({ domain: 'http://pod.org/a/', positions: [ 'subject' ]}, () => '?s'))
      .toBe('!((isBlank(?s) || STRSTARTS(STR(?s), "http://pod.org/a/")))');
    expect(unclaimedSparqlExpression({ domain: 'http://pod.org/a', positions: [ 'subject' ]}, () => '?s'))
      .toBe('!((isBlank(?s) || (STR(?s) = "http://pod.org/a" || STRSTARTS(STR(?s), "http://pod.org/a/") || ' +
        'STRSTARTS(STR(?s), "http://pod.org/a#") || STRSTARTS(STR(?s), "http://pod.org/a?"))))');
    expect(unclaimedSparqlExpression({ domain: 'http://pod.org/a/', positions: []}, () => '?s')).toBe('false');
  });

  it('filters the claimed branches of a batch CONSTRUCT', () => {
    const other = AF.createPattern(DF.variable('x'), DF.namedNode('http://www.w3.org/2000/01/rdf-schema#seeAlso'),
      DF.variable('y'));
    expect(QuerySourceSparqlEndpoint.unionConstructQuery(
      [ pattern, other ],
      [{ domain: 'http://pod.org/a/', positions: [ 'subject' ]}, undefined ],
    )).toBe('CONSTRUCT { ?b0v0 <http://ex.org/reviewFor> ?b0v1 . ?b1v0 <http://www.w3.org/2000/01/rdf-schema#seeAlso> ' +
      '?b1v1 . } WHERE { { ?b0v0 <http://ex.org/reviewFor> ?b0v1 . FILTER(!((isBlank(?b0v0) || ' +
      'STRSTARTS(STR(?b0v0), "http://pod.org/a/")))) } UNION { ?b1v0 <http://www.w3.org/2000/01/rdf-schema#seeAlso> ' +
      '?b1v1 . } }');
  });

  it('builds the filtered operation for a known source', () => {
    const operation = unclaimedOperation({ domain: 'http://pod.org/a/', positions: [ 'subject' ]}, pattern, AF, DF);
    expect(operation).toMatchObject({ type: 'filter', input: pattern, expression: { operator: '!', args: [{
      operator: '||',
      args: [
        { operator: 'isblank', args: [{ term: DF.variable('review') }]},
        { operator: 'strstarts', args: [
          { operator: 'str', args: [{ term: DF.variable('review') }]},
          { term: DF.literal('http://pod.org/a/') },
        ]},
      ],
    }]}});
  });

  it('asks for the claimed solutions with a complement claim', () => {
    const claim = complementOf({ domain: 'http://pod.org/a/', positions: [ 'subject' ]});
    expect(unclaimedSparqlExpression(claim, () => '?s'))
      .toBe('((isBlank(?s) || STRSTARTS(STR(?s), "http://pod.org/a/")))');
    expect(unclaimedSparqlExpression({ ...claim, positions: []}, () => '?s')).toBe('true');
    expect(unclaimedOperation(claim, pattern, AF, DF)).toMatchObject({ type: 'filter', expression: { operator: '||' }});
  });

  it('holds a planned claim only if the confirmed one covers every quad of it', () => {
    const planned = { domain: 'http://pod.org/a/', positions: <('subject' | 'object')[]> [ 'subject', 'object' ]};
    expect(claimHolds(planned, planned)).toBe(true);
    expect(claimHolds(planned, { ...planned, positions: [ 'subject' ]})).toBe(true);
    expect(claimHolds({ ...planned, positions: [ 'subject' ]}, planned)).toBe(false);
    expect(claimHolds(planned, { ...planned, domain: 'http://pod.org/b/' })).toBe(false);
    expect(claimHolds(planned, undefined)).toBe(false);
  });

  it('takes on the star of an extended block as a block of its own', () => {
    const star = AF.createPattern(DF.variable('page'), DF.namedNode('http://ex.org/price'), DF.variable('price'));
    const resource: any = { baseUrl: 'http://pod.org/a/' };
    const extended: any = { type: 'composite', operations: [ star, pattern ], resource,
      anchorTerms: [ DF.variable('page'), DF.variable('review') ],
      core: { operations: [ star ], anchorTerms: [ DF.variable('page') ]}};
    expect(claimingBlocks([ extended ])).toEqual([ extended, { type: 'composite', operations: [ star ], resource,
      anchorTerms: [ DF.variable('page') ]}]);
  });

  it('keeps the claims of a known source per query', async() => {
    const query = {};
    const decide = { planned: Promise.resolve(() => undefined), confirmed: Promise.resolve(() => undefined) };
    KnownSourceClaims.register(query, 'http://e/sparql', decide);
    expect(KnownSourceClaims.get(query, 'http://e/sparql')).toBe(decide);
    expect(KnownSourceClaims.get({}, 'http://e/sparql')).toBeUndefined();
  });
});
