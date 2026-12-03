import { isBatchQuerySource } from '@comunica/bus-derived-resource-identify';
import { KeysInitQuery } from '@comunica/context-entries';
import { ActionContext, Bus } from '@comunica/core';
import type { IActionContext, IQuerySource } from '@comunica/types';
import { Algebra, AlgebraFactory } from '@comunica/utils-algebra';
import { ArrayIterator } from 'asynciterator';
import { DataFactory } from 'rdf-data-factory';
import { ActorDerivedResourceIdentifySparqlEndpoint } from '../lib/ActorDerivedResourceIdentifySparqlEndpoint';
import { QuerySourceSparqlEndpoint } from '../lib/QuerySourceSparqlEndpoint';
import '@comunica/utils-jest';

// The identify bus imports this ESM-only package, which jest cannot load, for templates this
// actor does not use
jest.mock('@rdfjs/to-ntriples', () => ({ __esModule: true, default: () => '' }));

const DF = new DataFactory();
const AF = new AlgebraFactory(DF);
const VOID_SPARQL_ENDPOINT = 'http://rdfs.org/ns/void#sparqlEndpoint';
const POD = 'http://fedshop-proxy:3000/producer2/';
const ENDPOINT = 'http://fedshop-proxy:34343/producer2/sparql';
const WILDCARD = { type: 'operation', operation: { operationType: 'wildcard' }, joinBindings: true };

describe('ActorDerivedResourceIdentifySparqlEndpoint', () => {
  let bus: any;
  let source: IQuerySource;
  let mediatorQuerySourceIdentifyHypermedia: any;
  let actor: ActorDerivedResourceIdentifySparqlEndpoint;
  let context: IActionContext;

  const endpoint = {
    baseUrl: POD,
    template: ENDPOINT,
    selectors: [ `${POD}**` ],
    filter: '',
    interfaceType: VOID_SPARQL_ENDPOINT,
  };

  beforeEach(() => {
    bus = new Bus({ name: 'bus' });
    source = <any> {
      getSelectorShape: jest.fn(async() => WILDCARD),
      queryBindings: jest.fn(),
      queryQuads: jest.fn(),
    };
    mediatorQuerySourceIdentifyHypermedia = { mediate: jest.fn(async() => ({ source })) };
    actor = new ActorDerivedResourceIdentifySparqlEndpoint({
      name: 'actor',
      bus,
      mediatorQuerySourceIdentifyHypermedia,
      interfaceTypes: [ VOID_SPARQL_ENDPOINT ],
      maxBatchSize: 50,
    });
    context = new ActionContext({
      [KeysInitQuery.dataFactory.name]: DF,
      [KeysInitQuery.queryString.name]: 'SELECT * WHERE { ?s ?p ?o }',
    });
  });

  it('tests an interface linked as SPARQL endpoint', async() => {
    await expect(actor.test({ derivedResourceUnidentified: endpoint, context })).resolves.toPassTestVoid();
  });

  it('does not test a derived resource', async() => {
    await expect(actor.test({
      derivedResourceUnidentified: { baseUrl: POD, template: 'derived/qpf', selectors: [], filter: 'qpf' },
      context,
    })).resolves.toFailTest('actor can only identify interfaces linked as SPARQL endpoint');
  });

  it('does not test another kind of interface', async() => {
    await expect(actor.test({
      derivedResourceUnidentified: { ...endpoint, interfaceType: 'http://rdfs.org/ns/void#uriLookupEndpoint' },
      context,
    })).resolves.toFailTest('actor can only identify interfaces linked as SPARQL endpoint');
  });

  it('identifies the endpoint as the SPARQL source, with its shape', async() => {
    const { derivedResourceIdentified } = await actor.run({ derivedResourceUnidentified: endpoint, context });

    expect(mediatorQuerySourceIdentifyHypermedia.mediate).toHaveBeenCalledWith(expect.objectContaining({
      url: ENDPOINT,
      forceSourceType: 'sparql',
      context,
    }));
    expect(derivedResourceIdentified).toMatchObject({
      iri: ENDPOINT,
      baseUrl: POD,
      selectors: [ `${POD}**` ],
      interfaceType: VOID_SPARQL_ENDPOINT,
      derivedResourceSelectorShape: WILDCARD,
    });
    expect(derivedResourceIdentified.querySource).toBeInstanceOf(QuerySourceSparqlEndpoint);
    expect(isBatchQuerySource(derivedResourceIdentified.querySource)).toBe(true);
    expect((<QuerySourceSparqlEndpoint> derivedResourceIdentified.querySource).maxBatchSize).toBe(50);
  });

  describe('its source', () => {
    let querySource: QuerySourceSparqlEndpoint;

    beforeEach(() => {
      querySource = new QuerySourceSparqlEndpoint(ENDPOINT, source, AF, DF, 50);
    });

    it('sends the operation asked for rather than the query string', () => {
      const bgp = AF.createBgp([ AF.createPattern(DF.variable('s'), DF.namedNode('ex:p'), DF.variable('o')) ]);
      querySource.queryBindings(bgp, context);

      const [ operation, sentContext ] = (<jest.Mock> source.queryBindings).mock.calls[0];
      expect(operation).toBe(bgp);
      expect(sentContext.get(KeysInitQuery.queryString)).toBeUndefined();
    });

    it('asks for the quads of a pattern over any graph as a CONSTRUCT over the default graph', () => {
      querySource.queryQuads(
        AF.createPattern(DF.variable('s'), DF.namedNode('ex:p'), DF.variable('o'), DF.variable('g')),
        context,
      );

      const [ operation, sentContext ] = (<jest.Mock> source.queryQuads).mock.calls[0];
      const expected = AF.createPattern(DF.variable('s'), DF.namedNode('ex:p'), DF.variable('o'), DF.defaultGraph());
      expect(operation.type).toBe(Algebra.Types.CONSTRUCT);
      expect(operation.template).toHaveLength(1);
      expect(operation.template[0].equals(expected)).toBe(true);
      expect(operation.input.patterns[0].equals(expected)).toBe(true);
      expect(sentContext.get(KeysInitQuery.queryString))
        .toBe('CONSTRUCT { ?v0 <ex:p> ?v1 . } WHERE { ?v0 <ex:p> ?v1 . }');
    });

    it('writes the CONSTRUCT of a bgp itself, a variable keeping one name throughout', () => {
      querySource.queryQuads(AF.createBgp([
        AF.createPattern(DF.variable('s'), DF.namedNode('ex:p'), DF.variable('o')),
        AF.createPattern(DF.variable('o'), DF.namedNode('ex:q'), DF.variable('s')),
      ]), context);

      expect((<jest.Mock> source.queryQuads).mock.calls[0][1].get(KeysInitQuery.queryString)).toBe(
        'CONSTRUCT { ?v0 <ex:p> ?v1 . ?v1 <ex:q> ?v0 . } WHERE { ?v0 <ex:p> ?v1 . ?v1 <ex:q> ?v0 . }',
      );
    });

    it('writes literals with escapes, language tags and datatypes', () => {
      expect(QuerySourceSparqlEndpoint.constructQuery([
        AF.createPattern(DF.variable('s'), DF.namedNode('ex:p'), DF.literal('a "b"\\\nc\r')),
        AF.createPattern(DF.variable('s'), DF.namedNode('ex:p'), DF.literal('x', 'en-GB')),
        AF.createPattern(DF.variable('s'), DF.namedNode('ex:p'), DF.literal('1', DF.namedNode('http://www.w3.org/2001/XMLSchema#integer'))),
      ])).toBe('CONSTRUCT { ?v0 <ex:p> "a \\"b\\"\\\\\\nc\\r" . ?v0 <ex:p> "x"@en-GB . ' +
        '?v0 <ex:p> "1"^^<http://www.w3.org/2001/XMLSchema#integer> . } WHERE { ?v0 <ex:p> "a \\"b\\"\\\\\\nc\\r" . ' +
        '?v0 <ex:p> "x"@en-GB . ?v0 <ex:p> "1"^^<http://www.w3.org/2001/XMLSchema#integer> . }');
    });

    it('leaves to the serializer what it does not write itself', () => {
      const unwritable = [
        AF.createPattern(DF.blankNode('b'), DF.namedNode('ex:p'), DF.variable('o')),
        AF.createPattern(DF.variable('s'), DF.namedNode('ex:p'), DF.variable('o'), DF.namedNode('ex:g')),
        AF.createPattern(DF.variable('s'), DF.namedNode('ex:p q'), DF.variable('o')),
        AF.createPattern(DF.variable('s'), DF.namedNode('ex:p'), DF.literal('x', 'not a tag')),
      ];
      for (const pattern of unwritable) {
        expect(QuerySourceSparqlEndpoint.constructQuery([ pattern ])).toBeUndefined();
      }
      expect(QuerySourceSparqlEndpoint.constructQuery([])).toBeUndefined();

      querySource.queryQuads(unwritable[0], context);
      expect((<jest.Mock> source.queryQuads).mock.calls[0][0].type).toBe(Algebra.Types.CONSTRUCT);
      expect((<jest.Mock> source.queryQuads).mock.calls[0][1].get(KeysInitQuery.queryString)).toBeUndefined();
    });

    it('passes a CONSTRUCT on as it is, for the serializer', () => {
      const pattern = AF.createPattern(DF.variable('s'), DF.namedNode('ex:p'), DF.variable('o'));
      const construct = AF.createConstruct(AF.createBgp([ pattern ]), [ pattern ]);
      querySource.queryQuads(construct, context);

      expect((<jest.Mock> source.queryQuads).mock.calls[0][0]).toBe(construct);
      expect((<jest.Mock> source.queryQuads).mock.calls[0][1].get(KeysInitQuery.queryString)).toBeUndefined();
    });

    describe('asked for several patterns at once', () => {
      const p = AF.createPattern(DF.variable('s'), DF.namedNode('ex:p'), DF.variable('o'));
      const q = AF.createPattern(DF.variable('s'), DF.namedNode('ex:q'), DF.variable('o'), DF.variable('g'));

      it('sends one CONSTRUCT over their UNION, each branch with variables of its own', () => {
        querySource.queryQuadsBatch([ p, q ], context);

        expect(source.queryQuads).toHaveBeenCalledTimes(1);
        const [ operation, sentContext ] = (<jest.Mock> source.queryQuads).mock.calls[0];
        expect(operation.type).toBe(Algebra.Types.CONSTRUCT);
        expect(operation.input.type).toBe(Algebra.Types.UNION);
        // The pattern over any graph is asked over the default graph
        expect(operation.template[1].graph.termType).toBe('DefaultGraph');
        expect(sentContext.get(KeysInitQuery.queryString)).toBe(
          'CONSTRUCT { ?b0v0 <ex:p> ?b0v1 . ?b1v0 <ex:q> ?b1v1 . } ' +
          'WHERE { { ?b0v0 <ex:p> ?b0v1 . } UNION { ?b1v0 <ex:q> ?b1v1 . } }',
        );
      });

      it('sends a single pattern as it would on its own', () => {
        querySource.queryQuadsBatch([ p ], context);

        expect((<jest.Mock> source.queryQuads).mock.calls[0][1].get(KeysInitQuery.queryString))
          .toBe('CONSTRUCT { ?v0 <ex:p> ?v1 . } WHERE { ?v0 <ex:p> ?v1 . }');
      });

      it('asks each pattern on its own if one cannot be written', () => {
        const blank = AF.createPattern(DF.blankNode('b'), DF.namedNode('ex:p'), DF.variable('o'));
        (<jest.Mock> source.queryQuads).mockImplementation(() => new ArrayIterator([], { autoStart: false }));
        querySource.queryQuadsBatch([ p, blank ], context);

        expect(source.queryQuads).toHaveBeenCalledTimes(2);
        expect(QuerySourceSparqlEndpoint.unionConstructQuery([ p, blank ])).toBeUndefined();
        expect(QuerySourceSparqlEndpoint.unionConstructQuery([])).toBeUndefined();
      });
    });
  });
});
