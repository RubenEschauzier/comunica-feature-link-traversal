import { ActionContext, Bus } from '@comunica/core';
import { AlgebraFactory } from '@comunica/utils-algebra';
import { DataFactory } from 'rdf-data-factory';
import { ActorDerivedResourcePartitionStarFirst } from '../lib/ActorDerivedResourcePartitionStarFirst';
import '@comunica/utils-jest';

const DF = new DataFactory();
const AF = new AlgebraFactory(DF);
// The shape of a SPARQL endpoint: it answers any block
const WILDCARD = { type: 'operation', operation: { operationType: 'wildcard' }, joinBindings: true };

describe('ActorDerivedResourcePartitionStarFirst', () => {
  let bus: any;
  const s = DF.variable('s');
  const o = DF.variable('o');
  // A star on ?s, whose object ?o is the subject of a star of its own
  const sp = AF.createPattern(s, DF.namedNode('ex:p'), o);
  const sq = AF.createPattern(s, DF.namedNode('ex:q'), DF.variable('x'));
  const or = AF.createPattern(o, DF.namedNode('ex:r'), DF.variable('y'));
  const resource: any = { querySource: { getSelectorShape: jest.fn(async() => WILDCARD) }};
  const candidate = (operations: any[], anchor: any): any => ({
    operations,
    resource,
    kind: 'star',
    anchorTerms: [ anchor ],
    prunable: true,
    features: { patternCount: operations.length, constantCount: 0, coefficients: {}},
  });
  const mediatorDerivedResourcePropose: any = {
    mediate: jest.fn(async() => ({ candidateResources: [ candidate([ sp, sq ], s), candidate([ or ], o) ]})),
  };
  const action: any = {
    operation: AF.createBgp([ sp, sq, or ]),
    resources: [ resource ],
    context: new ActionContext(),
  };

  beforeEach(() => {
    bus = new Bus({ name: 'bus' });
    delete process.env.DERIVED_EXTEND_BLOCKS;
  });

  afterEach(() => {
    delete process.env.DERIVED_EXTEND_BLOCKS;
  });

  it('does not extend blocks by default', async() => {
    const actor = new ActorDerivedResourcePartitionStarFirst({ name: 'actor', bus, mediatorDerivedResourcePropose });
    expect(actor.extendBlocks).toBe(false);
    const { resourceExecutionBlocks } = await actor.run(action);
    expect(resourceExecutionBlocks.map((block: any) => block.operations)).toEqual([[ sp, sq ], [ or ]]);
  });

  it('extends a block with the star hanging off its object with extendBlocks', async() => {
    const actor = new ActorDerivedResourcePartitionStarFirst({
      name: 'actor',
      bus,
      mediatorDerivedResourcePropose,
      extendBlocks: true,
    });
    const { resourceExecutionBlocks } = await actor.run(action);
    expect(resourceExecutionBlocks.map((block: any) => block.operations)).toEqual([[ sp, sq, or ]]);
    expect((<any> resourceExecutionBlocks[0]).anchorTerms).toEqual([ s, o ]);
  });

  it('splits a block whose operations are linked only by a constant', async() => {
    const product = DF.namedNode('ex:product');
    const producer = AF.createPattern(product, DF.namedNode('ex:producer'), DF.variable('brand'));
    const listing = AF.createPattern(DF.variable('page'), DF.namedNode('ex:listingOf'), product);
    const review = AF.createPattern(DF.variable('review'), DF.namedNode('ex:reviewFor'), DF.variable('page'));
    const mediate = jest.fn(async({ operation }: any) => ({
      candidateResources: operation.type === 'bgp' && operation.patterns.length === 2 ?
          [ candidate(operation.patterns, product) ] :
          [ candidate([ producer, listing, review ], product) ],
    }));
    const actor = new ActorDerivedResourcePartitionStarFirst({
      name: 'actor',
      bus,
      mediatorDerivedResourcePropose: <any> { mediate },
    });
    const { resourceExecutionBlocks } = await actor.run({ ...action, operation: AF.createBgp([ producer, listing, review ]) });
    expect(resourceExecutionBlocks.map((block: any) => block.operations)).toEqual([[ listing, review ]]);
  });

  it('groups operations by shared variables', () => {
    const a = AF.createPattern(DF.variable('a'), DF.namedNode('ex:p'), DF.namedNode('ex:c'));
    const b = AF.createPattern(DF.namedNode('ex:c'), DF.namedNode('ex:p'), DF.variable('b'));
    const c = AF.createPattern(DF.variable('b'), DF.namedNode('ex:p'), DF.variable('a'));
    expect(ActorDerivedResourcePartitionStarFirst.variableComponents([ a, b ])).toEqual([[ a ], [ b ]]);
    expect(ActorDerivedResourcePartitionStarFirst.variableComponents([ a, b, c ])).toEqual([[ a, b, c ]]);
  });

  it('refuses the environment variable it replaced', () => {
    process.env.DERIVED_EXTEND_BLOCKS = '1';
    expect(() => new ActorDerivedResourcePartitionStarFirst({ name: 'actor', bus, mediatorDerivedResourcePropose }))
      .toThrow('set extendBlocks on ActorDerivedResourcePartitionStarFirst in the engine config');
  });
});
