import { boundValueKey } from '@comunica/actor-rdf-join-inner-multi-stems';
import { ActionContext, Bus } from '@comunica/core';
import { BindingsFactory } from '@comunica/utils-bindings-factory';
import { ArrayIterator } from 'asynciterator';
import { DataFactory } from 'rdf-data-factory';
import { ActorDerivedResourceExecuteCompositeSource } from '../lib/ActorDerivedResourceExecuteCompositeSource';
import '@comunica/utils-jest';

const DF = new DataFactory();

describe('ActorDerivedResourceExecuteCompositeSource', () => {
  let bus: any;

  beforeEach(() => {
    bus = new Bus({ name: 'bus' });
    delete process.env.DERIVED_BOUND_COMPOSITES;
    delete process.env.DERIVED_BOUND_TRACE;
  });

  afterEach(() => {
    delete process.env.DERIVED_BOUND_COMPOSITES;
    delete process.env.DERIVED_BOUND_TRACE;
  });

  it('has bound composites off by default, with the rules on', () => {
    const actor = new ActorDerivedResourceExecuteCompositeSource({ name: 'actor', bus });
    expect(actor.boundComposites).toBe(false);
    expect(actor.boundCompositeTrace).toBe(false);
    expect(actor.boundCompositeBindTrickling).toBe(false);
    expect(actor.boundCompositeMaxKnownValues).toBe(500);
    expect(actor.boundCompositeBatchSize).toBe(500);
  });

  it('takes them from its parameters', () => {
    const actor = new ActorDerivedResourceExecuteCompositeSource({
      name: 'actor',
      bus,
      boundComposites: true,
      boundCompositeTrace: true,
      boundCompositeBindTrickling: true,
      boundCompositeMaxKnownValues: 100000,
      boundCompositeBatchSize: 100000,
    });
    expect(actor.boundComposites).toBe(true);
    expect(actor.boundCompositeTrace).toBe(true);
    expect(actor.boundCompositeBindTrickling).toBe(true);
    expect(actor.boundCompositeMaxKnownValues).toBe(100000);
    expect(actor.boundCompositeBatchSize).toBe(100000);
  });

  it.each([
    'DERIVED_BOUND_COMPOSITES',
    'DERIVED_BOUND_TRACE',
  ])('refuses the environment variable %s it replaced', (variable) => {
    process.env[variable] = '1';
    expect(() => new ActorDerivedResourceExecuteCompositeSource({ name: 'actor', bus }))
      .toThrow('set boundComposites and boundCompositeTrace on ActorDerivedResourceExecuteCompositeSource');
  });

  describe('sending a bound request', () => {
    const product = DF.variable('product');
    const ownProduct = DF.namedNode('http://shop/producer1/products#P1');
    const foreignProduct = DF.namedNode('http://shop/producer2/products#P2');
    let actor: any;
    let queryBindings: jest.Mock;
    let addCompositeSource: jest.Mock;

    function block(anchorTerms: any[]): any {
      return {
        operations: [],
        anchorTerms,
        resource: { baseUrl: 'http://shop/producer1/', querySource: { queryBindings }},
      };
    }

    function send(anchorTerms: any[], values: any[]): Promise<number> {
      const context = new ActionContext();
      return actor.sendBound(block(anchorTerms), product, values, { addCompositeSource }, context, {}, undefined);
    }

    function sentValues(): string[] {
      return queryBindings.mock.calls[0][2].joinBindings.bindings.toArray()
        .then((bindings: any[]) => bindings.map(binding => binding.get(product).value));
    }

    beforeEach(() => {
      actor = new ActorDerivedResourceExecuteCompositeSource({ name: 'actor', bus });
      jest.spyOn(actor, 'blockQuery').mockReturnValue({});
      queryBindings = jest.fn(() => new ArrayIterator([], { autoStart: false }));
      // The join reads the answer, which ends the request
      addCompositeSource = jest.fn((operations, stream) => {
        stream.toArray();
        return true;
      });
    });

    it('sends only the values of an anchor within the resource\'s domain', async() => {
      await expect(send([ product ], [ ownProduct, foreignProduct ])).resolves.toBe(0);
      await expect(sentValues()).resolves.toEqual([ ownProduct.value ]);
      expect(addCompositeSource.mock.calls[0][2].boundValues).toEqual([ ownProduct ]);
    });

    it('sends nothing when no value of an anchor is within the resource\'s domain', async() => {
      await expect(send([ product ], [ foreignProduct ])).resolves.toBe(0);
      expect(queryBindings).not.toHaveBeenCalled();
      expect(addCompositeSource).not.toHaveBeenCalled();
    });

    it('sends every value of a variable that is not an anchor', async() => {
      await send([ DF.variable('offer') ], [ ownProduct, foreignProduct ]);
      await expect(sentValues()).resolves.toEqual([ ownProduct.value, foreignProduct.value ]);
    });
  });

  describe('requesting a target whole', () => {
    const product = DF.variable('product');
    const offer = DF.variable('offer');
    const BF = new BindingsFactory(DF);
    const rows = [ 1, 2, 3 ].map(i => BF.bindings([
      [ product, DF.literal(`v${i}`) ],
      [ offer, DF.namedNode(`http://shop/producer1/offers#O${i}`) ],
    ]));
    let actor: any;
    let added: any[];
    let addCompositeSource: jest.Mock;

    function sendWhole(skip?: any): Promise<number> {
      const block = {
        operations: [],
        anchorTerms: [ offer ],
        resource: {
          baseUrl: 'http://shop/producer1/',
          querySource: { queryBindings: () => new ArrayIterator(rows, { autoStart: false }) },
        },
      };
      return actor.sendWhole(block, { addCompositeSource }, new ActionContext(), {}, undefined, skip);
    }

    beforeEach(() => {
      actor = new ActorDerivedResourceExecuteCompositeSource({ name: 'actor', bus });
      jest.spyOn(actor, 'blockQuery').mockReturnValue({});
      added = [];
      addCompositeSource = jest.fn((operations, stream, metadata) => {
        stream.toArray().then((bindings: any[]) => added.push({ bindings, metadata }));
        return true;
      });
    });

    it('gives the join every row when nothing was answered bound', async() => {
      await expect(sendWhole()).resolves.toBe(3);
      expect(added[0].bindings).toHaveLength(3);
      expect(added[0].metadata.boundValues).toBeUndefined();
    });

    it('leaves out the rows of values that bound requests answered already', async() => {
      const answered = new Set([ boundValueKey(DF.literal('v1')), boundValueKey(DF.literal('v3')) ]);
      await expect(sendWhole({ variable: product, answered })).resolves.toBe(1);
      expect(added[0].bindings.map((binding: any) => binding.get(product).value)).toEqual([ 'v2' ]);
      // The answer is a whole composite for the join: not tied to bound values
      expect(added[0].metadata.boundValues).toBeUndefined();
    });
  });
});
