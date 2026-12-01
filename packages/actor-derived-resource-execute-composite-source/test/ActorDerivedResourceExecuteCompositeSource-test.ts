import { Bus } from '@comunica/core';
import { ActorDerivedResourceExecuteCompositeSource } from '../lib/ActorDerivedResourceExecuteCompositeSource';
import '@comunica/utils-jest';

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
});
