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

  it('has bound composites and their trace off by default', () => {
    const actor = new ActorDerivedResourceExecuteCompositeSource({ name: 'actor', bus });
    expect(actor.boundComposites).toBe(false);
    expect(actor.boundCompositeTrace).toBe(false);
  });

  it('takes both from its parameters', () => {
    const actor = new ActorDerivedResourceExecuteCompositeSource({
      name: 'actor',
      bus,
      boundComposites: true,
      boundCompositeTrace: true,
    });
    expect(actor.boundComposites).toBe(true);
    expect(actor.boundCompositeTrace).toBe(true);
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
