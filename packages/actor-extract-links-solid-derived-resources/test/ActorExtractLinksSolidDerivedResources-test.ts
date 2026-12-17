import { KeysInitQuery, KeysQuerySourceIdentify } from '@comunica/context-entries';
import { ActionContext } from '@comunica/core';
import { ActorExtractLinksSolidDerivedResources } from '../lib/ActorExtractLinksSolidDerivedResources';
import '@comunica/utils-jest';

describe('ActorExtractLinksSolidDerivedResources', () => {
  // Built without its constructor, as testing needs none of the mediators or the query engine
  const actor: ActorExtractLinksSolidDerivedResources = Object.assign(
    Object.create(ActorExtractLinksSolidDerivedResources.prototype),
    { name: 'actor' },
  );
  const action = (entries: Record<string, any>): any =>
    ({ url: 'http://example.org/', metadata: {}, requestTime: 0, context: new ActionContext(entries) });

  it('tests in the context of a traversal query', async() => {
    await expect(actor.test(action({
      [KeysInitQuery.query.name]: {},
      [KeysQuerySourceIdentify.traverse.name]: true,
    }))).resolves.toPassTestVoid();
  });

  it('does not test outside the context of a query', async() => {
    await expect(actor.test(action({ [KeysQuerySourceIdentify.traverse.name]: true }))).resolves
      .toFailTest('Actor actor can only work in the context of a query.');
  });

  it('does not test in a query that does not traverse', async() => {
    await expect(actor.test(action({ [KeysInitQuery.query.name]: {}}))).resolves
      .toFailTest('Actor actor can only work in the context of a traversal query.');
  });
});
