import { KeysInitQuery } from '@comunica/context-entries';
import { KeysRdfResolveHypermediaLinks } from '@comunica/context-entries-link-traversal';
import { ActionContext } from '@comunica/core';
import type { IActionContext } from '@comunica/types';
import {
  ActorExtractLinksSolidDerivedResources,
  KeysKnownSourceDelegation,
} from '../lib/ActorExtractLinksSolidDerivedResources';

const VENDOR = 'http://fedshop-proxy:34320/vendor0/sparql';
const VENDOR_NS = 'http://fedshop-proxy:3000/vendor0/';
const RATINGSITE = 'http://fedshop-proxy:34300/ratingsite0/sparql';
const RATINGSITE_NS = 'http://fedshop-proxy:3000/ratingsite0/';
const SPARQL_ENDPOINT = 'http://rdfs.org/ns/void#sparqlEndpoint';

describe('ActorExtractLinksSolidDerivedResources delegating to known sources', () => {
  let context: IActionContext;
  const resource = (url: string, namespace: string): any => ({
    baseUrl: namespace,
    template: url,
    selectors: [],
    filter: '',
    interfaceType: SPARQL_ENDPOINT,
  });

  beforeEach(() => {
    context = new ActionContext({
      [KeysInitQuery.querySourcesUnidentified.name]: [
        'http://fedshop-proxy:3000/taxonomy/ProductType142',
        { type: 'sparql', value: VENDOR },
        { type: 'sparql', value: RATINGSITE },
      ],
      [KeysRdfResolveHypermediaLinks.sourceNamespaces.name]: {
        [VENDOR]: [ VENDOR_NS ],
        [RATINGSITE]: [ RATINGSITE_NS ],
      },
    });
  });

  it('takes up every known SPARQL endpoint with one declared namespace, claiming that namespace', () => {
    expect(ActorExtractLinksSolidDerivedResources.knownSourceResources(context)).toEqual([
      resource(VENDOR, VENDOR_NS),
      resource(RATINGSITE, RATINGSITE_NS),
    ]);
  });

  it('takes up only the known sources named in delegatedKnownSources', () => {
    const only = context.set(KeysKnownSourceDelegation.delegatedKnownSources, [ RATINGSITE ]);
    expect(ActorExtractLinksSolidDerivedResources.knownSourceResources(only)).toEqual([
      resource(RATINGSITE, RATINGSITE_NS),
    ]);
  });

  it('leaves out known sources without exactly one namespace', () => {
    const declared = context.set(KeysRdfResolveHypermediaLinks.sourceNamespaces, {
      [VENDOR]: [ VENDOR_NS, 'http://fedshop-proxy:3000/vendor1/' ],
    });
    expect(ActorExtractLinksSolidDerivedResources.knownSourceResources(declared)).toEqual([]);
  });

  it('leaves out known sources of another type, and takes up a source given with a term value once', () => {
    const sources = context.set(KeysInitQuery.querySourcesUnidentified, <any[]> [
      { type: 'qpf', value: VENDOR },
      { type: 'sparql', value: { termType: 'NamedNode', value: RATINGSITE }},
      { type: 'sparql', value: RATINGSITE },
    ]);
    expect(ActorExtractLinksSolidDerivedResources.knownSourceResources(sources)).toEqual([
      resource(RATINGSITE, RATINGSITE_NS),
    ]);
  });

  it('takes up nothing without declared namespaces', () => {
    expect(ActorExtractLinksSolidDerivedResources
      .knownSourceResources(context.delete(KeysRdfResolveHypermediaLinks.sourceNamespaces))).toEqual([]);
  });
});
