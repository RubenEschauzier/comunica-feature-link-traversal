import { ActionContext, Bus } from '@comunica/core';
import type * as RDF from '@rdfjs/types';
import { DataFactory } from 'rdf-data-factory';
import { Readable } from 'readable-stream';
import { ActorDerivedResourceDiscoverDeclared, DERIVED_RESOURCES } from '../lib/ActorDerivedResourceDiscoverDeclared';
import '@comunica/utils-jest';

const DF = new DataFactory();
const POD = 'http://localhost:3000/pods/00000000000000000065/';

function stream(quads: RDF.Quad[]): RDF.Stream {
  return <any> Readable.from(quads);
}

describe('ActorDerivedResourceDiscoverDeclared', () => {
  let mediatorDereference: any;
  let actor: ActorDerivedResourceDiscoverDeclared;
  const context = new ActionContext();
  const resource = DF.blankNode('r');
  const declaration = [
    DF.quad(DF.namedNode(POD), DF.namedNode(`${DERIVED_RESOURCES}derivedResource`), resource),
    DF.quad(resource, DF.namedNode(`${DERIVED_RESOURCES}template`), DF.literal('derived/qpf')),
    DF.quad(resource, DF.namedNode(`${DERIVED_RESOURCES}selector`), DF.literal(`${POD}**`)),
  ];
  const description = (quads: RDF.Quad[]) => ({
    url: `${POD}.meta`,
    describedUrl: POD,
    kind: <const> 'description',
    metadata: stream(quads),
    context,
  });

  beforeEach(() => {
    mediatorDereference = {
      mediate: jest.fn(async() => ({ data: Readable.from([ Buffer.from('  ?s ?p ?o \n') ]) })),
    };
    actor = new ActorDerivedResourceDiscoverDeclared({
      name: 'actor',
      bus: new Bus({ name: 'bus' }),
      mediatorDereference,
    });
  });

  it('tests on descriptions only, as a container includes its description', async() => {
    await expect(actor.test(description([]))).resolves.toPassTestVoid();
    await expect(actor.test({ ...description([]), kind: 'document' })).resolves
      .toFailTest('actor only reads the derived resources declared in descriptions');
  });

  it('discovers a declaration whose filter is a literal, over the described container', async() => {
    const { discovered } = await actor.run(description([
      ...declaration,
      DF.quad(resource, DF.namedNode(`${DERIVED_RESOURCES}filter`), DF.literal(' qpf ')),
    ]));
    expect(discovered).toHaveLength(1);
    expect(discovered[0].scope).toBe(POD);
    await expect(discovered[0].resources).resolves
      .toEqual([{ baseUrl: POD, template: 'derived/qpf', selectors: [ `${POD}**` ], filter: 'qpf' }]);
    expect(mediatorDereference.mediate).not.toHaveBeenCalled();
  });

  it('reads declarations with configured predicates instead of the defaults', async() => {
    const EX = 'https://example.org/dr#';
    actor = new ActorDerivedResourceDiscoverDeclared({
      name: 'actor',
      bus: new Bus({ name: 'bus' }),
      mediatorDereference,
      derivedResourcePredicates: [ `${EX}derivedResource`, `${EX}interface` ],
      templatePredicate: `${EX}template`,
      selectorPredicate: `${EX}selector`,
      // Predicates need not share a namespace
      filterPredicate: 'http://www.w3.org/ns/shacl#shapesGraph',
    });
    const other = DF.blankNode('o');
    const custom = [
      DF.quad(DF.namedNode(POD), DF.namedNode(`${EX}derivedResource`), resource),
      DF.quad(DF.namedNode(POD), DF.namedNode(`${EX}interface`), other),
      ...[ resource, other ].flatMap((subject, i) => [
        DF.quad(subject, DF.namedNode(`${EX}template`), DF.literal(`derived/${i}`)),
        DF.quad(subject, DF.namedNode(`${EX}selector`), DF.literal(`${POD}**`)),
        DF.quad(subject, DF.namedNode('http://www.w3.org/ns/shacl#shapesGraph'), DF.literal('qpf')),
      ]),
    ];
    const { discovered } = await actor.run(description(custom));
    await expect(discovered[0].resources).resolves.toEqual([
      { baseUrl: POD, template: 'derived/0', selectors: [ `${POD}**` ], filter: 'qpf' },
      { baseUrl: POD, template: 'derived/1', selectors: [ `${POD}**` ], filter: 'qpf' },
    ]);

    // The default predicates are no longer read
    await expect(actor.run(description([
      ...declaration,
      DF.quad(resource, DF.namedNode(`${DERIVED_RESOURCES}filter`), DF.literal('qpf')),
    ]))).resolves.toEqual({ discovered: []});
  });

  it('discovers a declaration whose filter is a resource, which it fetches', async() => {
    const { discovered } = await actor.run(description([
      ...declaration,
      DF.quad(resource, DF.namedNode(`${DERIVED_RESOURCES}filter`), DF.namedNode(`${POD}filters/f`)),
    ]));
    await expect(discovered[0].resources).resolves.toEqual([{
      baseUrl: POD,
      template: 'derived/qpf',
      selectors: [ `${POD}**` ],
      filterUri: { url: `${POD}filters/f` },
      filter: '?s ?p ?o',
    }]);
    expect(mediatorDereference.mediate).toHaveBeenCalledWith(expect.objectContaining({ url: `${POD}filters/f` }));
  });

  it('discovers nothing for a declaration without a filter', async() => {
    await expect(actor.run(description(declaration))).resolves.toEqual({ discovered: []});
  });

  it('ignores predicates that only share a configured predicate as a prefix', async() => {
    const { discovered } = await actor.run(description([
      ...declaration,
      DF.quad(resource, DF.namedNode(`${DERIVED_RESOURCES}filterUri`), DF.literal('qpf')),
    ]));
    expect(discovered).toEqual([]);
  });

  it('warns about a declaration it skips for missing terms', async() => {
    const logWarn = jest.spyOn(<any> actor, 'logWarn').mockImplementation(() => {});
    await actor.run(description(declaration.slice(0, 2)));
    expect(logWarn).toHaveBeenCalledWith(
      context,
      `Skipping derived resource ${resource.value}, which has no filter, selector, in the description of ${POD}`,
    );
  });

  it('warns about a declaration with several templates or filters, and uses the first', () => {
    const logWarn = jest.spyOn(<any> actor, 'logWarn').mockImplementation(() => {});
    const resources = actor.readDeclarations([
      ...declaration,
      DF.quad(resource, DF.namedNode(`${DERIVED_RESOURCES}template`), DF.literal('derived/other')),
      DF.quad(resource, DF.namedNode(`${DERIVED_RESOURCES}filter`), DF.literal('a')),
      DF.quad(resource, DF.namedNode(`${DERIVED_RESOURCES}filter`), DF.literal('b')),
    ], POD, context);
    expect(resources).toEqual([{ baseUrl: POD, template: 'derived/qpf', selectors: [ `${POD}**` ], filter: 'a' }]);
    expect(logWarn).toHaveBeenCalledWith(
      context,
      `Derived resource ${resource.value} has 2 templates, using derived/qpf, in the description of ${POD}`,
    );
    expect(logWarn).toHaveBeenCalledWith(
      context,
      `Derived resource ${resource.value} has 2 filters, using a, in the description of ${POD}`,
    );
  });

  it('reads a declaration once when it is declared more than once', () => {
    const filter = DF.quad(resource, DF.namedNode(`${DERIVED_RESOURCES}filter`), DF.literal('qpf'));
    expect(actor.readDeclarations([ ...declaration, declaration[0], filter ], POD)).toHaveLength(1);
  });
});
