import { ActionContextKey } from '@comunica/core';
import type {
  AnnotateSourcesType,
  LinkFilter,
  IAggregatedStore,
  ILinkTraversalManager,
  IDynamicFilter,
} from '@comunica/types-link-traversal';
import { IDerivedResource, IDerivedResourceUnidentified } from '@comunica/actor-extract-links-solid-derived-resources';
import { IDerivedResourcesContainer } from '@comunica/actor-context-preprocess-set-defaults-link-traversal';
import { Algebra } from '@comunica/utils-algebra';

/**
 * When adding entries to this file, also add a shortcut for them in the contextKeyShortcuts TSDoc comment in
 * ActorIniQueryBase in @comunica/actor-init-query if it makes sense to use this entry externally.
 * Also, add this shortcut to IQueryContextCommon in @comunica/types.
 */

export const KeysRdfResolveHypermediaLinks = {
  /**
   * Context entry for indicating the type of source annotation.
   */
  annotateSources: new ActionContextKey<AnnotateSourcesType>(
    '@comunica/bus-rdf-resolve-hypermedia-links:annotateSources',
  ),
  /**
   * Context entry containing the link filters applied on link queues within the context scope.
   * Setting this entry too high in the context hierarchy could result in too much being filtered out.
   */
  linkFilters: new ActionContextKey<LinkFilter[]>(
    '@comunica/bus-rdf-resolve-hypermedia-links:linkFilters',
  ),
  /**
   * Dynamic filter where links can dynamically be filtered based on entries added by other actors
   */
  dynamicFilter: new ActionContextKey<IDynamicFilter>(
    '@comunica/bus-rdf-resolve-hypermedia-links-queue:filterDynamic'
  ),
  /**
   * Context entry declaring the namespaces a query source given with a type, such as a SPARQL endpoint,
   * covers: a map from the source's url to the url prefixes of the documents whose data it serves.
   * Such a source is the only way its data is accessed, so links into its namespaces are not traversed.
   */
  sourceNamespaces: new ActionContextKey<Record<string, string[]>>(
    '@comunica/bus-rdf-resolve-hypermedia-links:sourceNamespaces',
  ),

};

export const KeysExtractLinksTree = {
  /**
   * A flag to indicate if relationships should strictly correspond to the current document's URL.
   * Default true.
   */
  strictTraversal:
    new ActionContextKey<boolean>('@comunica/actor-extract-links-tree:strictTraversal'),
};

export const KeysRdfJoin = {
  /**
   * If adaptive joining must not be done.
   */
  skipAdaptiveJoin: new ActionContextKey<boolean>('@comunica/bus-rdf-join:skipAdaptiveJoin'),
};

export const KeysQuerySourceIdentifyLinkTraversal = {
  /**
   * Aggregated store for a traversal link traversal source.
   */
  linkTraversalAggregatedStore: new ActionContextKey<IAggregatedStore>(
    '@comunica/bus-query-source-identify:linkTraversalAggregatedStore',
  ),
  /**
   * Manager for the link traversal.
   */
  linkTraversalManager: new ActionContextKey<ILinkTraversalManager>(
    '@comunica/bus-query-source-identify:linkTraversalManager',
  ),
};

export const KeysDerivedResourceIdentify = {
  derivedResourcesUnidentified: new ActionContextKey<IDerivedResourceUnidentified[]>(
    '@comunica/bus-derived-resource-identify:derivedResourcesUnidentified',
  ),
  /**
   * The derived resources each description document declares, with their filters, by the url of the
   * description. Filled once per query, so a description is fetched once however many documents
   * point at it, and can be fetched ahead of the document that points at it.
   */
  derivedResourceDescriptions: new ActionContextKey<Map<string, Promise<IDerivedResourceUnidentified[]>>>(
    '@comunica/bus-derived-resource-identify:derivedResourceDescriptions',
  ),
  //TODO: Rename this properly when things work
  derivedResourcesContainer: new ActionContextKey<IDerivedResourcesContainer>(
    '@comunica/bus-derived-resource-identify:derivedResourcesContainer',
  )
};

export const KeysDerivedResourceSelect = {
  patternToDerivedResource: new ActionContextKey<Map<Algebra.Pattern, IDerivedResource[]>>(
    '@comunica/bus-derived-resource-select:patternToDerivedResource',
  ),
  starPatternToDerivedResource: new ActionContextKey<Map<Algebra.Pattern[], IDerivedResource>>(
    '@comunica/bus-derived-resource-select:starPatternToDerivedResource',
  ),
  linearPatternToDerivedResource: new ActionContextKey<Map<Algebra.Pattern[], IDerivedResource>>(
    '@comunica/bus-derived-resource-select:linearPatternToDerivedResource',
  ),
}

/**
 * Context entries of known-endpoint delegation.
 */
export const KeysKnownSourceDelegation = {
  /**
   * The urls of the known sources to delegate composite blocks to, when not all of them: only these are
   * used (see delegateToKnownSources). Absent, every known source with one declared namespace is.
   */
  delegatedKnownSources: new ActionContextKey<string[]>(
    '@comunica/actor-extract-links-solid-derived-resources:delegatedKnownSources',
  ),
};
