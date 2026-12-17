import { ActorInitQueryBase, QueryEngineBase } from '@comunica/actor-init-query';
import { ActorExtractLinks, IActionExtractLinks, IActorExtractLinksOutput, IActorExtractLinksArgs, IExtractPattern } from '@comunica/bus-extract-links';
import { KeysInitQuery, KeysQueryOperation, KeysQuerySourceIdentify, KeysStatistics } from '@comunica/context-entries';
import { KeysKnownSourceDelegation, KeysQuerySourceIdentifyLinkTraversal, KeysRdfJoin, KeysRdfResolveHypermediaLinks } from '@comunica/context-entries-link-traversal';
import { TestResult, IActorTest, passTestVoid, failTest, IActorArgs, ActionContextKey } from '@comunica/core';
import { IActionContext, ILink, IQuerySource } from '@comunica/types';
import type * as RDF from '@rdfjs/types';
import { FragmentSelectorShape } from '@comunica/types';
import { MediatorDerivedResourceIdentify } from '@comunica/bus-derived-resource-identify';
import {
  claimingBlocks,
  CompositeCoordination,
  KnownSourceClaims,
  MediatorDerivedResourceExecute,
  operationPatterns,
  patternClaim,
} from '@comunica/bus-derived-resource-execute';
import type { ClaimDecider, IKnownSourceClaims } from '@comunica/bus-derived-resource-execute';
import { MediatorDerivedResourcePartition } from '@comunica/bus-derived-resource-partition';
import type { ICompositeExecutionBlock } from '@comunica/bus-derived-resource-partition';
import { Algebra } from '@comunica/utils-algebra';
import { DataFactory } from 'rdf-data-factory';
import type { IDiscoveredResources, MediatorDerivedResourceDiscover } from '@comunica/bus-derived-resource-discover';
import type { IDynamicFilter } from '@comunica/types-link-traversal';
import { Readable } from 'readable-stream';

/**
 * The resources used so far, per query. Several documents and descriptions can link the same
 * resource, and every time it is used it answers its part of the query again. Keyed by the
 * dynamic link filter, which lives exactly as long as the query. Kept outside of the actor, as the
 * components generator cannot read the type of a field holding it.
 */
const claimedResources = new WeakMap<IDynamicFilter, Set<string>>();

/**
 * The queries whose known sources have been delegated to already (see delegateToKnownSources), keyed like
 * claimedResources.
 */
const delegatedQueries = new WeakSet<IDynamicFilter>();

/**
 * The interface type a known SPARQL endpoint is used with, as a pod linking it would declare it.
 */
const SPARQL_ENDPOINT = 'http://rdfs.org/ns/void#sparqlEndpoint';


/**
 * A comunica Solid Derived Resources Extract Links Actor.
 *
 * Uses the resources with query capability a document links to, which are found on the
 * derived-resource-discover bus, and has them identified, partitioned and executed by the derived
 * resource actors.
 */
export class ActorExtractLinksSolidDerivedResources extends ActorExtractLinks {
  public readonly mediatorDerivedResourceDiscover: MediatorDerivedResourceDiscover;
  public readonly mediatorDerivedResourceIdentify: MediatorDerivedResourceIdentify;
  public readonly mediatorDerivedResourceExecute: MediatorDerivedResourceExecute;
  public readonly mediatorDerivedResourcePartition: MediatorDerivedResourcePartition;
  public readonly holdLinks: boolean;
  public readonly delegateToKnownSources: boolean;
  public readonly claimKnownSources: boolean;
  public readonly queryEngine: QueryEngineBase;

  public constructor(args: IActorExtractLinksSolidDerivedResourcesArgs) {
    super(args);
    this.mediatorDerivedResourceDiscover = args.mediatorDerivedResourceDiscover;
    this.mediatorDerivedResourceIdentify = args.mediatorDerivedResourceIdentify;
    this.mediatorDerivedResourceExecute = args.mediatorDerivedResourceExecute;
    this.mediatorDerivedResourcePartition = args.mediatorDerivedResourcePartition;
    this.holdLinks = args.holdLinks;
    this.delegateToKnownSources = args.delegateToKnownSources ?? false;
    this.claimKnownSources = args.claimKnownSources ?? false;

    this.queryEngine = new QueryEngineBase(args.actorInitQuery);
  }

  public async test(action: IActionExtractLinks): Promise<TestResult<IActorTest>> {
    if (!action.context.get(KeysInitQuery.query)) {
      return failTest(`Actor ${this.name} can only work in the context of a query.`);
    }
    if (!action.context.get(KeysQuerySourceIdentify.traverse)) {
      return failTest(`Actor ${this.name} can only work in the context of a traversal query.`);
    }
    return passTestVoid();
  }

  public async run(action: IActionExtractLinks): Promise<IActorExtractLinksOutput> {    
    let context = action.context;
    const dynamicLinkFilter = context.getSafe(KeysRdfResolveHypermediaLinks.dynamicFilter);

    // The known sources are there from the start, so they are dereferenced at the
    // first links of the query, which the answers of the known sources themselves can be
    if (this.delegateToKnownSources && !delegatedQueries.has(dynamicLinkFilter)) {
      delegatedQueries.add(dynamicLinkFilter);
      this.delegateKnownSources(context);
    }
    
    if (this.isInterface(context, action.url)) {
      return { links: [] };
    }

    // Find the resources the document links to.
    const { discovered } = await this.mediatorDerivedResourceDiscover.mediate({
      url: action.url,
      metadata: this.forwardMetadata(action.metadata),
      describedUrl: action.url,
      kind: 'document',
      context,
    });
    
    if (discovered.length === 0) {
      return { links: [] }
    }

    // The links extracted from this actor are returned async (if a manager exists),
    // to prevent the relatively large amount of work done in this actor to stall traversal.
    const manager = context.get(KeysQuerySourceIdentifyLinkTraversal.linkTraversalManager);
    if (!manager) {
      return { links: await this.executeDerivedResources(action, discovered, () => {}) };
    }

    // The links just returned can lead into the stores these resources cover, but which documents they
    // cover is only known once the resources are executed. Hold back these links untill the resource
    // answers
    const releases = this.holdLinks ?
      discovered.map(({ scope }) => dynamicLinkFilter.hold(scope)) : [];
    const release = (): void => releases.forEach(releaseHold => releaseHold());

    const controller = new AbortController();

    // Ensures traversal won't end when only derived resources are dereferencing
    manager.addDereferencingDerivedResource(controller);
    this.executeDerivedResources(action, discovered, release)
      .then(async(links) => {
        // Here discovered links are added back to the manager
        if (!controller.signal.aborted) {
          await manager.addLinks({ url: action.url }, links);
        }
      })
      // A failing derived resource did not fail the query while the mediator filtered its errors,
      // and must not now that it runs outside of it
      .catch(() => {})
      .finally(() => {
        release();
        manager.completeDereferencingDerivedResource(controller);
      });

    return { links: [] };
  }

  /**
   * Identifies, partitions and executes the derived resources, returning the links they lead to.
   * @param action The extract links action.
   * @param discovered The resources the document links to, as discovered.
   * @param releaseHeldLinks Releases the links held back until it is known what is covered.
   */
  protected async executeDerivedResources(
    action: IActionExtractLinks,
    discovered: IDiscoveredResources[],
    releaseHeldLinks: () => void,
  ): Promise<ILink[]> {
    const context = action.context;
    const dynamicLinkFilter = context.getSafe(KeysRdfResolveHypermediaLinks.dynamicFilter);

    // Wait for discovery (dereferencing mostly) of derived resources to finish
    const found = await Promise.all(discovered.map(({ resources }) => resources.catch(() => [])));

    // Several documents and descriptions can link the same resource, such as the SPARQL endpoint of
    // the pod, which is used once
    const derivedResourcesUnidentified = this.claimResources(context, found.flat());
    if (derivedResourcesUnidentified.length === 0) {
      releaseHeldLinks();
      return [];
    }

    // Ensures found derived resources are not dereferenced again
    for (const resource of derivedResourcesUnidentified) {
      if (resource.filterUri) {
        dynamicLinkFilter.addExact(resource.filterUri.url);
      }
    }

    // Identify the type of derived resource
    const derivedResourcesIdentifyOutputs = await Promise.all(
      derivedResourcesUnidentified.map(resource =>
        this.mediatorDerivedResourceIdentify.mediate({
          derivedResourceUnidentified: resource,
          context,
        })
          .catch((err) => {
            return null;
          })
      )
    );

    const derivedResourcesIdentified = derivedResourcesIdentifyOutputs
      .filter(result => result !== null)
      .map(output => output!.derivedResourceIdentified);

    // A composite answers over the union of the documents it aggregates, so it can only join over them
    // if its server gives every blank node one label throughout them, in the documents as well as in
    // the answers. Publishing a composite thus implies that, and the blank nodes read from its
    // container are given one identity per label from here on. Done before anything is executed, so
    // the answers of the resources already share the blank nodes of the documents read so far.
    // An interface implies no such thing: a SPARQL endpoint labels blank nodes on its own terms
    const store = context.get(KeysQuerySourceIdentifyLinkTraversal.linkTraversalManager)?.getAggregatedStore();
    const scoped = derivedResourcesIdentified.filter(resource => !resource.interfaceType);
    for (const baseUrl of new Set(scoped.map(resource => resource.baseUrl))) {
      store?.addBlankNodeScope?.(baseUrl);
    }
    
    // Partition the query into composite blocks to be pushed down and executed
    const { resourceExecutionBlocks } = await this.mediatorDerivedResourcePartition.mediate(
      {
        operation: action.context.getSafe(KeysInitQuery.query),
        resources: derivedResourcesIdentified,
        documentUrl: action.url,
        context
      }
    );

    const compositeResponses = new CompositeCoordination();
    if (!resourceExecutionBlocks.some(block => block.type === 'composite')) {
      compositeResponses.close();
    }

    const { links } = await this.mediatorDerivedResourceExecute.mediate({
      executionBlocks: resourceExecutionBlocks,
      compositeResponses,
      context,
    });

    // The execute actors have now told the traversal filter what they cover, so 
    // links can be returned
    releaseHeldLinks();

    return links;
  }

  /**
   * Delegates composite blocks to the known sources (delegateToKnownSources), in the background: traversal does
   * not end before they have been executed.
   */
  protected delegateKnownSources(context: IActionContext): void {
    const resources = ActorExtractLinksSolidDerivedResources.knownSourceResources(context);
    if (resources.length === 0) {
      return;
    }
    const manager = context.get(KeysQuerySourceIdentifyLinkTraversal.linkTraversalManager);
    const controller = new AbortController();
    manager?.addDereferencingDerivedResource(controller);
    const none: ClaimDecider = () => undefined;
    Promise.allSettled(resources.map((resource) => {
      const delegated = this.delegateKnownSource(context, resource);
      if (this.claimKnownSources && manager) {
        // Registered before anything is awaited, so every pattern asked of the source knows of its claims. A
        // delegation failing before its composites are sent claims nothing; failing after, it upholds nothing
        KnownSourceClaims.register(manager, resource.template, {
          planned: delegated.planned.catch(() => none),
          confirmed: delegated.confirmed.catch(() => none),
        });
      }
      return delegated.confirmed;
    }))
      .finally(() => {
        // Completing work before traversal has started would make the manager end traversal
        if (manager?.started) {
          manager.completeDereferencingDerivedResource(controller);
        } else {
          manager?.removeDereferencingDerivedResource(controller);
        }
      });
  }

  /**
   * Identifies, partitions and executes one known source as a derived resource, with its composite blocks only.
   *
   * The query already asks a known source every triple pattern, so its triple pattern blocks are left out. The
   * known source is partitioned on its own, as a pod is: its blocks only need to be disjoint among themselves.
   */
  protected delegateKnownSource(context: IActionContext, resource: IDerivedResourceRaw): IKnownSourceClaims {
    const queryPatterns = operationPatterns(context.getSafe(KeysInitQuery.query));
    const decider = (blocks: ICompositeExecutionBlock[]): ClaimDecider =>
      pattern => patternClaim(blocks, pattern, resource.baseUrl, queryPatterns, context);
    const blocks = this.knownSourceBlocks(context, resource);
    // The source is expected to accept every composite sent to it, so a pattern need not wait for their answers
    const planned = blocks.then(compositeBlocks => decider(claimingBlocks(compositeBlocks)));
    const confirmed = blocks.then(async(compositeBlocks) => {
      if (compositeBlocks.length === 0) {
        return decider([]);
      }
      const compositeResponses = new CompositeCoordination();
      // The execute actors are done once every composite has been answered and the join has taken it on or not
      await this.mediatorDerivedResourceExecute.mediate({
        executionBlocks: compositeBlocks,
        compositeResponses,
        context,
      });
      return decider(compositeResponses.acceptedBlocks());
    });
    return { planned, confirmed };
  }

  /**
   * The composite blocks of a known source, identified and partitioned on its own.
   */
  protected async knownSourceBlocks(
    context: IActionContext,
    resource: IDerivedResourceRaw,
  ): Promise<ICompositeExecutionBlock[]> {
    const { derivedResourceIdentified } = await this.mediatorDerivedResourceIdentify.mediate({
      derivedResourceUnidentified: <IDerivedResourceUnidentified> { ...resource, filter: resource.filter ?? '' },
      context,
    });
    const { resourceExecutionBlocks } = await this.mediatorDerivedResourcePartition.mediate({
      operation: context.getSafe(KeysInitQuery.query),
      resources: [ derivedResourceIdentified ],
      context,
    });
    const compositeBlocks = resourceExecutionBlocks
      .filter((block): block is ICompositeExecutionBlock => block.type === 'composite');
    if (process.env.KNOWN_SOURCE_TRACE === '1') {
      process.stderr.write(`[known-delegation] ${JSON.stringify({
        source: resource.template,
        namespace: resource.baseUrl,
        at: Date.now(),
        blocks: compositeBlocks.map(block => block.operations.length),
      })}\n`);
    }
    return compositeBlocks;
  }

  /**
   * The known sources to delegate composite blocks to, as derived resources: every query source given as a SPARQL
   * endpoint with exactly one namespace declared for it (sourceNamespaces), which is its claim. Only those named
   * in delegatedKnownSources, when the context has it.
   *
   * A source with more than one namespace is left out: a composite resource answers for one domain, and asking it
   * once per namespace would send it every block as many times.
   */
  public static knownSourceResources(context: IActionContext): IDerivedResourceRaw[] {
    const sources: any[] = context.get(KeysInitQuery.querySourcesUnidentified) ?? [];
    const declared = context.get(KeysRdfResolveHypermediaLinks.sourceNamespaces) ?? {};
    const only = context.get(KeysKnownSourceDelegation.delegatedKnownSources);
    const resources: IDerivedResourceRaw[] = [];
    const seen = new Set<string>();
    for (const source of sources) {
      if (typeof source !== 'object' || source === null || source.type !== 'sparql') {
        continue;
      }
      const url = source.value?.value ?? source.value;
      const namespaces = typeof url === 'string' ? declared[url] : undefined;
      if (typeof url !== 'string' || seen.has(url) || namespaces?.length !== 1 ||
        (only !== undefined && !only.includes(url))) {
        continue;
      }
      seen.add(url);
      resources.push({
        baseUrl: namespaces[0],
        template: url,
        // Its documents are not traversed anyway (the known sources link queue wrapper)
        selectors: [],
        filter: '',
        interfaceType: SPARQL_ENDPOINT,
      });
    }
    return resources;
  }

  /**
   * Assigns discovered resources to a query to ensure future link extractions don't 
   * rediscover the same resource. 
   * 
   * If a resource is a known query source given by user it disregards it as it 
   * would lead to using a known endpoint a second time as derived resource.
   */
  protected claimResources<T extends IDerivedResourceRaw>(context: IActionContext, resources: T[]): T[] {
    const dynamicLinkFilter = context.getSafe(KeysRdfResolveHypermediaLinks.dynamicFilter);
    let claimed = claimedResources.get(dynamicLinkFilter);
    if (!claimed) {
      claimed = new Set();
      claimedResources.set(dynamicLinkFilter, claimed);
    }
    const unclaimed: T[] = [];
    for (const resource of resources) {
      const url = this.resourceUrl(resource);
      if (claimed.has(url)) {
        continue;
      }
      claimed.add(url);
      dynamicLinkFilter.addExact(url);
      if (this.isQuerySource(context, url)) {
        this.claimCovered(dynamicLinkFilter, resource.selectors);
      } else {
        unclaimed.push(resource);
      }
    }
    return unclaimed;
  }

  /**
   * Takes the documents selected by the selectors off the crawl.
   */
  protected claimCovered(dynamicLinkFilter: IDynamicFilter, selectors: string[]): void {
    for (const selector of selectors) {
      if (selector.includes('*') || selector.includes('?')) {
        dynamicLinkFilter.addGlob(selector);
      } else {
        dynamicLinkFilter.addExact(selector);
      }
    }
  }

  /**
   * Whether the url is that of an interface rather than of a document of a pod: a query source given
   * with a type, such as a SPARQL endpoint, or a resource used in this query. What links are read from
   * those is read from answers and descriptions of the interface, which link no derived resources and lie
   * in no container of a pod.
   */
  protected isInterface(context: IActionContext, url: string): boolean {
    const dynamicLinkFilter = context.getSafe(KeysRdfResolveHypermediaLinks.dynamicFilter);
    return Boolean(claimedResources.get(dynamicLinkFilter)?.has(url)) || this.isQuerySource(context, url);
  }

  /**
   * Whether the url is that of a query source given with a type, such as a SPARQL endpoint.
   *
   * Once the sources are identified, which is before traversal starts, only the identified ones are left
   * in the context, each known by the url it was given with.
   */
  protected isQuerySource(context: IActionContext, url: string): boolean {
    const identified = context.get(KeysQueryOperation.querySources) ?? [];
    if (identified.some(({ source }) => source.referenceValue === url)) {
      return true;
    }
    const sources: any[] = context.get(KeysInitQuery.querySourcesUnidentified) ?? [];
    return sources.some(source => typeof source === 'object' && source !== null &&
      source.type !== undefined && (source.value?.value ?? source.value) === url);
  }

  /**
   * The url a resource is found at, which is its template resolved against its base url.
   */
  protected resourceUrl(resource: IDerivedResourceRaw): string {
    try {
      return new URL(resource.template, resource.baseUrl).href;
    } catch {
      return resource.baseUrl + resource.template;
    }
  }

  /**
   * A stream of the quads of the metadata stream, for the discover actors to read.
   *
   * The metadata stream is shared by all extract links actors, and flows as soon as one of them reads
   * it. The discover actors attach to what they are given only once the mediator has awaited all of
   * their tests, and should one of those wait on the event loop, the stream has passed them by, ended
   * included, so the discovery would never end. They are thus given a stream of their own, attached to
   * now, that keeps what comes in until they read it.
   * @param metadata A metadata quad stream.
   */
  protected forwardMetadata(metadata: RDF.Stream): RDF.Stream {
    // The metadata stream is shared by all extract links actors, which exceeds the default
    // listener limit, so we raise it like the bus helpers do.
    ActorExtractLinks.allowSharedMetadataListeners(metadata);
    const forwarded = new Readable({ objectMode: true, read: () => {} });
    metadata.on('data', (quad: RDF.Quad) => forwarded.push(quad));
    metadata.on('end', () => forwarded.push(null));
    metadata.on('error', (error: Error) => forwarded.destroy(error));
    return <RDF.Stream> <unknown> forwarded;
  }

  /**
   * No extraction required
   * @param context 
   * @returns 
   */
  public getExtractPatternRepresentation(context: IActionContext): IExtractPattern[] {
    return []
  }
}


export interface IActorExtractLinksSolidDerivedResourcesArgs
  extends IActorExtractLinksArgs {
  /**
   * The discover mediator finding the resources a document links to.
   */
  mediatorDerivedResourceDiscover: MediatorDerivedResourceDiscover;
  /**
   * An init query actor that is used to query shapes.
   * @default {<urn:comunica:default:init/actors#query>}
   */
  actorInitQuery: ActorInitQueryBase;
  /**
   * The identify mediator for derived resources
   */
  mediatorDerivedResourceIdentify: MediatorDerivedResourceIdentify;
  /**
   * The execute mediator that runs the work the partition assigned to the derived resources
   */
  mediatorDerivedResourceExecute: MediatorDerivedResourceExecute;
  /**
   * The partition mediator that divides the query over the identified derived resources
   */
  mediatorDerivedResourcePartition: MediatorDerivedResourcePartition;
  /**
   * Whether links into a pod are held back while its derived resources are identified and executed.
   *
   * A resource that answers every pattern over the pod's documents takes those documents off the crawl
   * once it has been executed; holding keeps them from being crawled before then, which would fetch and
   * import the same data twice. Where no resource does that, as with composite resources only, nothing
   * is ever taken off the crawl and holding only delays it, so it can be disabled.
   * @default {true}
   */
  holdLinks: boolean;
  /**
   * Whether the known sources are delegated composite blocks as well: every query source given as a SPARQL
   * endpoint with one namespace declared for it (the context entry sourceNamespaces) is used as a composite
   * resource claiming that namespace, at the start of the query. The query still asks it every triple pattern;
   * the join drops the base tuples its composites answer, as it does for a pod's. The context entry
   * delegatedKnownSources restricts it to the endpoints it names.
   * @default {false}
   */
  delegateToKnownSources?: boolean;
  /**
   * Whether a known source delegated to (delegateToKnownSources) is asked a pattern without what its composites
   * claim (KnownSourceClaims). The pattern is asked as soon as the composites are known, in the expectation that the
   * source accepts them all; what a composite turns out not to uphold is asked for once they are answered. The composites then have to
   * supply the links these solutions held (claimFilter on the composite source actor).
   * @default {false}
   */
  claimKnownSources?: boolean;
}

export interface IDerivedResourceRaw {
  /**
   * The base URL where the derived resource is found
   */
  baseUrl: string;
  /**
   * Derived resource template name
   */
  template: string;
  /**
   * The strings representing what data is in the derived resource. This can be glob patterns, specific directories,
   * or files. For directories we represent it as glob pattern. 
   */
  selectors: string[]
  /**
   * URI pointing to the file containing the filter, which produced the data.
   * Absent when the description holds the filter itself.
   */
  filterUri?: ILink
  /**
   * The filter itself, when the description holds it rather than pointing to it.
   */
  filter?: string
  /**
   * The predicate an interface was linked with, which says what kind of interface it is, such as
   * `void:sparqlEndpoint`. Absent for derived resources, which are known by their template and filter.
   */
  interfaceType?: string;
}

export interface IDerivedResourceUnidentified {
  /**
   * The base URL where the derived resource is found
   */
  baseUrl: string;
  /**
   * Derived resource template name
   */
  template: string;
  /**
   * The strings representing what data is in the derived resource. This can be glob patterns, specific directories,
   * or files. For directories we represent it as glob pattern. 
   */
  selectors: string[]
  /**
   * Filter string obtained from derived resource. This will be used in bus-derived-resource-identify to determine
   * the selector shape of the resource and the appropriate actor to use this derived resource.
   */
  filter: string
  /**
   * URI of the file the filter was read from.
   */
  filterUri?: ILink
  /**
   * The predicate an interface was linked with, which says what kind of interface it is, such as
   * `void:sparqlEndpoint`. Absent for derived resources, which are known by their template and filter.
   */
  interfaceType?: string;
}

export interface IDerivedResource {
  /**
   * The IRI of the derived resource.
   */
  iri: string;
  /**
   * The base url where this derived resource is found
   */
  baseUrl: string;
  /**
   * Derived resource template name
   */
  template: string;
  /**
   * The strings representing what data is in the derived resource. This can be glob patterns, specific directories,
   * or files. For directories we represent it as glob pattern. 
   */
  selectors: string[]
  /**
   * Filter string obtained from derived resource. This will be used in bus-derived-resource-identify to determine
   * the selector shape of the resource and the appropriate actor to use this derived resource.
   */
  filter: string
  /**
   * The selector shape this derived resource can answer
   */
  derivedResourceSelectorShape: FragmentSelectorShape;
  /**
   * The query source obtained from identifying and dereferencing the derived resource
   */
  querySource: IQuerySource;
  /**
   * Performance coefficients, used to determine the best resource for a given task when multiple resources
   * can be used
   */
  resourceCoefficients: IDerivedResourceCoefficients
  /**
   * The predicate an interface was linked with, which says what kind of interface it is, such as
   * `void:sparqlEndpoint`. Absent for derived resources, which are known by their template and filter.
   */
  interfaceType?: string;
}

// Stub which currently isn't really used
export interface IDerivedResourceCoefficients {
  /**
   * How costly the resource is server-side
   * e.g. a parameterized query requires full query execution, while precomputed queries or QPF require
   * less compute
   */
  compute: number,
  /**
   * Number of requests required to obtain the full resource. 
   * e.g. a QPF requires more request to obtain the data, while a parameterized single triple pattern
   * query requires only one
   */
  requests: number,
  /**
   * The selectivity of the resource to answer a question
   * e.g. a parameterized join query is highly selective, while a union-based query must be filtered
   */
  selectivity: number
}