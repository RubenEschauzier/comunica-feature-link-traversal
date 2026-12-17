import type {
  IDerivedResourceRaw,
  IDerivedResourceUnidentified,
} from '@comunica/actor-extract-links-solid-derived-resources';
import type { MediatorDereference } from '@comunica/bus-dereference';
import type {
  IActionDerivedResourceDiscover,
  IActorDerivedResourceDiscoverArgs,
  IActorDerivedResourceDiscoverOutput,
} from '@comunica/bus-derived-resource-discover';
import { ActorDerivedResourceDiscover } from '@comunica/bus-derived-resource-discover';
import type { IActorTest, TestResult } from '@comunica/core';
import { failTest, passTestVoid } from '@comunica/core';
import type { IActionContext } from '@comunica/types';
import type * as RDF from '@rdfjs/types';

/**
 * The vocabulary of Solid derived resource descriptions, which the predicates default to.
 */
export const DERIVED_RESOURCES = 'urn:npm:solid:derived-resources:';

/**
 * A comunica Declared Derived Resource Discover Actor.
 *
 * Reads the derived resources a description declares with `dr:derivedResource`, each with its
 * template, selectors and filter. Each of these predicates can be configured. A filter is either held
 * by the description or pointed to, in which case it is fetched, so the resources come with their filters.
 *
 */
export class ActorDerivedResourceDiscoverDeclared extends ActorDerivedResourceDiscover {
  public readonly mediatorDereference: MediatorDereference;
  public readonly derivedResourcePredicates: string[];
  public readonly templatePredicate: string;
  public readonly selectorPredicate: string;
  public readonly filterPredicate: string;
  /**
   * All predicates a declaration is made of, to collect from a description.
   */
  private readonly predicates: Set<string>;

  public constructor(args: IActorDerivedResourceDiscoverDeclaredArgs) {
    super(args);
    this.mediatorDereference = args.mediatorDereference;
    this.derivedResourcePredicates = args.derivedResourcePredicates ?? [ `${DERIVED_RESOURCES}derivedResource` ];
    this.templatePredicate = args.templatePredicate ?? `${DERIVED_RESOURCES}template`;
    this.selectorPredicate = args.selectorPredicate ?? `${DERIVED_RESOURCES}selector`;
    this.filterPredicate = args.filterPredicate ?? `${DERIVED_RESOURCES}filter`;
    this.predicates = new Set([
      ...this.derivedResourcePredicates,
      this.templatePredicate,
      this.selectorPredicate,
      this.filterPredicate,
    ]);
  }

  public async test(action: IActionDerivedResourceDiscover): Promise<TestResult<IActorTest>> {
    if (action.kind !== 'description') {
      return failTest(`${this.name} only reads the derived resources declared in descriptions`);
    }
    return passTestVoid();
  }

  public async run(action: IActionDerivedResourceDiscover): Promise<IActorDerivedResourceDiscoverOutput> {
    const quads = await ActorDerivedResourceDiscover.collectQuads(
      action.metadata,
      quad => this.predicates.has(quad.predicate.value),
    );
    const declared = this.readDeclarations(quads, action.describedUrl, action.context);
    if (declared.length === 0) {
      return {
        discovered: [],
      };
    }
    return {
      discovered: [{
        scope: action.describedUrl,
        producedBy: this.name,
        resources: Promise.all(declared.map(resource => this.resolveFilter(resource, action.context))),
      }],
    };
  }

  /**
   * The derived resources the quads declare.
   * @param quads The quads with one of the configured predicates.
   * @param describedUrl The container the description belongs to, which the templates resolve against.
   * @param context The context to log skipped or ambiguous declarations in.
   */
  public readDeclarations(quads: RDF.Quad[], describedUrl: string, context?: IActionContext): IDerivedResourceRaw[] {
    // The description is a handful of triples, so it is read directly rather than queried
    const valuesOf = (resource: RDF.Term, predicate: string): RDF.Term[] => quads
      .filter(quad => quad.predicate.value === predicate && quad.subject.equals(resource))
      .map(quad => quad.object);
    const warn = (message: string): void => {
      if (context) {
        this.logWarn(context, `${message} in the description of ${describedUrl}`);
      }
    };

    const resources: IDerivedResourceRaw[] = [];
    const seen: RDF.Term[] = [];
    for (const declaration of quads.filter(quad => this.derivedResourcePredicates.includes(quad.predicate.value))) {
      const resource = declaration.object;
      if (seen.some(term => term.equals(resource))) {
        continue;
      }
      seen.push(resource);

      const templates = valuesOf(resource, this.templatePredicate);
      const filters = valuesOf(resource, this.filterPredicate);
      const selectors = valuesOf(resource, this.selectorPredicate);
      // A resource missing any of these cannot be used
      const missing = [
        templates.length === 0 ? 'template' : undefined,
        filters.length === 0 ? 'filter' : undefined,
        selectors.length === 0 ? 'selector' : undefined,
      ].filter(term => term !== undefined);
      if (missing.length > 0) {
        warn(`Skipping derived resource ${resource.value}, which has no ${missing.join(', ')},`);
        continue;
      }
      // Which of several is meant cannot be told, so the first is used
      if (templates.length > 1) {
        warn(`Derived resource ${resource.value} has ${templates.length} templates, using ${templates[0].value},`);
      }
      if (filters.length > 1) {
        warn(`Derived resource ${resource.value} has ${filters.length} filters, using ${filters[0].value},`);
      }
      const [ template ] = templates;
      const [ filter ] = filters;
      resources.push({
        baseUrl: describedUrl,
        template: template.value,
        selectors: selectors.map(selector => selector.value),
        // The filter is either a literal holding it or the resource it can be read from
        ...filter.termType === 'Literal' ? { filter: filter.value } : { filterUri: { url: filter.value }},
      });
    }
    return resources;
  }

  /**
   * The resource with its filter, fetched from where it points to when the description does not hold it.
   */
  public async resolveFilter(
    resource: IDerivedResourceRaw,
    context: IActionContext,
  ): Promise<IDerivedResourceUnidentified> {
    if (resource.filter !== undefined) {
      return { ...resource, filter: resource.filter.trim() };
    }
    if (!resource.filterUri) {
      throw new Error(`Derived resource ${resource.template} has no filter to dereference`);
    }
    const response = await this.mediatorDereference.mediate({
      url: resource.filterUri.url,
      acceptErrors: true,
      method: 'GET',
      // We use the headers to ensure the server knows we are looking for RDF
      headers: new Headers({
        Accept: 'text/turtle,application/n-quads,application/trig,application/ld+json,application/sparql-query',
      }),
      mediaTypes: async() => ({
        // SHACL-based filters use turtle
        'text/turtle': 1,
        // Quad pattern indexes are represented as json
        'application/json': 0.4,
        // SPARQL-based filters
        'application/sparql-query': 0.7,
        // QPF uses plain text filter files
        'text/plain': 0.4,
        // Fallback (TODO: Should we even have this?)
        '*/*': 0.1,
      }),
      context,
    });
    const filter = await streamToString(response.data);
    return { ...resource, filter: filter.trim() };
  }
}

function streamToString(stream: NodeJS.ReadableStream): Promise<string> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    stream.on('data', chunk => chunks.push(Buffer.from(chunk)));
    stream.on('error', reject);
    stream.on('end', () => resolve(Buffer.concat(chunks).toString('utf8')));
  });
}

export interface IActorDerivedResourceDiscoverDeclaredArgs extends IActorDerivedResourceDiscoverArgs {
  /**
   * The dereference mediator fetching the filters a description points to.
   */
  mediatorDereference: MediatorDereference;
  /**
   * The predicates linking a description's subject to a derived resource it declares.
   * @default {urn:npm:solid:derived-resources:derivedResource}
   */
  derivedResourcePredicates?: string[];
  /**
   * The predicate giving the template of a declared derived resource.
   * @default {urn:npm:solid:derived-resources:template}
   */
  templatePredicate?: string;
  /**
   * The predicate giving the selectors of a declared derived resource.
   * @default {urn:npm:solid:derived-resources:selector}
   */
  selectorPredicate?: string;
  /**
   * The predicate giving the filter of a declared derived resource, as a literal or a resource to fetch.
   * @default {urn:npm:solid:derived-resources:filter}
   */
  filterPredicate?: string;
}
