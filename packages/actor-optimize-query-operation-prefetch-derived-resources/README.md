# Comunica Prefetch Derived Resources Optimize Query Operation Actor

[![npm version](https://badge.fury.io/js/%40comunica%2Factor-optimize-query-operation-prefetch-derived-resources.svg)](https://www.npmjs.com/package/@comunica/actor-optimize-query-operation-prefetch-derived-resources)

A comunica Prefetch Derived Resources Optimize Query Operation Actor.

Before traversal starts, it rewrites the query (pushing unions down) and requests the derived-resource
descriptions (`.meta`) of every container above the seed documents, so they are at hand by the time
traversal reaches them.

This module is part of the [Comunica framework](https://github.com/comunica/comunica),
and should only be used by [developers that want to build their own query engine](https://comunica.dev/docs/modify/).

[Click here if you just want to query with Comunica](https://comunica.dev/docs/query/).

## Install

```bash
$ yarn add @comunica/actor-optimize-query-operation-prefetch-derived-resources
```

## Configure

After installing, this package can be added to your engine's configuration as follows:
```text
{
  "@context": [
    ...
    "https://linkedsoftwaredependencies.org/bundles/npm/@comunica/actor-optimize-query-operation-prefetch-derived-resources/^0.0.0/components/context.jsonld"  
  ],
  "actors": [
    ...
    {
      "@id": "urn:comunica:default:optimize-query-operation/actors#prefetch-derived-resources",
      "@type": "ActorOptimizeQueryOperationPrefetchDerivedResources",
      "mediatorDereferenceRdf": { "@id": "urn:comunica:default:dereference-rdf/mediators#main" },
      "mediatorDerivedResourceDiscover": { "@id": "urn:comunica:default:derived-resource-discover/mediators#main" }
    }
  ]
}
```

### Config Parameters

* `mediatorDereferenceRdf`: The Dereference RDF mediator fetching the descriptions.
* `mediatorDerivedResourceDiscover`: The discover mediator finding the resources in a description.
* `prefetchDescriptions`: Whether to fetch the descriptions of the containers above the seeds ahead of traversal, _defaults to `true`_. Set to `false` where documents link to their dataset (`void:inDataset`) rather than the url layout naming it; the query is still rewritten.
