import { ActorDerivedResourcePartition, IActionDerivedResourcePartition, IActorDerivedResourcePartitionOutput, IActorDerivedResourcePartitionArgs, IActorDerivedResourcePartitionTest, ICompositeExecutionBlock, ITriplePatternExecutionBlock } from '@comunica/bus-derived-resource-partition';
import { ICandidateResource } from '@comunica/bus-derived-resource-propose';
import { TestResult, passTest } from '@comunica/core';
import { canShapeAnswerBgp } from '@comunica/bus-derived-resource-propose';
import type { FragmentSelectorShape } from '@comunica/types';
import { Algebra, AlgebraFactory, algebraUtils } from '@comunica/utils-algebra';

/**
 * A comunica Star First Derived Resource Partition Actor.
 */
export class ActorDerivedResourcePartitionStarFirst extends ActorDerivedResourcePartition {
  protected readonly algebraFactory = new AlgebraFactory();
  public readonly extendBlocks: boolean;

  public constructor(args: IActorDerivedResourcePartitionStarFirstArgs) {
    super(args);
    if (process.env.DERIVED_EXTEND_BLOCKS !== undefined) {
      // The variable switched extended blocks on before they were a parameter; ignoring it would run the engine
      // without them, without a sign
      throw new Error('DERIVED_EXTEND_BLOCKS is no longer read: set extendBlocks on ' +
        'ActorDerivedResourcePartitionStarFirst in the engine config instead');
    }
    this.extendBlocks = args.extendBlocks ?? false;
  }

  public async test(action: IActionDerivedResourcePartition): Promise<TestResult<IActorDerivedResourcePartitionTest>> {
    return passTest({ accuracy: .5 });
  }

  public async run(action: IActionDerivedResourcePartition): Promise<IActorDerivedResourcePartitionOutput> {
    const proposedResources = await this.mediatorDerivedResourcePropose.mediate(action);

    const composite: ICandidateResource[] = [];
    const triplePattern: ICandidateResource[] = [];
    for (const candidate of proposedResources.candidateResources) {
      (candidate.kind === 'triple-pattern' ? triplePattern : composite).push(candidate);
    }

    return {
      resourceExecutionBlocks: [
        ...await this.partitionComposite(action, composite),
        ...this.groupTriplePatterns(triplePattern),
      ],
    };
  }

  /**
   * The composite blocks, which have to come out disjoint over their operations.
   */
  protected async partitionComposite(
    action: IActionDerivedResourcePartition,
    candidates: ICandidateResource[],
  ): Promise<ICompositeExecutionBlock[]> {
    const ranked = [ ...candidates ].sort((left, right) =>
      this.tier(left) - this.tier(right) || this.compare(left, right));

    // The proposers can produce overlapping candidates, so the partition is built by walking
    // them best-first and handing every operation to the first candidate that claims it
    const claimed = new Set<Algebra.Operation>();
    const blocks: ICompositeExecutionBlock[] = [];
    for (const candidate of ranked) {
      const unclaimed = candidate.operations.filter(operation => !claimed.has(operation));

      // A candidate was matched against its resource as a whole. If parts are claimed
      // the propose actor must once again try to match a resource against the new operation
      let block = candidate;
      if (unclaimed.length < candidate.operations.length) {
        const reduced = await this.retryReducedOperation(action, unclaimed);
        if (!reduced) {
          continue;
        }
        block = reduced;
      }

      for (const part of await this.connectedParts(action, block)) {
        for (const operation of part.operations) {
          claimed.add(operation);
        }
        blocks.push({
          type: 'composite',
          operations: part.operations,
          resource: part.resource,
          anchorTerms: part.anchorTerms,
        });
      }
    }
    if (this.extendBlocks) {
      return await this.extendCompositeBlocks(action, blocks, claimed);
    }
    return blocks;
  }

  /**
   * Extends every composite block with the stars hanging off its object variables (a variable in an object
   * position of the block that is the subject of no pattern in it), where none of the star's patterns is
   * claimed yet and the resource still answers the larger block. A star with an object variable leading to a
   * pattern of its pod, such as an offer whose listing names the product, then forms one block with it, whose
   * only variable shared with the rest of the query is that pattern's object. Such a block can be bound on
   * that variable (bound composites), and its rows need no join with the hanging pattern on the client.
   * A pattern held by a block of its own is taken over, and that block dropped: on its own it is the request
   * a pattern-level resource makes as well, while within the larger block it no longer needs one.
   */
  protected async extendCompositeBlocks(
    action: IActionDerivedResourcePartition,
    blocks: ICompositeExecutionBlock[],
    claimed: Set<Algebra.Operation>,
  ): Promise<ICompositeExecutionBlock[]> {
    const single = new Map<Algebra.Operation, ICompositeExecutionBlock>();
    for (const block of blocks) {
      if (block.operations.length === 1) {
        single.set(block.operations[0], block);
      }
    }
    const absorbed = new Set<ICompositeExecutionBlock>();
    const queryPatterns: Algebra.Pattern[] = [];
    algebraUtils.visitOperation(action.operation, {
      [Algebra.Types.PATTERN]: { visitor: (pattern) => {
        queryPatterns.push(pattern);
      } },
    });
    const key = (term: { termType: string; value: string }): string => `${term.termType}|${term.value}`;
    for (const block of blocks) {
      const patterns = <Algebra.Pattern[]> block.operations.filter(operation => operation.type === Algebra.Types.PATTERN);
      if (patterns.length !== block.operations.length || patterns.length < 2 || absorbed.has(block)) {
        continue;
      }
      const subjects = new Set(patterns.map(pattern => key(pattern.subject)));
      const hubs = new Map(patterns
        .filter(pattern => pattern.object.termType === 'Variable' && !subjects.has(key(pattern.object)))
        .map(pattern => [ key(pattern.object), pattern.object ]));
      let shape: FragmentSelectorShape | undefined;
      for (const [ hubKey, hub ] of hubs) {
        const star = queryPatterns.filter(pattern => key(pattern.subject) === hubKey);
        const takeable = (pattern: Algebra.Pattern): boolean => !claimed.has(pattern) ||
          (single.has(pattern) && !absorbed.has(single.get(pattern)!));
        if (star.length === 0 || star.some(pattern => !takeable(pattern) || pattern.predicate.termType !== 'NamedNode')) {
          continue;
        }
        shape ??= await block.resource.querySource.getSelectorShape(action.context);
        if (!canShapeAnswerBgp(shape, this.algebraFactory.createBgp([ ...<Algebra.Pattern[]> block.operations, ...star ]))) {
          continue;
        }
        for (const pattern of star) {
          claimed.add(pattern);
          const own = single.get(pattern);
          if (own) {
            absorbed.add(own);
          }
        }
        block.core ??= { operations: block.operations, anchorTerms: block.anchorTerms };
        block.operations = [ ...block.operations, ...star ];
        block.anchorTerms = [ ...block.anchorTerms, hub ];
      }
    }
    return blocks.filter(block => !absorbed.has(block));
  }

  /**
   * The traversal patterns, with every resource that offered to serve each of them. These are left
   * overlapping: the aggregated store de-duplicates, so which resource to spend a request on stays
   * a decision for the actor that runs the block.
   */
  protected groupTriplePatterns(candidates: ICandidateResource[]): ITriplePatternExecutionBlock[] {
    const blocks = new Map<string, ITriplePatternExecutionBlock>();
    for (const candidate of candidates) {
      const pattern = <Algebra.Pattern> candidate.operations[0];
      const key = [ pattern.subject, pattern.predicate, pattern.object, pattern.graph ]
        .map(term => `${term.termType}:${term.value}`).join('|');

      const block = blocks.get(key);
      if (block) {
        block.resources.push(candidate.resource);
      } else {
        blocks.set(key, { type: 'triple-pattern', pattern, resources: [ candidate.resource ]});
      }
    }
    return [ ...blocks.values() ];
  }

  /**
   * The candidate split into parts whose operations are connected through shared variables. Operations linked
   * only by a constant, or not at all, form a cross product: the join, which builds its components from shared
   * variables, would refuse such a block whenever its parts fall into different components, and a resource would
   * answer it with every combination of their rows. Each part of two or more operations is matched against the
   * resources once more, as the resource may answer the part with a different candidate; a part of one operation
   * is left to the blocks of single operations.
   */
  protected async connectedParts(
    action: IActionDerivedResourcePartition,
    candidate: ICandidateResource,
  ): Promise<ICandidateResource[]> {
    const groups = ActorDerivedResourcePartitionStarFirst.variableComponents(candidate.operations);
    if (groups.length < 2) {
      return [ candidate ];
    }
    const parts: ICandidateResource[] = [];
    for (const group of groups) {
      const reduced = await this.retryReducedOperation(action, group);
      if (reduced) {
        parts.push(...await this.connectedParts(action, reduced));
      }
    }
    return parts;
  }

  /**
   * The operations grouped into the components their shared variables connect, in their order.
   */
  public static variableComponents(operations: Algebra.Operation[]): Algebra.Operation[][] {
    const variables = operations.map((operation) => {
      const names = new Set<string>();
      algebraUtils.visitOperation(operation, {
        [Algebra.Types.PATTERN]: { visitor: (pattern) => {
          for (const term of [ pattern.subject, pattern.predicate, pattern.object, pattern.graph ]) {
            if (term.termType === 'Variable') {
              names.add(term.value);
            }
          }
        } },
        [Algebra.Types.PATH]: { visitor: (path) => {
          for (const term of [ path.subject, path.object, path.graph ]) {
            if (term.termType === 'Variable') {
              names.add(term.value);
            }
          }
        } },
      });
      return names;
    });
    const component = operations.map((_, index) => index);
    const find = (index: number): number => component[index] === index ? index : (component[index] = find(component[index]));
    for (let left = 0; left < operations.length; left++) {
      for (let right = left + 1; right < operations.length; right++) {
        if ([ ...variables[left] ].some(name => variables[right].has(name))) {
          component[find(right)] = find(left);
        }
      }
    }
    const groups = new Map<number, Algebra.Operation[]>();
    for (const [ index, operation ] of operations.entries()) {
      const root = find(index);
      groups.set(root, [ ...groups.get(root) ?? [], operation ]);
    }
    return [ ...groups.values() ];
  }

  /**
   * Try to find matching resource for reduced operation
   */
  protected async retryReducedOperation(
    action: IActionDerivedResourcePartition,
    operations: Algebra.Operation[],
  ): Promise<ICandidateResource | undefined> {
    if (operations.length < 2) {
      return undefined;
    }

    const { candidateResources } = await this.mediatorDerivedResourcePropose.mediate({
      ...action,
      operation: this.asSingleOperation(operations),
    });

    return [ ...candidateResources ]
      .filter(candidate => candidate.operations.length > 1)
      .sort((left, right) => this.tier(left) - this.tier(right) || this.compare(left, right))[0];
  }

  protected asSingleOperation(operations: Algebra.Operation[]): Algebra.Operation {
    const patterns = operations.filter((operation): operation is Algebra.Pattern =>
      operation.type === Algebra.Types.PATTERN);

    // A join of patterns is a bgp, and the proposers only take the bgp apart again
    return patterns.length === operations.length ?
      this.algebraFactory.createBgp(patterns) :
      this.algebraFactory.createJoin(operations);
  }

  protected tier(candidate: ICandidateResource): number {
    if (candidate.kind !== 'star') {
      return 1;
    }
    return candidate.operations.length > 1 ? 0 : 2;
  }

  /**
   * Orders candidates of the same tier, best first.
   */
  protected compare(left: ICandidateResource, right: ICandidateResource): number {
    return right.features.patternCount - left.features.patternCount ||
      // A bound term makes the sub-query more selective, so the resource answers with less for the
      // rest of the query to join over, and the block does not wait on another block to bind it
      right.features.constantCount - left.features.constantCount;
  }
}

export interface IActorDerivedResourcePartitionStarFirstArgs extends IActorDerivedResourcePartitionArgs {
  /**
   * Whether every composite block is extended with the stars hanging off its object variables, when the resource
   * answers the larger block (extended blocks): a star and the stars its objects lead to then go to the resource as
   * one sub-query.
   * @default {false}
   */
  extendBlocks?: boolean;
}
