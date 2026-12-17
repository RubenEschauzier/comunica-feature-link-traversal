import type { ICompositeExecutionBlock } from '@comunica/bus-derived-resource-partition';

/**
 * Coordinates the composite requests of one execution with the other execute actors. The composite
 * execute actor records what it sends and what the join does with it; the others read that.
 *
 * - Responses: work that can wait is held back until every composite request has had its response
 *   (wait). Large triple pattern queries sent alongside a composite slow the server down, delaying the
 *   composite's response and with it the time until the first result.
 * - Accepted blocks: the composite blocks the join took on (acceptedBlocks), whose answers cover their
 *   operations for every solution their resource claims, so that data need not be fetched again.
 * - Roles: which blocks are bound targets (isBoundTarget), asked only for the values their seeds bind
 *   and so never claiming anything. Known before any response arrives (waitForRoles).
 */
export class CompositeCoordination {
  /**
   * Responses underway
   */
  private readonly responses: Promise<unknown>[] = [];
  private readonly accepted: ICompositeExecutionBlock[] = [];
  private readonly boundTargets = new Set<ICompositeExecutionBlock>();
  private closeGate!: () => void;
  private decideRoles!: () => void;

  private readonly rolesDecided = new Promise<void>((resolve) => {
    this.decideRoles = resolve;
  });

  private readonly closed = new Promise<void>((resolve) => {
    this.closeGate = resolve;
  });

  /**
   * Adds the response of a composite request that was sent.
   */
  public add(response: Promise<unknown>): void {
    // A failing request has had its response as much as a succeeding one
    this.responses.push(response.catch(() => undefined));
  }

  /**
   * Records a composite block the join took on, which answers its operations for every solution its
   * resource claims.
   */
  public accept(block: ICompositeExecutionBlock): void {
    this.accepted.push(block);
  }

  /**
   * The composite blocks the join took on so far. Complete once the gate is closed.
   */
  public acceptedBlocks(): ICompositeExecutionBlock[] {
    return this.accepted;
  }

  /**
   * Records a composite block taken on as a bound target: it is asked only for the values its seeds bind, so the join
   * never accepts it for its whole domain, and no claim of it can hold.
   */
  public markBoundTarget(block: ICompositeExecutionBlock): void {
    this.boundTargets.add(block);
  }

  /**
   * Whether a composite block was taken on as a bound target. Complete once the roles are decided.
   */
  public isBoundTarget(block: ICompositeExecutionBlock): boolean {
    return this.boundTargets.has(block);
  }

  /**
   * Marks that every composite block sent has been taken on as a bound target or not.
   */
  public markRolesDecided(): void {
    this.decideRoles();
  }

  /**
   * Resolves once every composite block has been taken on as a bound target or not, which needs no response, or once
   * the gate is closed.
   */
  public async waitForRoles(): Promise<void> {
    await this.rolesDecided;
  }

  /**
   * Marks that no further composite requests will be added. Every role is decided by then.
   */
  public close(): void {
    this.closeGate();
    this.decideRoles();
  }

  /**
   * Resolves once the gate is closed and every added response has arrived.
   */
  public async wait(): Promise<void> {
    await this.closed;
    await Promise.all(this.responses);
  }
}
