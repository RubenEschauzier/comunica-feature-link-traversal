import type { ICompositeExecutionBlock } from '@comunica/bus-derived-resource-partition';

/**
 * Opens once every composite request sent for an execution has had its response.
 * Large triple pattern queries that are covered by composite can slow down the server,
 * causing the composite source response to be delayed. Slowing down the time untill first result.
 */

export class CompositeResponseGate {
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
