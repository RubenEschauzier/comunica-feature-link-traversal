import type { ICompositeExecutionBlock } from '@comunica/bus-derived-resource-partition';
import { CompositeResponseGate } from '../lib/CompositeResponseGate';

function block(baseUrl: string): ICompositeExecutionBlock {
  return <ICompositeExecutionBlock> <unknown> {
    type: 'composite',
    operations: [],
    resource: { baseUrl },
    anchorTerms: [],
  };
}

async function settled(promise: Promise<unknown>): Promise<boolean> {
  let done = false;
  promise.then(() => {
    done = true;
  }, () => {
    done = true;
  });
  await new Promise(resolve => setImmediate(resolve));
  return done;
}

describe('CompositeResponseGate', () => {
  it('knows the blocks taken on as bound targets', () => {
    const gate = new CompositeResponseGate();
    const target = block('http://pod/a/');
    const whole = block('http://pod/b/');
    gate.markBoundTarget(target);
    expect(gate.isBoundTarget(target)).toBe(true);
    expect(gate.isBoundTarget(whole)).toBe(false);
  });

  it('waits for the roles until they are decided', async() => {
    const gate = new CompositeResponseGate();
    const roles = gate.waitForRoles();
    await expect(settled(roles)).resolves.toBe(false);
    gate.markRolesDecided();
    await expect(settled(roles)).resolves.toBe(true);
  });

  it('decides the roles when it is closed', async() => {
    const gate = new CompositeResponseGate();
    gate.close();
    await expect(settled(gate.waitForRoles())).resolves.toBe(true);
  });

  it('decides the roles before the responses have arrived', async() => {
    const gate = new CompositeResponseGate();
    gate.add(new Promise(() => {
      // Never answered
    }));
    gate.markRolesDecided();
    gate.close();
    await expect(settled(gate.waitForRoles())).resolves.toBe(true);
    await expect(settled(gate.wait())).resolves.toBe(false);
  });
});
