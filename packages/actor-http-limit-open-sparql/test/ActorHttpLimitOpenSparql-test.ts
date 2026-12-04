import type { IActionHttp } from '@comunica/bus-http';
import { ActionContext, Bus } from '@comunica/core';
import '@comunica/utils-jest';
import { ActorHttpLimitOpenSparql } from '../lib/ActorHttpLimitOpenSparql';

const sparqlGet = 'http://example.org/sparql?query=SELECT%20*%20WHERE%20%7B%7D';

function form(query: string): URLSearchParams {
  const body = new URLSearchParams();
  body.set('query', query);
  return body;
}

describe('ActorHttpLimitOpenSparql', () => {
  let bus: any;
  let mediatorHttp: any;
  let actor: ActorHttpLimitOpenSparql;
  let sent: string[];

  beforeEach(() => {
    bus = new Bus({ name: 'bus' });
    sent = [];
    mediatorHttp = {
      mediate: jest.fn(async(action: IActionHttp) => {
        sent.push(<string> action.input);
        return new Response(`answer ${sent.length}`, { status: 200 });
      }),
    };
    actor = new ActorHttpLimitOpenSparql({ name: 'actor', bus, mediatorHttp, maxOpen: 2 });
  });

  const action = (input: string, init?: RequestInit): IActionHttp => ({ input, init, context: new ActionContext() });
  const flush = async(): Promise<void> => {
    for (let i = 0; i < 10; i++) {
      await new Promise(setImmediate);
    }
  };

  describe('isSparqlQuery', () => {
    it('is true for a query in the URL, a form body or a sparql-query body', () => {
      expect(ActorHttpLimitOpenSparql.isSparqlQuery(action(sparqlGet))).toBe(true);
      expect(ActorHttpLimitOpenSparql.isSparqlQuery(action('http://e.org/sparql', {
        method: 'POST',
        body: form('ASK {}'),
      }))).toBe(true);
      expect(ActorHttpLimitOpenSparql.isSparqlQuery(action('http://e.org/sparql', {
        method: 'POST',
        headers: new Headers({ 'Content-Type': 'application/x-www-form-urlencoded' }),
        body: 'query=ASK%20%7B%7D',
      }))).toBe(true);
      expect(ActorHttpLimitOpenSparql.isSparqlQuery(action('http://e.org/sparql', {
        method: 'QUERY',
        headers: new Headers({ 'Content-Type': 'application/sparql-query; charset=utf-8' }),
        body: 'ASK {}',
      }))).toBe(true);
    });

    it('is false for a document request', () => {
      expect(ActorHttpLimitOpenSparql.isSparqlQuery(action('http://e.org/pods/a/profile'))).toBe(false);
      expect(ActorHttpLimitOpenSparql.isSparqlQuery(action('http://e.org/x', {
        method: 'POST',
        headers: { 'content-type': 'text/turtle' },
        body: '<a> <b> <c>.',
      }))).toBe(false);
    });
  });

  describe('test', () => {
    it('passes SPARQL requests once', async() => {
      await expect(actor.test(action(sparqlGet))).resolves.toPassTest({ time: 0 });
      await expect(actor.test({ ...action(sparqlGet), context: new ActionContext({
        'urn:comunica:actor-http-limit-open-sparql#wrapped': true,
      }) })).resolves.toFailTest('actor can only wrap a request once');
    });

    it('fails other requests', async() => {
      await expect(actor.test(action('http://e.org/doc'))).resolves
        .toFailTest('actor only limits SPARQL query requests');
    });
  });

  describe('run', () => {
    it('holds requests beyond the cap until an open answer has been read', async() => {
      const first = await actor.run(action(`${sparqlGet}&1`));
      const second = await actor.run(action(`${sparqlGet}&2`));
      let thirdDone = false;
      const third = actor.run(action(`${sparqlGet}&3`)).then((r) => {
        thirdDone = true;
        return r;
      });
      await flush();
      expect(sent).toHaveLength(2);
      expect(thirdDone).toBe(false);

      await expect(first.text()).resolves.toBe('answer 1');
      await flush();
      expect(sent).toHaveLength(3);
      await expect((await third).text()).resolves.toBe('answer 3');
      await expect(second.text()).resolves.toBe('answer 2');
    });

    it('frees a slot when an answer is cancelled', async() => {
      const first = await actor.run(action(`${sparqlGet}&1`));
      await actor.run(action(`${sparqlGet}&2`));
      const third = actor.run(action(`${sparqlGet}&3`));
      await flush();
      expect(sent).toHaveLength(2);
      await first.body!.cancel();
      await third;
      expect(sent).toHaveLength(3);
    });

    it('frees a slot when the request fails', async() => {
      mediatorHttp.mediate.mockRejectedValueOnce(new Error('ECONNRESET'));
      await expect(actor.run(action(`${sparqlGet}&1`))).rejects.toThrow('ECONNRESET');
      await actor.run(action(`${sparqlGet}&2`));
      await actor.run(action(`${sparqlGet}&3`));
      expect(sent).toHaveLength(2);
    });

    it('frees a slot for an answer without a body', async() => {
      mediatorHttp.mediate.mockResolvedValueOnce(new Response(null, { status: 204 }));
      await actor.run(action(`${sparqlGet}&1`));
      await actor.run(action(`${sparqlGet}&2`));
      await actor.run(action(`${sparqlGet}&3`));
      expect(sent).toHaveLength(2);
    });

    it('lets a waiting request leave when its signal aborts', async() => {
      await actor.run(action(`${sparqlGet}&1`));
      const second = await actor.run(action(`${sparqlGet}&2`));
      const controller = new AbortController();
      const third = actor.run(action(`${sparqlGet}&3`, { signal: controller.signal }));
      await flush();
      controller.abort(new Error('aborted'));
      await expect(third).rejects.toThrow('aborted');
      await second.text();
      await actor.run(action(`${sparqlGet}&4`));
      expect(sent).toEqual([ `${sparqlGet}&1`, `${sparqlGet}&2`, `${sparqlGet}&4` ]);
    });

    it('keeps the status, headers and url of the answer', async() => {
      const original = new Response('x', { status: 400, headers: { 'content-type': 'text/plain' }});
      Object.defineProperty(original, 'url', { value: 'http://e.org/sparql' });
      mediatorHttp.mediate.mockResolvedValueOnce(original);
      const response = await actor.run(action(sparqlGet));
      expect(response.status).toBe(400);
      expect(response.headers.get('content-type')).toBe('text/plain');
      expect(response.url).toBe('http://e.org/sparql');
      await expect(response.text()).resolves.toBe('x');
    });
  });
});
