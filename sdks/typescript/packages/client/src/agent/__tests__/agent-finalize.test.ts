import { Observable, of, Subscriber } from "rxjs";
import { AbstractAgent, AgentSubscriber } from "@/agent";
import {
  BaseEvent,
  EventType,
  RunAgentInput,
  RunFinishedEvent,
  RunStartedEvent,
  StateSnapshotEvent,
} from "@ag-ui/core";

/** Sets the state to `{ value: runId }` and finishes. */
class SnapshotAgent extends AbstractAgent {
  run(input: RunAgentInput): Observable<BaseEvent> {
    const started: RunStartedEvent = {
      type: EventType.RUN_STARTED,
      threadId: input.threadId,
      runId: input.runId,
    };
    const snapshot: StateSnapshotEvent = {
      type: EventType.STATE_SNAPSHOT,
      snapshot: { value: input.runId },
    };
    const finished: RunFinishedEvent = {
      type: EventType.RUN_FINISHED,
      threadId: input.threadId,
      runId: input.runId,
    };
    return of(started, snapshot, finished);
  }

  protected connect(input: RunAgentInput): Observable<BaseEvent> {
    return this.run(input);
  }
}

/** Emits RUN_STARTED and stays open until detached. */
class HangingAgent extends AbstractAgent {
  public open: Array<Subscriber<BaseEvent>> = [];

  run(input: RunAgentInput): Observable<BaseEvent> {
    return new Observable<BaseEvent>((subscriber) => {
      this.open.push(subscriber);
      subscriber.next({
        type: EventType.RUN_STARTED,
        threadId: input.threadId,
        runId: input.runId,
      } as RunStartedEvent);
    });
  }
}

/** An `onRunFinalized` that sets `state` once `release` is called. */
function slowFinalizer(state: { value: string }) {
  let release!: () => void;
  const released = new Promise<void>((resolve) => (release = resolve));
  let entered = false;
  const subscriber: AgentSubscriber = {
    async onRunFinalized() {
      entered = true;
      await released;
      return { state };
    },
  };
  return { subscriber, release, entered: () => entered };
}

/** Resolves to whether `promise` settled within a macrotask. */
async function settlesSoon(promise: Promise<unknown>): Promise<boolean> {
  let settled = false;
  void promise.then(
    () => (settled = true),
    () => (settled = true),
  );
  await new Promise((resolve) => setTimeout(resolve, 0));
  return settled;
}

describe("async onRunFinalized", () => {
  it.each(["runAgent", "connectAgent"] as const)(
    "%s applies the finalizer's mutation before it resolves",
    async (method) => {
      const agent = new SnapshotAgent({ debug: false });
      const finalizer = slowFinalizer({ value: "first-finalized" });

      const first = agent[method]({ runId: "first" }, finalizer.subscriber);
      await vi.waitFor(() => expect(finalizer.entered()).toBe(true));

      expect(await settlesSoon(first)).toBe(false);
      finalizer.release();
      await first;
      expect(agent.state).toEqual({ value: "first-finalized" });

      // The first run's mutation can no longer replace the state of the next run.
      await agent[method]({ runId: "second" });
      await new Promise((resolve) => setTimeout(resolve, 0));
      expect(agent.state).toEqual({ value: "second" });
    },
  );

  it("detachActiveRun applies the finalizer's mutation before it resolves", async () => {
    const agent = new HangingAgent({ debug: false });
    const finalizer = slowFinalizer({ value: "detached-finalized" });
    const run = agent.runAgent({ runId: "detached" }, finalizer.subscriber);
    await vi.waitFor(() => expect(agent.open).toHaveLength(1));

    const detach = agent.detachActiveRun();
    await vi.waitFor(() => expect(finalizer.entered()).toBe(true));

    expect(await settlesSoon(detach)).toBe(false);
    finalizer.release();
    await detach;
    expect(agent.state).toEqual({ value: "detached-finalized" });
    await run;
  });
});
