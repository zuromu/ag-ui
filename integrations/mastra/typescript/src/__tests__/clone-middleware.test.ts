import { describe, expect, it } from "vitest";
import { map } from "rxjs";
import { EventType } from "@ag-ui/client";
import { MastraAgent } from "../mastra";
import {
  FakeLocalAgent,
  collectEvents,
  makeInput,
  makeLocalMastraAgent,
} from "./helpers";

describe("MastraAgent.clone()", () => {
  it("runs a middleware registered with use() on the clone as well", async () => {
    const agent = makeLocalMastraAgent();
    const seen: string[] = [];
    agent.use((input, next) => {
      seen.push(input.runId);
      return next.run(input);
    });

    const cloned = agent.clone();

    await agent.runAgent({ runId: "run-original" });
    await cloned.runAgent({ runId: "run-clone" });

    expect(seen).toEqual(["run-original", "run-clone"]);
  });

  it("keeps the clone's middlewares independent of the original's", async () => {
    const agent = makeLocalMastraAgent();
    const seen: string[] = [];
    agent.use((input, next) => {
      seen.push(`first:${input.runId}`);
      return next.run(input);
    });
    const cloned = agent.clone();
    cloned.use((input, next) => {
      seen.push(`second:${input.runId}`);
      return next.run(input);
    });

    await agent.runAgent({ runId: "run-original" });
    await cloned.runAgent({ runId: "run-clone" });

    expect(seen).toEqual([
      "first:run-original",
      "first:run-clone",
      "second:run-clone",
    ]);
  });

  it("preserves the subclass prototype and run() override", async () => {
    class TaggedAgent extends MastraAgent {
      run(input: any) {
        return super
          .run(input)
          .pipe(
            map((event: any) =>
              event.type === EventType.TEXT_MESSAGE_CHUNK
                ? { ...event, delta: `[demo] ${event.delta}` }
                : event,
            ),
          );
      }
    }

    const agent = new TaggedAgent({
      agentId: "test-agent",
      agent: new FakeLocalAgent({
        streamChunks: [
          { type: "text-delta", payload: { text: "Hello" } },
          { type: "finish", payload: {} },
        ],
      }) as any,
      resourceId: "resource-1",
    });
    const cloned = agent.clone();

    expect(cloned).toBeInstanceOf(TaggedAgent);

    const events = await collectEvents(
      cloned,
      makeInput({
        messages: [{ id: "u1", role: "user", content: "go" }] as any,
      }),
    );
    const text = events.find(
      (event: any) => event.type === EventType.TEXT_MESSAGE_CHUNK,
    ) as any;
    expect(text?.delta).toBe("[demo] Hello");
  });
});
