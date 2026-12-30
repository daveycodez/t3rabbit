// Adapted from T3 Code's evals/workflow-authoring/grade.ts. MIT License, Copyright (c) 2026 T3 Tools Inc.
// The full license text is in grade.LICENSE, beside this file.
// Grades a workflow file the way the server would use it: loaded by the real loader, registered
// in the real engine on a throwaway database, and driven with a stand-in for agents.
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Result from "effect/Result";
import * as Stream from "effect/Stream";
import * as SqlClient from "effect/sql/SqlClient";

import WorkflowsMigration from "./.t3code/apps/server/src/persistence/Migrations/110_Workflows.ts";
import WorkflowSkippedRunsMigration from "./.t3code/apps/server/src/persistence/Migrations/113_WorkflowSkippedRuns.ts";
import WorkflowRunIndexesMigration from "./.t3code/apps/server/src/persistence/Migrations/114_WorkflowRunIndexes.ts";
import WorkflowRunTagsMigration from "./.t3code/apps/server/src/persistence/Migrations/115_WorkflowRunTags.ts";
import WorkflowMailSenderMigration from "./.t3code/apps/server/src/persistence/Migrations/117_WorkflowMailSender.ts";
import WorkflowPoolsMigration from "./.t3code/apps/server/src/persistence/Migrations/118_WorkflowPools.ts";
import WorkflowRunSubjectMigration from "./.t3code/apps/server/src/persistence/Migrations/119_WorkflowRunSubject.ts";
import WorkflowOpenedRunReceiptsMigration from "./.t3code/apps/server/src/persistence/Migrations/122_WorkflowOpenedRunReceipts.ts";
import WorkflowRunTagIndexMigration from "./.t3code/apps/server/src/persistence/Migrations/123_WorkflowRunTagIndex.ts";
import WorkflowRunReferenceLookupMigration from "./.t3code/apps/server/src/persistence/Migrations/125_WorkflowRunReferenceLookup.ts";
import WorkflowRunResultPreviewsMigration from "./.t3code/apps/server/src/persistence/Migrations/131_WorkflowRunResultPreviews.ts";
import WorkflowStepMessageMigration from "./.t3code/apps/server/src/persistence/Migrations/182_WorkflowStepMessage.ts";
import { outputRequestProblem } from "./.t3code/apps/server/src/orchestration-v2/runOutput.ts";
import type { WorkflowDefinition } from "./.t3code/apps/server/src/workflows/workflow.ts";
import { WorkflowAgentError, 
  type AgentResult,
  WorkflowAgents,
} from "./.t3code/apps/server/src/workflows/WorkflowAgents.ts";
import * as WorkflowEngine from "./.t3code/apps/server/src/workflows/WorkflowEngine.ts";
import * as WorkflowRuntime from "./.t3code/apps/server/src/workflows/WorkflowRuntime.ts";
import * as Workflows from "./.t3code/apps/server/src/workflows/Workflows.ts";
import type { WorkflowRun } from "./.t3code/apps/server/src/workflows/WorkflowStore.ts";

export type AgentTurnInput = Parameters<WorkflowAgents["Service"]["start"]>[0];

/**
 * One server holding the file's workflows. Each `server` call is one lifetime of it: the file
 * loaded afresh and a new engine on the same database, as after a restart.
 */
export interface World {
  readonly definitions: ReadonlyArray<WorkflowDefinition>;
  /** Start notices run alongside reviews. Record them separately so either can go first. */
  readonly starts: ReadonlyArray<AgentTurnInput>;
  /** The other turns, in order, apart from the short questions below. */
  readonly turns: ReadonlyArray<AgentTurnInput>;
  /** The short questions among them, which `turns` leaves out: whether a security review is needed, and which findings are the same. */
  readonly asides: ReadonlyArray<AgentTurnInput>;
  readonly server: <A>(
    use: (workflows: Workflows.Workflows["Service"]) => Effect.Effect<A, Workflows.WorkflowError>,
  ) => Effect.Effect<A, Workflows.WorkflowError>;
  /** One lifetime of a server whose workflows folder is `directory`. It watches that, as T3 Code does, and `files` is what the editor there uses. */
  readonly watching: <A>(
    directory: string,
    use: (workflows: Workflows.Workflows["Service"], files: WorkflowRuntime.WorkflowDefinitions["Service"]) => Effect.Effect<A, Workflows.WorkflowError>,
  ) => Effect.Effect<A, Workflows.WorkflowError>;
  /** The run once it is in one of these states, or nothing after ten seconds. */
  readonly reaches: (
    workflows: Workflows.Workflows["Service"],
    runId: string,
    ...statuses: ReadonlyArray<WorkflowRun["status"]>
  ) => Effect.Effect<Option.Option<WorkflowRun>>;
  /** The name of the question the run asks a person, or nothing after ten seconds. */
  readonly asks: (
    workflows: Workflows.Workflows["Service"],
    runId: string,
  ) => Effect.Effect<Option.Option<string>>;
}

export interface Case {
  readonly id: string;
  readonly source: string;
  /** What the model is asked to write. */
  readonly task: string;
  /** What a fake agent answers. Each scenario of the case sets its own. */
  readonly scenarios: ReadonlyArray<{
    readonly name: string;
    readonly agent: (turn: AgentTurnInput) => Partial<AgentResult>;
    /** The problems found. None is a pass. */
    readonly check: (world: World) => Effect.Effect<ReadonlyArray<string>, Workflows.WorkflowError>;
  }>;
}

// Across every grade in the process: a load under an address used before would get that module.
let lifetimes = 0;

const world = Effect.fn("gradeWorkflow.world")(function* (
  file: string,
  definitions: ReadonlyArray<WorkflowDefinition>,
  agent: (turn: AgentTurnInput) => Partial<AgentResult>,
) {
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const directory = yield* fileSystem.makeTempDirectoryScoped({ prefix: "t3-workflow-eval-" });
  process.env.STEPS_DB = path.join(directory, "state.sqlite");
  // As T3 Code keeps its own, so that one who reads never holds up the engine.
  const empty = new (process.getBuiltinModule("node:sqlite").DatabaseSync)(process.env.STEPS_DB);
  empty.exec("PRAGMA journal_mode = WAL");
  empty.close();
  // And as T3 Code does, without waiting for the disk after each write.
  const database = Layer.effectDiscard(Effect.flatMap(SqlClient.SqlClient, (sql) => sql`PRAGMA synchronous = NORMAL`)).pipe(
    Layer.provideMerge(NodeSqliteClient.layer({ filename: path.join(directory, "state.sqlite") })),
  );
  yield* Effect.provide(
    WorkflowsMigration.pipe(
      Effect.andThen(WorkflowSkippedRunsMigration),
      Effect.andThen(WorkflowRunIndexesMigration),
      Effect.andThen(WorkflowRunTagsMigration),
      Effect.andThen(WorkflowMailSenderMigration),
      Effect.andThen(WorkflowPoolsMigration),
      Effect.andThen(WorkflowRunSubjectMigration),
      Effect.andThen(WorkflowOpenedRunReceiptsMigration),
      Effect.andThen(WorkflowRunTagIndexMigration),
      Effect.andThen(WorkflowRunReferenceLookupMigration),
      Effect.andThen(WorkflowRunResultPreviewsMigration),
      Effect.andThen(WorkflowStepMessageMigration),
    ),
    database,
  );
  const starts: Array<AgentTurnInput> = [];
  const turns: Array<AgentTurnInput> = [];
  const asides: Array<AgentTurnInput> = [];
  const asked = new Map<string, AgentTurnInput>();
  /** The first turn of each thread that a run made. */
  const made = new Map<string, AgentTurnInput>();
  /** Turns on a device that can't be reached any more, or doesn't say how they are, and why. */
  const lost = new Map<string, string>();
  const agents = WorkflowAgents.of({
    start: Effect.fn("gradeWorkflow.agents.start")(function* (its) {
      if (its.outputSchema) {
        const reason = outputRequestProblem(its.outputSchema, { text: its.prompt });
        if (reason) return yield* new WorkflowAgentError({ reason });
      }
      // A later turn there has what the thread was made with, and `own` instead of a thread that was there before.
      const first = its.thread === undefined ? undefined : made.get(its.thread);
      const input = first === undefined ? its : ({ ...first, ...Object.fromEntries(Object.entries(its).filter(([, value]) => value !== undefined)), model: first.model, thread: undefined, own: its.thread } as unknown as AgentTurnInput);
      const refused = (agent as any).unreachable?.(input);
      if (refused) {
        return yield* new WorkflowAgentError({ reason: typeof refused === "string" ? refused : "The device did not answer." });
      }
      if (!asked.has(input.key)) {
        asked.set(input.key, input);
        if (/^> (?:\u2060?!\[\]\(\S+\) )?\*\*T3Rabbit\*\*(?: has started|\n\nStarted) reviewing /.test(input.prompt)) starts.push(input);
        else (/: needs security\?\/|\/which are the same( \d+)?\//.test(input.key) ? asides : turns).push(input);
        if (its.thread === undefined) made.set(`thread-${input.key}`, input);
      }
      return yield* Effect.succeed({
        threadId: its.thread ?? `thread-${input.key}`,
        turnId: input.key,
        ...(input.environment === undefined ? {} : { environment: input.environment }),
      });
    }),
    result: Effect.fn("gradeWorkflow.agents.result")(function* (turn) {
      const said: any = agent(asked.get(turn.turnId)!);
      if (said.hang) return yield* Effect.never;
      while (said.held?.()) {
        if ((agent as any).withdrawn?.(turn.turnId)) return { ending: "stopped" as const, detail: "cancelled", reply: "" };
        yield* Effect.sleep(100);
      }
      const why = said.lost?.();
      if (why) lost.set(turn.turnId, typeof why === "string" ? why : "unreachable");
      if (lost.has(turn.turnId)) return yield* new WorkflowAgentError({ reason: `Environment a refused t3_thread_wait: ${lost.get(turn.turnId)}` });
      return yield* Effect.succeed({
        ending: "completed" as const,
        detail: "",
        reply: "",
        ...said,
      });
    }),
    // Every other turn here has already completed, so there is nothing to stop.
    interrupt: Effect.fn("gradeWorkflow.agents.interrupt")(function* (target) {
      if ((agent as any).cantStop?.() || lost.has(target.turnId!)) return yield* new WorkflowAgentError({ reason: "The device did not answer." });
      // One that still waits in the queue is taken out of it, as T3 Code does.
      const { readFileSync, renameSync, writeFileSync } = process.getBuiltinModule("node:fs");
      const file = `${process.env.FAKE}/state.json`, state = JSON.parse(readFileSync(file, "utf8")), queue = state.queue?.[target.threadId];
      if (queue?.some(([id]: string[]) => id === target.turnId)) {
        state.queue[target.threadId] = queue.filter(([id]: string[]) => id !== target.turnId);
        writeFileSync(`${file}.new`, JSON.stringify(state));
        renameSync(`${file}.new`, file);
      }
      return yield* Effect.succeed(state.confirmStop ? "stopped" as const : "ended" as const);
    }),
  });
  const engine = (loaded: ReadonlyArray<WorkflowDefinition>) =>
    WorkflowEngine.layer(loaded).pipe(
      Layer.provide(Layer.succeed(WorkflowAgents, agents)),
      Layer.provide(database),
      Layer.provide(NodeCrypto.layer),
      Layer.orDie,
    );
  return {
    definitions,
    starts,
    turns,
    asides,
    server: (use) =>
      WorkflowRuntime.loadDefinitions(file, ++lifetimes).pipe(
        Effect.orDie,
        Effect.provideService(Path.Path, path),
        Effect.flatMap((loaded) =>
          Effect.scoped(Effect.provide(Effect.flatMap(Workflows.Workflows, use), engine(loaded))),
        ),
      ),
    watching: (directory, use) =>
      WorkflowRuntime.make(Effect.succeed(engine), directory, Effect.succeed(true)).pipe(
        Effect.flatMap((made) => use(Context.get(made, Workflows.Workflows), Context.get(made, WorkflowRuntime.WorkflowDefinitions))),
        Effect.scoped,
        Effect.provideService(Path.Path, path),
        Effect.provideService(FileSystem.FileSystem, fileSystem),
      ),
    reaches: (workflows, runId, ...statuses) =>
      workflows
        .waitFor(runId, (run) => statuses.includes(run.status))
        .pipe(Effect.timeoutOption("40 seconds")),
    asks: (workflows, runId) =>
      workflows.watch.pipe(
        // A question comes in the first list, or in the update where it is asked.
        Stream.filterMap((update) => {
          const question = update.questions.find((asked) => asked.runId === runId);
          return question === undefined ? Result.failVoid : Result.succeed(question.name);
        }),
        Stream.runHead,
        Effect.timeoutOption("40 seconds"),
        Effect.map(Option.flatten),
      ),
  } satisfies World;
});

const problemsWith = Effect.fn("gradeWorkflow.problemsWith")(function* (file: string, entry: Case) {
  const loaded = yield* Effect.result(WorkflowRuntime.loadDefinitions(file));
  if (loaded._tag === "Failure") {
    return [`The file does not load: ${String(loaded.failure.cause)}`];
  }
  const problems: Array<string> = [];
  for (const scenario of entry.scenarios) {
    const found = yield* world(file, loaded.success, scenario.agent).pipe(
      Effect.flatMap(scenario.check),
      Effect.scoped,
      Effect.catch((error) => Effect.succeed([error.message])),
      Effect.catchDefect((defect) => Effect.succeed([`It crashed: ${String(defect)}`])),
    );
    problems.push(...found.map((problem) => `${scenario.name}: ${problem}`));
  }
  return problems;
});

/** The problems with the workflow file at `file` as an answer to `entry`. None is a pass. */
export const grade = (file: string, entry: Case): Promise<ReadonlyArray<string>> =>
  Effect.runPromise(Effect.provide(problemsWith(file, entry), NodeServices.layer));
