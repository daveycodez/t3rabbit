import type * as Api from "./.t3code/apps/server/src/workflows/api.ts";
declare global {
  const T3: typeof Api;
  const Effect: typeof import("effect/Effect"); const Schema: typeof import("effect/Schema"); const Option: typeof import("effect/Option");
  namespace Effect { type Success<T> = import("effect/Effect").Success<T>; type Effect<A, E = never, R = never> = import("effect/Effect").Effect<A, E, R>; }
  namespace Schema { type Codec<T, E = any, RD = never, RE = never> = import("effect/Schema").Codec<T, E, RD, RE>; }
}
